use std::collections::HashSet;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use thiserror::Error;

use crate::domain::{ErrorCode, ModelSource};

const CONFIG_FILE_NAME: &str = "config.yaml";
const CONFIG_LOCK_NAME: &str = "config.lock";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub storage: StorageConfig,
    pub pull: PullConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullConfig {
    pub sources: Vec<ModelSource>,
}

impl Config {
    #[must_use]
    pub fn for_home(home: &Path) -> Self {
        Self {
            storage: StorageConfig {
                path: home.join("models"),
            },
            pull: PullConfig {
                sources: vec![ModelSource::Modelscope, ModelSource::Huggingface],
            },
        }
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if !self.storage.path.is_absolute() {
            return Err(ConfigError::Invalid(
                "storage.path must be absolute".to_owned(),
            ));
        }
        validate_sources(&self.pull.sources)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigKey {
    StoragePath,
    PullSources,
}

impl FromStr for ConfigKey {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "storage.path" => Ok(Self::StoragePath),
            "pull.sources" => Ok(Self::PullSources),
            _ => Err(ConfigError::Invalid(format!(
                "unknown configuration key: {value}"
            ))),
        }
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot determine the current user's home directory")]
    HomeUnavailable,
    #[error("invalid configuration: {0}")]
    Invalid(String),
    #[error("path is not writable: {0}")]
    PathNotWritable(PathBuf),
    #[error("failed to parse {path}: {source}")]
    Parse {
        path: PathBuf,
        source: serde_yaml::Error,
    },
    #[error("failed to serialize configuration: {0}")]
    Serialize(serde_yaml::Error),
    #[error("{operation} failed for {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
}

impl ConfigError {
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::PathNotWritable(_) => ErrorCode::PathNotWritable,
            Self::HomeUnavailable | Self::Invalid(_) | Self::Parse { .. } => {
                ErrorCode::ConfigInvalid
            }
            Self::Serialize(_) | Self::Io { .. } => ErrorCode::ConfigInvalid,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ConfigStore {
    home: PathBuf,
    config_path: PathBuf,
    lock_path: PathBuf,
}

impl ConfigStore {
    /// Locates the `ModelShip` home from the process environment.
    ///
    /// # Errors
    ///
    /// Returns an error when neither `MODELSHIP_HOME` nor `HOME` is available.
    pub fn discover() -> Result<Self, ConfigError> {
        if let Some(override_home) = env::var_os("MODELSHIP_HOME") {
            return Ok(Self::from_home(PathBuf::from(override_home)));
        }
        let home = env::var_os("HOME").ok_or(ConfigError::HomeUnavailable)?;
        Ok(Self::from_home(PathBuf::from(home).join(".modelship")))
    }

    #[must_use]
    pub fn from_home(home: PathBuf) -> Self {
        Self {
            config_path: home.join(CONFIG_FILE_NAME),
            lock_path: home.join(CONFIG_LOCK_NAME),
            home,
        }
    }

    #[must_use]
    pub fn home(&self) -> &Path {
        &self.home
    }

    #[must_use]
    pub fn config_path(&self) -> &Path {
        &self.config_path
    }

    /// Loads and validates the effective configuration.
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration cannot be read, parsed, or validated.
    pub fn load(&self) -> Result<Config, ConfigError> {
        if !self
            .config_path
            .try_exists()
            .map_err(|source| ConfigError::Io {
                operation: "inspect configuration",
                path: self.config_path.clone(),
                source,
            })?
        {
            return Ok(Config::for_home(&self.home));
        }
        let content = fs::read_to_string(&self.config_path).map_err(|source| ConfigError::Io {
            operation: "read configuration",
            path: self.config_path.clone(),
            source,
        })?;
        let config: Config =
            serde_yaml::from_str(&content).map_err(|source| ConfigError::Parse {
                path: self.config_path.clone(),
                source,
            })?;
        config.validate()?;
        Ok(config)
    }

    /// Validates and atomically saves one configuration value.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid value, an unwritable path, or a persistence failure.
    pub fn set(&self, key: ConfigKey, value: &str, cwd: &Path) -> Result<Config, ConfigError> {
        create_private_directory(&self.home)?;
        let _lock = self.lock()?;
        let mut config = self.load()?;
        match key {
            ConfigKey::StoragePath => {
                config.storage.path = self.prepare_storage_path(value, cwd)?;
            }
            ConfigKey::PullSources => {
                config.pull.sources = parse_sources(value)?;
            }
        }
        config.validate()?;
        self.save_locked_with_hook(&config, || Ok(()))?;
        Ok(config)
    }

    /// Returns one effective configuration value.
    ///
    /// # Errors
    ///
    /// Returns an error when the effective configuration cannot be loaded.
    pub fn get(&self, key: ConfigKey) -> Result<String, ConfigError> {
        let config = self.load()?;
        Ok(match key {
            ConfigKey::StoragePath => config.storage.path.display().to_string(),
            ConfigKey::PullSources => config
                .pull
                .sources
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
        })
    }

    /// Serializes the effective configuration as YAML.
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration cannot be loaded or serialized.
    pub fn to_yaml(&self) -> Result<String, ConfigError> {
        serde_yaml::to_string(&self.load()?).map_err(ConfigError::Serialize)
    }

    /// Atomically saves a complete validated configuration.
    ///
    /// # Errors
    ///
    /// Returns an error when validation or any persistence operation fails.
    pub fn save(&self, config: &Config) -> Result<(), ConfigError> {
        self.save_with_hook(config, || Ok(()))
    }

    fn save_with_hook<F>(&self, config: &Config, before_persist: F) -> Result<(), ConfigError>
    where
        F: FnOnce() -> Result<(), ConfigError>,
    {
        config.validate()?;
        create_private_directory(&self.home)?;
        let _lock = self.lock()?;
        self.save_locked_with_hook(config, before_persist)
    }

    fn lock(&self) -> Result<File, ConfigError> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&self.lock_path)
            .map_err(|source| ConfigError::Io {
                operation: "open configuration lock",
                path: self.lock_path.clone(),
                source,
            })?;
        set_private_file_permissions(&self.lock_path)?;
        lock.lock_exclusive().map_err(|source| ConfigError::Io {
            operation: "lock configuration",
            path: self.lock_path.clone(),
            source,
        })?;
        Ok(lock)
    }

    fn save_locked_with_hook<F>(
        &self,
        config: &Config,
        before_persist: F,
    ) -> Result<(), ConfigError>
    where
        F: FnOnce() -> Result<(), ConfigError>,
    {
        let yaml = serde_yaml::to_string(config).map_err(ConfigError::Serialize)?;
        let mut temporary =
            NamedTempFile::new_in(&self.home).map_err(|source| ConfigError::Io {
                operation: "create temporary configuration",
                path: self.home.clone(),
                source,
            })?;
        set_private_file_permissions(temporary.path())?;
        temporary
            .write_all(yaml.as_bytes())
            .and_then(|()| temporary.flush())
            .and_then(|()| temporary.as_file().sync_all())
            .map_err(|source| ConfigError::Io {
                operation: "write temporary configuration",
                path: temporary.path().to_path_buf(),
                source,
            })?;

        before_persist()?;
        temporary
            .persist(&self.config_path)
            .map_err(|error| ConfigError::Io {
                operation: "replace configuration",
                path: self.config_path.clone(),
                source: error.error,
            })?;
        set_private_file_permissions(&self.config_path)?;
        sync_directory(&self.home)?;
        Ok(())
    }

    fn prepare_storage_path(&self, raw: &str, cwd: &Path) -> Result<PathBuf, ConfigError> {
        if raw.is_empty() {
            return Err(ConfigError::Invalid(
                "storage.path cannot be empty".to_owned(),
            ));
        }
        let expanded = if raw == "~" {
            self.home
                .parent()
                .ok_or(ConfigError::HomeUnavailable)?
                .to_path_buf()
        } else if let Some(suffix) = raw.strip_prefix("~/") {
            self.home
                .parent()
                .ok_or(ConfigError::HomeUnavailable)?
                .join(suffix)
        } else if raw.starts_with('~') {
            return Err(ConfigError::Invalid(
                "only '~' or '~/' home expansion is supported".to_owned(),
            ));
        } else {
            PathBuf::from(raw)
        };
        let candidate = if expanded.is_absolute() {
            expanded
        } else {
            cwd.join(expanded)
        };
        fs::create_dir_all(&candidate)
            .map_err(|_| ConfigError::PathNotWritable(candidate.clone()))?;
        let absolute = candidate
            .canonicalize()
            .map_err(|_| ConfigError::PathNotWritable(candidate.clone()))?;
        if !absolute.is_dir() || NamedTempFile::new_in(&absolute).is_err() {
            return Err(ConfigError::PathNotWritable(absolute));
        }
        Ok(absolute)
    }
}

fn parse_sources(value: &str) -> Result<Vec<ModelSource>, ConfigError> {
    let sources = value
        .split(',')
        .map(str::trim)
        .map(ModelSource::from_str)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ConfigError::Invalid(error.to_string()))?;
    validate_sources(&sources)?;
    Ok(sources)
}

fn validate_sources(sources: &[ModelSource]) -> Result<(), ConfigError> {
    if sources.is_empty() {
        return Err(ConfigError::Invalid(
            "pull.sources cannot be empty".to_owned(),
        ));
    }
    let unique = sources.iter().copied().collect::<HashSet<_>>();
    if unique.len() != sources.len() {
        return Err(ConfigError::Invalid(
            "pull.sources cannot contain duplicates".to_owned(),
        ));
    }
    if sources.contains(&ModelSource::Local) {
        return Err(ConfigError::Invalid(
            "pull.sources only accepts modelscope and huggingface".to_owned(),
        ));
    }
    Ok(())
}

fn create_private_directory(path: &Path) -> Result<(), ConfigError> {
    fs::create_dir_all(path).map_err(|source| ConfigError::Io {
        operation: "create ModelShip home",
        path: path.to_path_buf(),
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|source| {
            ConfigError::Io {
                operation: "set ModelShip home permissions",
                path: path.to_path_buf(),
                source,
            }
        })?;
    }
    Ok(())
}

fn set_private_file_permissions(path: &Path) -> Result<(), ConfigError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
            ConfigError::Io {
                operation: "set private file permissions",
                path: path.to_path_buf(),
                source,
            }
        })?;
    }
    Ok(())
}

fn sync_directory(path: &Path) -> Result<(), ConfigError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| ConfigError::Io {
            operation: "sync configuration directory",
            path: path.to_path_buf(),
            source,
        })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use tempfile::TempDir;

    use super::{Config, ConfigError, ConfigKey, ConfigStore, create_private_directory};
    use crate::domain::ModelSource;

    fn store() -> (TempDir, ConfigStore) {
        let root = TempDir::new().unwrap();
        let store = ConfigStore::from_home(root.path().join("home/.modelship"));
        (root, store)
    }

    #[test]
    fn missing_file_returns_documented_defaults() {
        let (_root, store) = store();
        let config = store.load().unwrap();
        assert_eq!(config.storage.path, store.home().join("models"));
        assert_eq!(
            config.pull.sources,
            vec![ModelSource::Modelscope, ModelSource::Huggingface]
        );
    }

    #[cfg(unix)]
    #[test]
    fn inaccessible_configuration_metadata_is_not_treated_as_missing() {
        use std::os::unix::fs::PermissionsExt;

        let (_root, store) = store();
        create_private_directory(store.home()).unwrap();
        fs::write(
            store.config_path(),
            "storage:\n  path: /tmp/models\npull:\n  sources:\n    - modelscope\n",
        )
        .unwrap();
        fs::set_permissions(store.home(), fs::Permissions::from_mode(0o000)).unwrap();
        let result = store.load();
        fs::set_permissions(store.home(), fs::Permissions::from_mode(0o700)).unwrap();
        assert!(matches!(
            result,
            Err(ConfigError::Io {
                operation: "inspect configuration",
                ..
            })
        ));
    }

    #[test]
    fn set_storage_path_creates_and_persists_absolute_directory() {
        let (root, store) = store();
        let config = store
            .set(ConfigKey::StoragePath, "relative-models", root.path())
            .unwrap();
        assert!(config.storage.path.is_absolute());
        assert!(config.storage.path.is_dir());
        assert_eq!(store.load().unwrap(), config);
    }

    #[test]
    fn duplicate_source_is_rejected_without_overwriting_old_config() {
        let (root, store) = store();
        let original = store
            .set(
                ConfigKey::PullSources,
                "huggingface,modelscope",
                root.path(),
            )
            .unwrap();
        assert!(
            store
                .set(
                    ConfigKey::PullSources,
                    "huggingface,huggingface",
                    root.path(),
                )
                .is_err()
        );
        assert_eq!(store.load().unwrap(), original);
    }

    #[test]
    fn local_source_is_rejected_for_pull_configuration() {
        let (root, store) = store();
        assert!(
            store
                .set(ConfigKey::PullSources, "local", root.path())
                .is_err()
        );
    }

    #[test]
    fn failure_before_atomic_replace_preserves_old_file() {
        let (_root, store) = store();
        let original = Config::for_home(store.home());
        store.save(&original).unwrap();
        let mut replacement = original.clone();
        replacement.pull.sources.reverse();

        let result = store.save_with_hook(&replacement, || {
            Err(ConfigError::Invalid("injected failure".to_owned()))
        });

        assert!(result.is_err());
        assert_eq!(store.load().unwrap(), original);
    }

    #[test]
    fn unknown_yaml_field_is_rejected() {
        let (_root, store) = store();
        fs::create_dir_all(store.home()).unwrap();
        fs::write(
            store.config_path(),
            "storage:\n  path: /tmp/models\n  unknown: true\npull:\n  sources: [modelscope]\n",
        )
        .unwrap();
        assert!(store.load().is_err());
    }

    #[test]
    fn concurrent_sets_do_not_lose_an_independent_update() {
        let (root, store) = store();
        let barrier = Arc::new(Barrier::new(3));
        let source_store = store.clone();
        let source_barrier = Arc::clone(&barrier);
        let source_cwd = root.path().to_path_buf();
        let source = thread::spawn(move || {
            source_barrier.wait();
            source_store
                .set(
                    ConfigKey::PullSources,
                    "huggingface,modelscope",
                    &source_cwd,
                )
                .unwrap();
        });
        let path_store = store.clone();
        let path_barrier = Arc::clone(&barrier);
        let path_cwd = root.path().to_path_buf();
        let path = thread::spawn(move || {
            path_barrier.wait();
            path_store
                .set(ConfigKey::StoragePath, "shared-models", &path_cwd)
                .unwrap();
        });
        barrier.wait();
        source.join().unwrap();
        path.join().unwrap();

        let config = store.load().unwrap();
        assert_eq!(
            config.pull.sources,
            vec![ModelSource::Huggingface, ModelSource::Modelscope]
        );
        assert_eq!(
            config.storage.path,
            root.path().join("shared-models").canonicalize().unwrap()
        );
    }

    #[cfg(unix)]
    #[test]
    fn saved_files_have_private_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let (_root, store) = store();
        store.save(&Config::for_home(store.home())).unwrap();
        let mode = fs::metadata(store.config_path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
}
