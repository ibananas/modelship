use std::collections::HashSet;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use thiserror::Error;

use super::domain::{CanonicalPath, ErrorCode, NodeId, RemoteSource};

const CONFIG_FILE_NAME: &str = "config.yaml";
const CONFIG_LOCK_NAME: &str = "config.lock";
pub const DEFAULT_PULL_CONCURRENCY: u16 = 5;

const fn default_pull_concurrency() -> u16 {
    DEFAULT_PULL_CONCURRENCY
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub storage: CanonicalPath,
    pub sources: Vec<String>,
    #[serde(default = "default_pull_concurrency")]
    pub pull_concurrency: u16,
}

impl Config {
    /// Returns the effective v1 defaults for one absolute `ModelShip` home.
    ///
    /// # Errors
    ///
    /// Returns an error when the home does not form an absolute lexical path.
    pub fn for_home(home: &Path) -> Result<Self, ConfigError> {
        let storage = CanonicalPath::new(home.join("models"))
            .map_err(|error| ConfigError::Invalid(error.to_string()))?;
        Ok(Self {
            storage,
            sources: vec!["modelscope".to_owned(), "huggingface".to_owned()],
            pull_concurrency: DEFAULT_PULL_CONCURRENCY,
        })
    }

    fn validate(&self) -> Result<(), ConfigError> {
        CanonicalPath::new(self.storage.as_path().to_path_buf())
            .map_err(|error| ConfigError::Invalid(error.to_string()))?;
        validate_sources(&self.sources)?;
        validate_pull_concurrency(self.pull_concurrency)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigReset {
    Storage,
    Sources,
    PullConcurrency,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigUpdate {
    pub storage: Option<CanonicalPath>,
    pub sources: Option<Vec<String>>,
    pub pull_concurrency: Option<u16>,
    pub reset: Option<ConfigReset>,
}

impl ConfigUpdate {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.storage.is_none()
            && self.sources.is_none()
            && self.pull_concurrency.is_none()
            && self.reset.is_none()
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if let Some(sources) = &self.sources {
            validate_sources(sources)?;
        }
        if let Some(pull_concurrency) = self.pull_concurrency {
            validate_pull_concurrency(pull_concurrency)?;
        }
        let conflict = match self.reset {
            Some(ConfigReset::Storage) => self.storage.is_some(),
            Some(ConfigReset::Sources) => self.sources.is_some(),
            Some(ConfigReset::PullConcurrency) => self.pull_concurrency.is_some(),
            Some(ConfigReset::All) => {
                self.storage.is_some() || self.sources.is_some() || self.pull_concurrency.is_some()
            }
            None => false,
        };
        if conflict {
            return Err(ConfigError::Invalid(
                "--reset conflicts with the corresponding explicit setting".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot determine the current user's home directory")]
    HomeUnavailable,
    #[error("invalid v1 configuration: {0}")]
    Invalid(String),
    #[error("path is not writable: {0}")]
    PathNotWritable(PathBuf),
    #[error("storage path contains a symbolic link: {0}")]
    SymlinkNotAllowed(PathBuf),
    #[error("failed to parse {path}: {source}")]
    Parse {
        path: PathBuf,
        source: serde_yaml::Error,
    },
    #[error("failed to serialize v1 configuration: {0}")]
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
            Self::SymlinkNotAllowed(_) => ErrorCode::SymlinkNotAllowed,
            Self::HomeUnavailable
            | Self::Invalid(_)
            | Self::Parse { .. }
            | Self::Serialize(_)
            | Self::Io { .. } => ErrorCode::ConfigInvalid,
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
    /// Locates the fresh v1 home from `MODELSHIP_HOME` or `HOME`.
    ///
    /// # Errors
    ///
    /// Returns an error when neither variable is available or the resulting
    /// home cannot be represented as an absolute lexical path.
    pub fn discover() -> Result<Self, ConfigError> {
        let current_dir = env::current_dir().map_err(|source| ConfigError::Io {
            operation: "read current directory",
            path: PathBuf::from("."),
            source,
        })?;
        let raw_home = if let Some(override_home) = env::var_os("MODELSHIP_HOME") {
            PathBuf::from(override_home)
        } else {
            PathBuf::from(env::var_os("HOME").ok_or(ConfigError::HomeUnavailable)?)
                .join(".modelship")
        };
        let home = lexical_absolute(&raw_home, &current_dir)?;
        Ok(Self::from_home(home))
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

    /// Loads the complete effective flat v1 configuration.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read, parsed, or validated.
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
            return Config::for_home(&self.home);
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

    /// Validates and atomically commits all requested fields under one lock.
    ///
    /// # Errors
    ///
    /// Returns an error without replacing the previous configuration when any
    /// field, directory preparation, serialization, or persistence step fails.
    pub fn update(&self, update: &ConfigUpdate) -> Result<Config, ConfigError> {
        self.update_with_hook(update, || Ok(()))
    }

    /// Atomically edits the ordered source list without replacing other fields.
    ///
    /// # Errors
    /// Returns an error if loading, validation or atomic persistence fails.
    pub fn edit_sources<F>(&self, edit: F) -> Result<Config, ConfigError>
    where
        F: FnOnce(&mut Vec<String>),
    {
        self.edit_sources_with_hook(edit, || Ok(()))
    }

    fn edit_sources_with_hook<F, H>(
        &self,
        edit: F,
        before_persist: H,
    ) -> Result<Config, ConfigError>
    where
        F: FnOnce(&mut Vec<String>),
        H: FnOnce() -> Result<(), ConfigError>,
    {
        create_private_directory(&self.home)?;
        let _lock = self.lock()?;
        let mut config = self.load()?;
        let previous = config.sources.clone();
        edit(&mut config.sources);
        config.validate()?;
        if config.sources != previous {
            self.save_locked_with_hook(&config, before_persist)?;
        }
        Ok(config)
    }

    fn update_with_hook<F>(
        &self,
        update: &ConfigUpdate,
        before_persist: F,
    ) -> Result<Config, ConfigError>
    where
        F: FnOnce() -> Result<(), ConfigError>,
    {
        if update.is_empty() {
            return self.load();
        }
        self.update_with_source_hook(update, |_| {}, before_persist)
    }

    /// Applies explicit settings and a source reconciliation in one file transaction.
    ///
    /// # Errors
    /// Returns an error if any requested setting, edit or persistence step fails.
    pub fn update_and_edit_sources<F>(
        &self,
        update: &ConfigUpdate,
        edit: F,
    ) -> Result<Config, ConfigError>
    where
        F: FnOnce(&mut Vec<String>),
    {
        self.update_with_source_hook(update, edit, || Ok(()))
    }

    fn update_with_source_hook<F, H>(
        &self,
        update: &ConfigUpdate,
        edit: F,
        before_persist: H,
    ) -> Result<Config, ConfigError>
    where
        F: FnOnce(&mut Vec<String>),
        H: FnOnce() -> Result<(), ConfigError>,
    {
        update.validate()?;

        create_private_directory(&self.home)?;
        let _lock = self.lock()?;
        let defaults = Config::for_home(&self.home)?;
        let mut config = self.load()?;
        let previous = config.clone();

        match update.reset {
            Some(ConfigReset::Storage) => config.storage = defaults.storage.clone(),
            Some(ConfigReset::Sources) => config.sources.clone_from(&defaults.sources),
            Some(ConfigReset::PullConcurrency) => {
                config.pull_concurrency = defaults.pull_concurrency;
            }
            Some(ConfigReset::All) => config = defaults,
            None => {}
        }
        if let Some(storage) = &update.storage {
            config.storage = storage.clone();
        }
        if let Some(sources) = &update.sources {
            config.sources.clone_from(sources);
        }
        if let Some(pull_concurrency) = update.pull_concurrency {
            config.pull_concurrency = pull_concurrency;
        }
        edit(&mut config.sources);
        config.validate()?;
        if update.is_empty() && config == previous {
            return Ok(config);
        }
        prepare_storage_path(config.storage.as_path())?;
        self.save_locked_with_hook(&config, before_persist)?;
        Ok(config)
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
        sync_directory(&self.home)
    }
}

fn lexical_absolute(path: &Path, cwd: &Path) -> Result<PathBuf, ConfigError> {
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in candidate.components() {
        match component {
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::Normal(value) => normalized.push(value),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err(ConfigError::Invalid(format!(
                        "path escapes filesystem root: {}",
                        path.display()
                    )));
                }
            }
            Component::Prefix(_) => {
                return Err(ConfigError::Invalid(format!(
                    "unsupported path prefix: {}",
                    path.display()
                )));
            }
        }
    }
    if !normalized.is_absolute() {
        return Err(ConfigError::Invalid(format!(
            "path is not absolute: {}",
            path.display()
        )));
    }
    Ok(normalized)
}

fn validate_sources(sources: &[String]) -> Result<(), ConfigError> {
    if sources
        .iter()
        .any(|source| source.parse::<RemoteSource>().is_err() && source.parse::<NodeId>().is_err())
    {
        return Err(ConfigError::Invalid(
            "sources must contain Hub names or full peer node IDs".to_owned(),
        ));
    }
    let unique = sources.iter().collect::<HashSet<_>>();
    if unique.len() != sources.len() {
        return Err(ConfigError::Invalid(
            "sources cannot contain duplicates".to_owned(),
        ));
    }
    Ok(())
}

fn validate_pull_concurrency(pull_concurrency: u16) -> Result<(), ConfigError> {
    if pull_concurrency == 0 {
        return Err(ConfigError::Invalid(
            "pull_concurrency must be greater than zero".to_owned(),
        ));
    }
    Ok(())
}

fn prepare_storage_path(path: &Path) -> Result<(), ConfigError> {
    // Inspect existing ancestors before creating anything, so no symlinked
    // component is traversed while creating a new storage tree.
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ConfigError::SymlinkNotAllowed(current));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(ConfigError::PathNotWritable(current));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(_) => return Err(ConfigError::PathNotWritable(current)),
        }
    }
    fs::create_dir_all(path).map_err(|_| ConfigError::PathNotWritable(path.to_path_buf()))?;
    // Recheck after creation to catch a replacement race before accepting it.
    current.clear();
    for component in path.components() {
        current.push(component);
        let metadata = fs::symlink_metadata(&current)
            .map_err(|_| ConfigError::PathNotWritable(current.clone()))?;
        if metadata.file_type().is_symlink() {
            return Err(ConfigError::SymlinkNotAllowed(current));
        }
        if !metadata.is_dir() {
            return Err(ConfigError::PathNotWritable(current));
        }
    }
    if !path.is_dir() || NamedTempFile::new_in(path).is_err() {
        return Err(ConfigError::PathNotWritable(path.to_path_buf()));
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

    use tempfile::{NamedTempFile, TempDir};

    use super::*;

    fn store() -> (TempDir, ConfigStore) {
        let root = TempDir::new().unwrap();
        let store = ConfigStore::from_home(root.path().join("home/.modelship"));
        (root, store)
    }

    #[test]
    fn missing_file_uses_flat_v1_defaults() {
        let (_root, store) = store();
        let config = store.load().unwrap();
        assert_eq!(config.storage.as_path(), store.home().join("models"));
        assert_eq!(
            config.sources,
            vec!["modelscope".to_owned(), "huggingface".to_owned()]
        );
        assert_eq!(config.pull_concurrency, DEFAULT_PULL_CONCURRENCY);
    }

    #[test]
    fn source_edits_preserve_other_fields_order_and_atomicity() {
        let (root, store) = store();
        let saved = store
            .update(&ConfigUpdate {
                storage: Some(CanonicalPath::new(root.path().join("custom")).unwrap()),
                pull_concurrency: Some(7),
                ..ConfigUpdate::default()
            })
            .unwrap();
        let peer = format!("node_{}", "a".repeat(64));
        store
            .edit_sources(|sources| sources.push(peer.clone()))
            .unwrap();
        let before = fs::read(store.config_path()).unwrap();
        let config = store
            .edit_sources(|sources| {
                if !sources.contains(&peer) {
                    sources.push(peer.clone());
                }
            })
            .unwrap();
        assert_eq!(fs::read(store.config_path()).unwrap(), before);
        assert_eq!(config.storage, saved.storage);
        assert_eq!(config.pull_concurrency, 7);
        assert_eq!(config.sources, vec!["modelscope", "huggingface", &peer]);
        assert!(
            store
                .edit_sources_with_hook(Vec::clear, || {
                    Err(ConfigError::Invalid(
                        "injected persistence failure".to_owned(),
                    ))
                })
                .is_err()
        );
        assert_eq!(fs::read(store.config_path()).unwrap(), before);
        store.edit_sources(Vec::clear).unwrap();
        assert!(store.load().unwrap().sources.is_empty());
        assert!(
            store
                .edit_sources(|sources| sources.push("gpu-19".to_owned()))
                .is_err()
        );
        assert!(store.load().unwrap().sources.is_empty());
    }

    #[test]
    fn concurrent_source_and_storage_updates_do_not_overwrite_each_other() {
        let (root, store) = store();
        let storage = CanonicalPath::new(root.path().join("concurrent")).unwrap();
        let peer = format!("node_{}", "b".repeat(64));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                store
                    .edit_sources(|sources| sources.push(peer.clone()))
                    .unwrap()
            });
            scope.spawn(|| {
                store
                    .update(&ConfigUpdate {
                        storage: Some(storage.clone()),
                        ..ConfigUpdate::default()
                    })
                    .unwrap()
            });
        });
        let saved = store.load().unwrap();
        assert_eq!(saved.storage, storage);
        assert_eq!(saved.sources.last(), Some(&peer));
    }

    #[cfg(unix)]
    #[test]
    fn inaccessible_configuration_metadata_is_not_treated_as_missing() {
        use std::os::unix::fs::PermissionsExt;

        let (_root, store) = store();
        create_private_directory(store.home()).unwrap();
        fs::write(
            store.config_path(),
            "storage: /tmp/models\nsources:\n  - modelscope\n",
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
    fn multi_field_update_is_flat_and_atomic() {
        let (root, store) = store();
        let storage = CanonicalPath::new(root.path().join("models-a")).unwrap();
        let initial = ConfigUpdate {
            storage: Some(storage.clone()),
            sources: Some(vec!["huggingface".to_owned()]),
            pull_concurrency: Some(9),
            reset: None,
        };
        let saved = store.update(&initial).unwrap();
        assert_eq!(saved.storage, storage);
        assert_eq!(saved.sources, vec!["huggingface".to_owned()]);
        assert_eq!(saved.pull_concurrency, 9);
        let yaml = fs::read_to_string(store.config_path()).unwrap();
        assert!(yaml.contains("storage:"));
        assert!(yaml.contains("sources:"));
        assert!(!yaml.contains("pull:"));

        let replacement = ConfigUpdate {
            storage: Some(CanonicalPath::new(root.path().join("models-b")).unwrap()),
            sources: Some(vec!["modelscope".to_owned()]),
            pull_concurrency: Some(3),
            reset: None,
        };
        let error = store
            .update_with_hook(&replacement, || {
                Err(ConfigError::Invalid("injected failure".to_owned()))
            })
            .unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)));
        assert_eq!(store.load().unwrap(), saved);
    }

    #[test]
    fn nested_configuration_is_rejected_without_rewriting_on_read_or_update() {
        let (root, store) = store();
        create_private_directory(store.home()).unwrap();
        let content = format!(
            "storage:\n  path: {}\npull:\n  sources:\n    - huggingface\n",
            root.path().join("models").display(),
        );
        fs::write(store.config_path(), &content).unwrap();
        assert!(matches!(store.load(), Err(ConfigError::Parse { .. })));
        assert!(matches!(
            store.update(&ConfigUpdate {
                sources: Some(vec!["modelscope".to_owned()]),
                ..ConfigUpdate::default()
            }),
            Err(ConfigError::Parse { .. })
        ));
        assert_eq!(fs::read_to_string(store.config_path()).unwrap(), content);
    }

    #[test]
    fn flat_config_without_pull_concurrency_uses_default_without_rewriting() {
        let (root, store) = store();
        create_private_directory(store.home()).unwrap();
        let storage = root.path().join("flat-models");
        let flat = format!(
            "storage: {}\nsources:\n  - huggingface\n",
            storage.display()
        );
        fs::write(store.config_path(), &flat).unwrap();

        let config = store.load().unwrap();

        assert_eq!(config.storage.as_path(), storage);
        assert_eq!(config.sources, vec!["huggingface".to_owned()]);
        assert_eq!(config.pull_concurrency, DEFAULT_PULL_CONCURRENCY);
        assert_eq!(fs::read_to_string(store.config_path()).unwrap(), flat);
    }

    #[test]
    fn mixed_flat_and_nested_config_is_rejected() {
        let (root, store) = store();
        create_private_directory(store.home()).unwrap();
        fs::write(
            store.config_path(),
            format!(
                "storage: {}\nsources:\n  - modelscope\npull:\n  sources:\n    - huggingface\n",
                root.path().join("models").display()
            ),
        )
        .unwrap();

        assert!(matches!(store.load(), Err(ConfigError::Parse { .. })));
    }

    #[test]
    fn reset_conflicts_do_not_change_the_existing_file() {
        let (root, store) = store();
        let storage = CanonicalPath::new(root.path().join("models")).unwrap();
        let saved = store
            .update(&ConfigUpdate {
                storage: Some(storage.clone()),
                sources: Some(vec!["huggingface".to_owned()]),
                pull_concurrency: Some(7),
                reset: None,
            })
            .unwrap();
        let conflicting = ConfigUpdate {
            storage: Some(storage),
            sources: None,
            pull_concurrency: None,
            reset: Some(ConfigReset::Storage),
        };
        assert!(store.update(&conflicting).is_err());
        assert_eq!(store.load().unwrap(), saved);
    }

    #[test]
    fn invalid_sources_are_rejected_before_persistence() {
        let (_root, store) = store();
        for sources in [
            vec!["gpu-19".to_owned()],
            vec!["modelscope".to_owned(), "modelscope".to_owned()],
        ] {
            assert!(
                store
                    .update(&ConfigUpdate {
                        storage: None,
                        sources: Some(sources),
                        pull_concurrency: None,
                        reset: None,
                    })
                    .is_err()
            );
            assert!(!store.config_path().exists());
        }
    }

    #[test]
    fn relative_storage_in_a_handwritten_file_is_rejected() {
        let (_root, store) = store();
        create_private_directory(store.home()).unwrap();
        fs::write(
            store.config_path(),
            "storage: relative/models\nsources:\n  - modelscope\n",
        )
        .unwrap();
        assert!(matches!(store.load(), Err(ConfigError::Invalid(_))));
    }

    #[cfg(unix)]
    #[test]
    fn persisted_files_and_home_are_private() {
        use std::os::unix::fs::PermissionsExt;

        let (_root, store) = store();
        store
            .update(&ConfigUpdate {
                storage: None,
                sources: Some(vec!["huggingface".to_owned()]),
                pull_concurrency: None,
                reset: None,
            })
            .unwrap();
        assert_eq!(
            fs::metadata(store.home()).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(store.config_path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(store.home().join(CONFIG_LOCK_NAME))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[test]
    fn unwritable_storage_preserves_previous_configuration() {
        let (root, store) = store();
        let saved = store
            .update(&ConfigUpdate {
                storage: None,
                sources: Some(vec!["huggingface".to_owned()]),
                pull_concurrency: None,
                reset: None,
            })
            .unwrap();
        let file = NamedTempFile::new_in(root.path()).unwrap();
        let bad_storage = CanonicalPath::new(file.path()).unwrap();
        let update = ConfigUpdate {
            storage: Some(bad_storage),
            sources: Some(vec!["modelscope".to_owned()]),
            pull_concurrency: None,
            reset: None,
        };
        assert!(matches!(
            store.update(&update),
            Err(ConfigError::PathNotWritable(_))
        ));
        assert_eq!(store.load().unwrap(), saved);
    }

    #[cfg(unix)]
    #[test]
    fn storage_symlinks_are_rejected_before_creation_with_stable_code() {
        use std::os::unix::fs::symlink;

        let (root, store) = store();
        let target = root.path().join("outside");
        fs::create_dir(&target).unwrap();
        let link = root.path().join("link");
        symlink(&target, &link).unwrap();

        let error = store
            .update(&ConfigUpdate {
                storage: Some(CanonicalPath::new(link.join("new-models")).unwrap()),
                ..ConfigUpdate::default()
            })
            .unwrap_err();

        assert!(matches!(error, ConfigError::SymlinkNotAllowed(_)));
        assert_eq!(error.code(), ErrorCode::SymlinkNotAllowed);
        assert!(!target.join("new-models").exists());
        assert!(!store.config_path().exists());
    }

    #[cfg(unix)]
    #[test]
    fn storage_leaf_symlink_rejection_preserves_existing_configuration() {
        use std::os::unix::fs::symlink;

        let (root, store) = store();
        let original = store
            .update(&ConfigUpdate {
                sources: Some(vec!["huggingface".to_owned()]),
                ..ConfigUpdate::default()
            })
            .unwrap();
        let target = root.path().join("outside");
        fs::create_dir(&target).unwrap();
        let leaf = root.path().join("models-link");
        symlink(&target, &leaf).unwrap();
        let error = store
            .update(&ConfigUpdate {
                storage: Some(CanonicalPath::new(leaf).unwrap()),
                ..ConfigUpdate::default()
            })
            .unwrap_err();
        assert!(matches!(error, ConfigError::SymlinkNotAllowed(_)));
        assert_eq!(store.load().unwrap(), original);
        assert!(!target.join("new-models").exists());
    }

    #[test]
    fn pull_concurrency_can_be_updated_and_reset() {
        let (_root, store) = store();
        let updated = store
            .update(&ConfigUpdate {
                pull_concurrency: Some(12),
                ..ConfigUpdate::default()
            })
            .unwrap();
        assert_eq!(updated.pull_concurrency, 12);

        let reset = store
            .update(&ConfigUpdate {
                reset: Some(ConfigReset::PullConcurrency),
                ..ConfigUpdate::default()
            })
            .unwrap();
        assert_eq!(reset.pull_concurrency, DEFAULT_PULL_CONCURRENCY);
    }

    #[test]
    fn zero_pull_concurrency_is_rejected() {
        let (_root, store) = store();
        let error = store
            .update(&ConfigUpdate {
                pull_concurrency: Some(0),
                ..ConfigUpdate::default()
            })
            .unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)));
        assert!(!store.config_path().exists());
    }
}
