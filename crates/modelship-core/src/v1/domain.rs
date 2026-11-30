use std::fmt::{self, Display};
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;
use ulid::Ulid;

pub const MIN_ID_SELECTOR_SUFFIX_LENGTH: usize = 12;
const ULID_STRING_LENGTH: usize = 26;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DomainError {
    #[error("invalid {kind}: {value}")]
    InvalidValue { kind: &'static str, value: String },
    #[error("invalid {kind}: {value}")]
    InvalidId { kind: &'static str, value: String },
}

fn invalid_value(kind: &'static str, value: impl Into<String>) -> DomainError {
    DomainError::InvalidValue {
        kind,
        value: value.into(),
    }
}

fn invalid_id(kind: &'static str, value: &str) -> DomainError {
    DomainError::InvalidId {
        kind,
        value: value.to_owned(),
    }
}

fn has_valid_ulid_leading_character(value: &str) -> bool {
    value
        .as_bytes()
        .first()
        .is_some_and(|character| matches!(character, b'0'..=b'7'))
}

fn is_crockford_character(character: u8) -> bool {
    matches!(
        character,
        b'0'..=b'9'
            | b'A'..=b'H'
            | b'J'..=b'K'
            | b'M'..=b'N'
            | b'P'..=b'T'
            | b'V'..=b'Z'
    )
}

macro_rules! prefixed_id {
    ($name:ident, $selector:ident, $prefix:literal, $kind:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            #[must_use]
            pub fn new() -> Self {
                Self(format!("{}{}", $prefix, Ulid::new()))
            }

            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = DomainError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                let Some(raw_ulid) = value.strip_prefix($prefix) else {
                    return Err(invalid_id($kind, value));
                };
                if !has_valid_ulid_leading_character(raw_ulid) {
                    return Err(invalid_id($kind, value));
                }
                let ulid = Ulid::from_string(raw_ulid).map_err(|_| invalid_id($kind, value))?;
                Ok(Self(format!("{}{}", $prefix, ulid)))
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                value.parse().map_err(serde::de::Error::custom)
            }
        }

        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $selector(String);

        impl $selector {
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            #[must_use]
            pub fn suffix(&self) -> &str {
                &self.0[$prefix.len()..]
            }

            #[must_use]
            pub fn is_exact(&self) -> bool {
                self.suffix().len() == ULID_STRING_LENGTH
            }
        }

        impl Display for $selector {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl FromStr for $selector {
            type Err = DomainError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                let Some(raw_suffix) = value.strip_prefix($prefix) else {
                    return Err(invalid_id($kind, value));
                };
                let suffix = raw_suffix.to_ascii_uppercase();
                if !(MIN_ID_SELECTOR_SUFFIX_LENGTH..=ULID_STRING_LENGTH).contains(&suffix.len())
                    || !has_valid_ulid_leading_character(&suffix)
                    || !suffix.bytes().all(is_crockford_character)
                {
                    return Err(invalid_id($kind, value));
                }
                Ok(Self(format!("{}{}", $prefix, suffix)))
            }
        }

        impl Serialize for $selector {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $selector {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                value.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

prefixed_id!(ModelId, ModelIdSelector, "mdl_", "model ID");
prefixed_id!(TaskId, TaskIdSelector, "tsk_", "task ID");
prefixed_id!(OperationId, OperationIdSelector, "op_", "operation ID");
prefixed_id!(ExportId, ExportIdSelector, "exp_", "export ID");
prefixed_id!(TransferId, TransferIdSelector, "xfr_", "transfer ID");
prefixed_id!(
    DeleteIntentId,
    DeleteIntentIdSelector,
    "del_",
    "delete intent ID"
);

macro_rules! string_enum {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum $name {
            $(#[serde(rename = $value)] $variant),+
        }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value),+
                }
            }
        }

        impl Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = DomainError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(invalid_value(stringify!($name), value)),
                }
            }
        }
    };
}

string_enum!(RemoteSource {
    Huggingface => "huggingface",
    Modelscope => "modelscope",
});

string_enum!(ModelSource {
    Huggingface => "huggingface",
    Modelscope => "modelscope",
    Local => "local",
    Modelship => "modelship",
});

impl From<RemoteSource> for ModelSource {
    fn from(source: RemoteSource) -> Self {
        match source {
            RemoteSource::Huggingface => Self::Huggingface,
            RemoteSource::Modelscope => Self::Modelscope,
        }
    }
}

string_enum!(TaskKind {
    Pull => "pull",
    Import => "import",
    Push => "push",
    Receive => "receive",
});

string_enum!(Ownership {
    External => "external",
    Managed => "managed",
});

string_enum!(ModelState {
    Pending => "pending",
    Ready => "ready",
    Failed => "failed",
});

string_enum!(TaskStatus {
    Queued => "queued",
    Resolving => "resolving",
    Downloading => "downloading",
    Copying => "copying",
    Uploading => "uploading",
    Receiving => "receiving",
    Committing => "committing",
    Verifying => "verifying",
    Completed => "completed",
    Failed => "failed",
    Canceled => "canceled",
});

string_enum!(DeleteOperation {
    TaskDelete => "task_delete",
    StagingGc => "staging_gc",
});

string_enum!(DeleteIntentStatus {
    Prepared => "prepared",
    DeletingFiles => "deleting_files",
    FilesDeleted => "files_deleted",
    Committed => "committed",
    Failed => "failed",
});

string_enum!(StagingAction {
    Deleted => "deleted",
    AlreadyAbsent => "already_absent",
    PreservedShared => "preserved_shared",
    NotApplicable => "not_applicable",
});

string_enum!(ModelRegistrationAction {
    Kept => "kept",
    Removed => "removed",
    NotPresent => "not_present",
});

string_enum!(TaskDeleteBlockingReason {
    StateNotTerminal => "state_not_terminal",
    HasChildren => "has_children",
    ActiveDescendant => "active_descendant",
    WorkerRunning => "worker_running",
    JournalPending => "journal_pending",
    ActiveIntent => "active_intent",
    SharedStagingInUse => "shared_staging_in_use",
    ModelReferenceConflict => "model_reference_conflict",
});

impl TaskStatus {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }

    #[must_use]
    pub const fn is_active(self) -> bool {
        !self.is_terminal()
    }

    #[must_use]
    pub const fn valid_for(self, kind: TaskKind, ownership: Ownership) -> bool {
        match self {
            Self::Downloading => matches!(kind, TaskKind::Pull),
            Self::Copying => {
                matches!((kind, ownership), (TaskKind::Import, Ownership::Managed))
            }
            Self::Uploading | Self::Committing => matches!(kind, TaskKind::Push),
            Self::Receiving => matches!(kind, TaskKind::Receive),
            Self::Resolving => !matches!(kind, TaskKind::Receive),
            Self::Verifying => !matches!(kind, TaskKind::Push),
            Self::Queued | Self::Completed | Self::Failed | Self::Canceled => true,
        }
    }

    #[must_use]
    pub const fn can_transition_to(self, next: Self, kind: TaskKind, ownership: Ownership) -> bool {
        if !self.valid_for(kind, ownership) || !next.valid_for(kind, ownership) {
            return false;
        }
        (matches!(next, Self::Failed) && self.is_active())
            || (matches!(next, Self::Canceled)
                && self.is_active()
                && !matches!(self, Self::Committing))
            || (matches!(kind, TaskKind::Pull)
                && matches!(
                    (self, next),
                    (Self::Queued | Self::Downloading, Self::Resolving)
                        | (Self::Queued | Self::Resolving, Self::Downloading)
                        | (Self::Resolving | Self::Downloading, Self::Verifying)
                        | (Self::Verifying, Self::Completed)
                ))
            || (matches!(kind, TaskKind::Import)
                && matches!(
                    (self, next),
                    (Self::Queued, Self::Resolving)
                        | (Self::Resolving, Self::Verifying)
                        | (Self::Verifying, Self::Completed)
                ))
            || (matches!((kind, ownership), (TaskKind::Import, Ownership::Managed))
                && matches!(
                    (self, next),
                    (Self::Resolving, Self::Copying) | (Self::Copying, Self::Verifying)
                ))
            || (matches!(kind, TaskKind::Push)
                && matches!(
                    (self, next),
                    (Self::Queued, Self::Resolving)
                        | (Self::Resolving, Self::Uploading)
                        | (Self::Uploading, Self::Committing)
                        | (Self::Committing, Self::Completed)
                ))
            || (matches!(kind, TaskKind::Receive)
                && matches!(
                    (self, next),
                    (Self::Queued, Self::Receiving)
                        | (Self::Receiving, Self::Verifying)
                        | (Self::Verifying, Self::Completed)
                ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(String);

impl NodeId {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for NodeId {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let Some(digest) = value.strip_prefix("node_") else {
            return Err(invalid_id("node ID", value));
        };
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            return Err(invalid_id("node ID", value));
        }
        Ok(Self(value.to_owned()))
    }
}

impl Serialize for NodeId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for NodeId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RemoteModelRef {
    pub source: Option<RemoteSource>,
    pub namespace: String,
    pub repository: String,
    pub revision: Option<String>,
}

impl Display for RemoteModelRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(source) = self.source {
            write!(formatter, "{source}:")?;
        }
        write!(formatter, "{}/{}", self.namespace, self.repository)?;
        if let Some(revision) = &self.revision {
            write!(formatter, "@{revision}")?;
        }
        Ok(())
    }
}

impl FromStr for RemoteModelRef {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (source, unqualified) = match value.split_once(':') {
            Some((source, rest)) if !rest.contains(':') => (Some(source.parse()?), rest),
            Some(_) => return Err(invalid_value("model reference", value)),
            None => (None, value),
        };
        let (repository_id, revision) = match unqualified.split_once('@') {
            Some((repository_id, revision))
                if valid_revision(revision) && !revision.contains('@') =>
            {
                (repository_id, Some(revision.to_owned()))
            }
            Some(_) => return Err(invalid_value("model reference", value)),
            None => (unqualified, None),
        };
        let Some((namespace, repository)) = repository_id.split_once('/') else {
            return Err(invalid_value("model reference", value));
        };
        if repository.contains('/')
            || !valid_repository_component(namespace)
            || !valid_repository_component(repository)
        {
            return Err(invalid_value("model reference", value));
        }
        Ok(Self {
            source,
            namespace: namespace.to_owned(),
            repository: repository.to_owned(),
            revision,
        })
    }
}

fn valid_repository_component(value: &str) -> bool {
    !value.is_empty()
        && !matches!(value, "." | "..")
        && !value.chars().any(|character| {
            character.is_control() || character.is_whitespace() || "\\/@:".contains(character)
        })
}

fn valid_revision(value: &str) -> bool {
    !value.is_empty()
        && value
            .split('/')
            .all(|component| !component.is_empty() && !matches!(component, "." | ".."))
        && !value.chars().any(|character| {
            character.is_control() || character.is_whitespace() || character == '\\'
        })
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LocalModelName {
    display: String,
    normalized: String,
}

impl LocalModelName {
    /// Constructs a local name from its display form and its already computed
    /// Unicode NFKC casefold form.
    ///
    /// # Errors
    ///
    /// Returns an error when either form violates the v1 name contract or the
    /// normalized form still contains uppercase characters.
    pub fn from_normalized_parts(
        display: impl Into<String>,
        normalized: impl Into<String>,
    ) -> Result<Self, DomainError> {
        let display = display.into();
        let normalized = normalized.into();
        validate_local_name(&display)?;
        validate_local_name(&normalized)?;
        if normalized.chars().any(char::is_uppercase) {
            return Err(invalid_value("normalized local model name", normalized));
        }
        Ok(Self {
            display,
            normalized,
        })
    }

    #[must_use]
    pub fn display(&self) -> &str {
        &self.display
    }

    #[must_use]
    pub fn normalized(&self) -> &str {
        &self.normalized
    }
}

fn validate_local_name(value: &str) -> Result<(), DomainError> {
    let length = value.chars().count();
    if !(1..=128).contains(&length)
        || value.chars().any(|character| {
            character.is_whitespace() || character.is_control() || is_default_ignorable(character)
        })
    {
        return Err(invalid_value("local model name", value));
    }
    Ok(())
}

/// Returns whether a scalar has the Unicode 16
/// `Default_Ignorable_Code_Point` property.
#[must_use]
pub const fn is_default_ignorable(character: char) -> bool {
    matches!(
        character as u32,
        0x00AD
            | 0x034F
            | 0x061C
            | 0x115F..=0x1160
            | 0x17B4..=0x17B5
            | 0x180B..=0x180F
            | 0x200B..=0x200F
            | 0x202A..=0x202E
            | 0x2060..=0x206F
            | 0x3164
            | 0xFE00..=0xFE0F
            | 0xFEFF
            | 0xFFA0
            | 0xFFF0..=0xFFF8
            | 0x1BCA0..=0x1BCA3
            | 0x1D173..=0x1D17A
            | 0xE0000..=0xE0FFF
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ContentDigest(String);

impl FromStr for ContentDigest {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|character| character.is_ascii_digit() || matches!(character, b'a'..=b'f'))
        {
            return Err(invalid_value("SHA-256 content digest", value));
        }
        Ok(Self(value.to_owned()))
    }
}

impl ContentDigest {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn resolved_revision(&self) -> &str {
        &self.0[..40]
    }
}

impl Display for ContentDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CanonicalPath(String);

impl CanonicalPath {
    /// Constructs a canonical, absolute, UTF-8 lexical path.
    ///
    /// # Errors
    ///
    /// Returns an error for relative, non-UTF-8, `.` or `..` paths.
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, DomainError> {
        let path = path.into();
        let valid_components = path
            .components()
            .all(|component| matches!(component, Component::RootDir | Component::Normal(_)));
        let Some(path_text) = path.to_str() else {
            return Err(invalid_value(
                "canonical absolute path",
                path.display().to_string(),
            ));
        };
        if !path.is_absolute() || !valid_components {
            return Err(invalid_value("canonical absolute path", path_text));
        }
        Ok(Self(path_text.to_owned()))
    }

    #[must_use]
    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn is_strict_ancestor_of(&self, path: &Self) -> bool {
        path.as_path() != self.as_path() && path.as_path().starts_with(self.as_path())
    }
}

impl Display for CanonicalPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ModelIdentity {
    Remote {
        source: RemoteSource,
        namespace: String,
        repository: String,
        resolved_revision: String,
        storage_root: CanonicalPath,
    },
    LocalExternal {
        name: LocalModelName,
        content_digest: ContentDigest,
        source_path: CanonicalPath,
    },
    LocalManaged {
        name: LocalModelName,
        content_digest: ContentDigest,
        storage_root: CanonicalPath,
    },
    Modelship {
        source_peer_id: NodeId,
        name: LocalModelName,
        content_digest: ContentDigest,
        storage_root: CanonicalPath,
    },
}

impl ModelIdentity {
    /// Constructs a resolved remote snapshot identity.
    ///
    /// # Errors
    ///
    /// Returns an error when the repository components or resolved revision
    /// are empty, ambiguous, or unsafe.
    pub fn remote(
        source: RemoteSource,
        namespace: impl Into<String>,
        repository: impl Into<String>,
        resolved_revision: impl Into<String>,
        storage_root: CanonicalPath,
    ) -> Result<Self, DomainError> {
        let namespace = namespace.into();
        let repository = repository.into();
        let resolved_revision = resolved_revision.into();
        if !valid_repository_component(&namespace)
            || !valid_repository_component(&repository)
            || !valid_revision(&resolved_revision)
        {
            return Err(invalid_value(
                "remote model identity",
                format!("{namespace}/{repository}@{resolved_revision}"),
            ));
        }
        Ok(Self::Remote {
            source,
            namespace,
            repository,
            resolved_revision,
            storage_root,
        })
    }

    #[must_use]
    pub fn modelship(
        source_peer_id: NodeId,
        name: LocalModelName,
        content_digest: ContentDigest,
        storage_root: CanonicalPath,
    ) -> Self {
        Self::Modelship {
            source_peer_id,
            name,
            content_digest,
            storage_root,
        }
    }

    #[must_use]
    pub const fn source(&self) -> ModelSource {
        match self {
            Self::Remote { source, .. } => match source {
                RemoteSource::Huggingface => ModelSource::Huggingface,
                RemoteSource::Modelscope => ModelSource::Modelscope,
            },
            Self::LocalExternal { .. } | Self::LocalManaged { .. } => ModelSource::Local,
            Self::Modelship { .. } => ModelSource::Modelship,
        }
    }

    #[must_use]
    pub const fn ownership(&self) -> Ownership {
        match self {
            Self::LocalExternal { .. } => Ownership::External,
            Self::Remote { .. } | Self::LocalManaged { .. } | Self::Modelship { .. } => {
                Ownership::Managed
            }
        }
    }
}

macro_rules! error_codes {
    ($($variant:ident => $value:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum ErrorCode {
            $(#[serde(rename = $value)] $variant),+
        }

        impl ErrorCode {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value),+
                }
            }
        }

impl Display for ErrorCode {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }
    };
}

error_codes! {
    InvalidArgument => "INVALID_ARGUMENT",
    InvalidModelRef => "INVALID_MODEL_REF",
    InvalidName => "INVALID_NAME",
    InvalidSource => "INVALID_SOURCE",
    InvalidCursor => "INVALID_CURSOR",
    ConfigInvalid => "CONFIG_INVALID",
    TargetAmbiguous => "TARGET_AMBIGUOUS",
    ConfirmationRequired => "CONFIRMATION_REQUIRED",
    PathNotFound => "PATH_NOT_FOUND",
    PathNotDirectory => "PATH_NOT_DIRECTORY",
    PathNotWritable => "PATH_NOT_WRITABLE",
    PathOutsideRoot => "PATH_OUTSIDE_ROOT",
    NonUtf8Path => "NON_UTF8_PATH",
    SymlinkNotAllowed => "SYMLINK_NOT_ALLOWED",
    UnsupportedFileType => "UNSUPPORTED_FILE_TYPE",
    ImportBatchInvalid => "IMPORT_BATCH_INVALID",
    ModelNotFound => "MODEL_NOT_FOUND",
    TaskNotFound => "TASK_NOT_FOUND",
    RemoteRepositoryNotFound => "REMOTE_REPOSITORY_NOT_FOUND",
    RevisionNotFound => "REVISION_NOT_FOUND",
    AuthRequired => "AUTH_REQUIRED",
    Forbidden => "FORBIDDEN",
    LicenseRequired => "LICENSE_REQUIRED",
    RateLimited => "RATE_LIMITED",
    NetworkError => "NETWORK_ERROR",
    ServerError => "SERVER_ERROR",
    StateConflict => "STATE_CONFLICT",
    LocalContentChanged => "LOCAL_CONTENT_CHANGED",
    SourceChanged => "SOURCE_CHANGED",
    DiskFull => "DISK_FULL",
    IntegrityError => "INTEGRITY_ERROR",
    AtomicReplaceUnsupported => "ATOMIC_REPLACE_UNSUPPORTED",
    CommitRecoveryRequired => "COMMIT_RECOVERY_REQUIRED",
    TaskNotCancelable => "TASK_NOT_CANCELABLE",
    TaskNotRetryable => "TASK_NOT_RETRYABLE",
    TaskNotDeletable => "TASK_NOT_DELETABLE",
    TaskDeleteFailed => "TASK_DELETE_FAILED",
    WorkerStartFailed => "WORKER_START_FAILED",
    WorkerCrashed => "WORKER_CRASHED",
    WorkerProtocolError => "WORKER_PROTOCOL_ERROR",
    DaemonStartFailed => "DAEMON_START_FAILED",
    DaemonUnavailable => "DAEMON_UNAVAILABLE",
    RegistryOpenFailed => "REGISTRY_OPEN_FAILED",
    RegistrySchemaMismatch => "REGISTRY_SCHEMA_MISMATCH",
    ProtocolVersionMismatch => "PROTOCOL_VERSION_MISMATCH",
    IpcFrameTooLarge => "IPC_FRAME_TOO_LARGE",
    IpcProtocolError => "IPC_PROTOCOL_ERROR",
    InternalError => "INTERNAL_ERROR",
    ServerAlreadyRunning => "SERVER_ALREADY_RUNNING",
    ServerPortInUse => "SERVER_PORT_IN_USE",
    RemoteNotFound => "REMOTE_NOT_FOUND",
    RemoteIdentityChanged => "REMOTE_IDENTITY_CHANGED",
    RemoteAliasConflict => "REMOTE_ALIAS_CONFLICT",
    RemoteProtocolMismatch => "REMOTE_PROTOCOL_MISMATCH",
    RemoteCapabilityUnavailable => "REMOTE_CAPABILITY_UNAVAILABLE",
    TlsTrustRequired => "TLS_TRUST_REQUIRED",
    TlsVerificationFailed => "TLS_VERIFICATION_FAILED",
    RemoteRedirectForbidden => "REMOTE_REDIRECT_FORBIDDEN",
    RemoteSelfReference => "REMOTE_SELF_REFERENCE",
    AuthInvalid => "AUTH_INVALID",
    AuthExpired => "AUTH_EXPIRED",
    AuthRevoked => "AUTH_REVOKED",
    SessionOwnershipRequired => "SESSION_OWNERSHIP_REQUIRED",
    LogoutRevocationPending => "LOGOUT_REVOCATION_PENDING",
    RemoteManifestInvalid => "REMOTE_MANIFEST_INVALID",
    TransferRangeNotSatisfiable => "TRANSFER_RANGE_NOT_SATISFIABLE",
    TransferOffsetConflict => "TRANSFER_OFFSET_CONFLICT",
    TransferExpired => "TRANSFER_EXPIRED",
    TransferBusy => "TRANSFER_BUSY",
    TransferOperationLimit => "TRANSFER_OPERATION_LIMIT",
    TransferStorageLimit => "TRANSFER_STORAGE_LIMIT",
    RemoteCommitUnknown => "REMOTE_COMMIT_UNKNOWN",
}

impl ErrorCode {
    #[must_use]
    pub const fn shell_exit_code(self) -> u8 {
        match self {
            Self::InvalidArgument
            | Self::InvalidModelRef
            | Self::InvalidName
            | Self::InvalidSource
            | Self::InvalidCursor
            | Self::ConfigInvalid
            | Self::TargetAmbiguous
            | Self::ConfirmationRequired
            | Self::RemoteSelfReference => 2,
            Self::DaemonStartFailed
            | Self::DaemonUnavailable
            | Self::RegistryOpenFailed
            | Self::RegistrySchemaMismatch
            | Self::ProtocolVersionMismatch
            | Self::IpcFrameTooLarge
            | Self::IpcProtocolError
            | Self::InternalError => 3,
            Self::PathNotFound
            | Self::PathNotDirectory
            | Self::PathNotWritable
            | Self::PathOutsideRoot
            | Self::NonUtf8Path
            | Self::SymlinkNotAllowed
            | Self::UnsupportedFileType
            | Self::ImportBatchInvalid
            | Self::ModelNotFound
            | Self::TaskNotFound
            | Self::RemoteRepositoryNotFound
            | Self::RevisionNotFound
            | Self::AuthRequired
            | Self::Forbidden
            | Self::LicenseRequired
            | Self::RateLimited
            | Self::NetworkError
            | Self::ServerError
            | Self::StateConflict
            | Self::LocalContentChanged
            | Self::SourceChanged
            | Self::DiskFull
            | Self::IntegrityError
            | Self::AtomicReplaceUnsupported
            | Self::CommitRecoveryRequired
            | Self::TaskNotCancelable
            | Self::TaskNotRetryable
            | Self::TaskNotDeletable
            | Self::TaskDeleteFailed
            | Self::WorkerStartFailed
            | Self::WorkerCrashed
            | Self::WorkerProtocolError
            | Self::ServerAlreadyRunning
            | Self::ServerPortInUse
            | Self::RemoteNotFound
            | Self::RemoteIdentityChanged
            | Self::RemoteAliasConflict
            | Self::RemoteProtocolMismatch
            | Self::RemoteCapabilityUnavailable
            | Self::TlsTrustRequired
            | Self::TlsVerificationFailed
            | Self::RemoteRedirectForbidden
            | Self::AuthInvalid
            | Self::AuthExpired
            | Self::AuthRevoked
            | Self::SessionOwnershipRequired
            | Self::LogoutRevocationPending
            | Self::RemoteManifestInvalid
            | Self::TransferRangeNotSatisfiable
            | Self::TransferOffsetConflict
            | Self::TransferExpired
            | Self::TransferBusy
            | Self::TransferOperationLimit
            | Self::TransferStorageLimit
            | Self::RemoteCommitUnknown => 1,
        }
    }

    #[must_use]
    pub const fn default_retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimited
                | Self::NetworkError
                | Self::ServerError
                | Self::SourceChanged
                | Self::DiskFull
                | Self::IntegrityError
                | Self::TaskDeleteFailed
                | Self::WorkerStartFailed
                | Self::WorkerCrashed
                | Self::LogoutRevocationPending
                | Self::TransferBusy
                | Self::TransferOperationLimit
                | Self::TransferStorageLimit
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v1_ids_use_only_the_frozen_prefixes() {
        let model: ModelId = "mdl_01arz3ndektsv4rrffq69g5fav".parse().unwrap();
        let task: TaskId = "tsk_01arz3ndektsv4rrffq69g5fav".parse().unwrap();
        assert_eq!(model.as_str(), "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV");
        assert_eq!(task.as_str(), "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV");
        for legacy in [
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "imp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        ] {
            assert!(TaskId::from_str(legacy).is_err(), "accepted {legacy}");
        }
    }

    #[test]
    fn selectors_enforce_the_frozen_minimum_suffix() {
        for value in [
            "tsk_01arz3ndekts",
            "tsk_01arz3ndektsv4rrffq69g5fav",
            "mdl_01arz3ndekts",
            "mdl_01arz3ndektsv4rrffq69g5fav",
        ] {
            if value.starts_with("tsk_") {
                let selector = value.parse::<TaskIdSelector>().unwrap();
                assert_eq!(
                    selector.as_str(),
                    value.to_ascii_uppercase().replacen("TSK_", "tsk_", 1)
                );
            } else {
                let selector = value.parse::<ModelIdSelector>().unwrap();
                assert_eq!(
                    selector.as_str(),
                    value.to_ascii_uppercase().replacen("MDL_", "mdl_", 1)
                );
            }
        }
        for value in [
            "tsk_01arz3ndekt",
            "tsk_01arz3ndektsv4rrffq69g5fav0",
            "tsk_81arz3ndekts",
            "tsk_01arz3ndekti",
            "mdl_01arz3ndekt",
            "mdl_01arz3ndektsv4rrffq69g5fav0",
            "mdl_81arz3ndekts",
            "mdl_01arz3ndekti",
        ] {
            if value.starts_with("tsk_") {
                assert!(value.parse::<TaskIdSelector>().is_err(), "accepted {value}");
            } else {
                assert!(
                    value.parse::<ModelIdSelector>().is_err(),
                    "accepted {value}"
                );
            }
        }
    }

    #[test]
    fn parses_qualified_remote_references() {
        let reference: RemoteModelRef = "huggingface:Qwen/Qwen3@refs/pr/2".parse().unwrap();
        assert_eq!(reference.source, Some(RemoteSource::Huggingface));
        assert_eq!(reference.namespace, "Qwen");
        assert_eq!(reference.repository, "Qwen3");
        assert_eq!(reference.revision.as_deref(), Some("refs/pr/2"));
        assert_eq!(reference.to_string(), "huggingface:Qwen/Qwen3@refs/pr/2");
        assert!("local:Qwen/Qwen3".parse::<RemoteModelRef>().is_err());
    }

    #[test]
    fn local_name_keeps_display_and_normalized_identity_separate() {
        let name = LocalModelName::from_normalized_parts("Qwen/Local", "qwen/local").unwrap();
        assert_eq!(name.display(), "Qwen/Local");
        assert_eq!(name.normalized(), "qwen/local");
        for invalid in [
            "",
            " name",
            "name other",
            "line\nbreak",
            "zero\u{200d}width",
        ] {
            assert!(LocalModelName::from_normalized_parts(invalid, invalid).is_err());
        }
        for valid in ["name/other", "mdl_name", "tsk_name", ".", ".."] {
            assert!(LocalModelName::from_normalized_parts(valid, valid).is_ok());
        }
    }

    #[test]
    fn content_digest_defines_the_local_revision() {
        let digest: ContentDigest = format!("{}{}", "a".repeat(40), "b".repeat(24))
            .parse()
            .unwrap();
        assert_eq!(digest.resolved_revision(), "a".repeat(40));
        assert!("A".repeat(64).parse::<ContentDigest>().is_err());
    }

    #[test]
    fn state_machine_exhaustively_matches_each_task_profile() {
        let profiles = [
            (TaskKind::Pull, Ownership::Managed),
            (TaskKind::Import, Ownership::External),
            (TaskKind::Import, Ownership::Managed),
            (TaskKind::Push, Ownership::Managed),
            (TaskKind::Receive, Ownership::Managed),
        ];
        for (kind, ownership) in profiles {
            let mut allowed = vec![
                (TaskStatus::Queued, TaskStatus::Resolving),
                (TaskStatus::Resolving, TaskStatus::Verifying),
                (TaskStatus::Verifying, TaskStatus::Completed),
            ];
            let active: &[TaskStatus] = match (kind, ownership) {
                (TaskKind::Pull, _) => {
                    allowed.extend([
                        (TaskStatus::Queued, TaskStatus::Downloading),
                        (TaskStatus::Resolving, TaskStatus::Downloading),
                        (TaskStatus::Downloading, TaskStatus::Resolving),
                        (TaskStatus::Downloading, TaskStatus::Verifying),
                    ]);
                    &[
                        TaskStatus::Queued,
                        TaskStatus::Resolving,
                        TaskStatus::Downloading,
                        TaskStatus::Verifying,
                    ]
                }
                (TaskKind::Import, Ownership::External) => &[
                    TaskStatus::Queued,
                    TaskStatus::Resolving,
                    TaskStatus::Verifying,
                ],
                (TaskKind::Import, Ownership::Managed) => {
                    allowed.extend([
                        (TaskStatus::Resolving, TaskStatus::Copying),
                        (TaskStatus::Copying, TaskStatus::Verifying),
                    ]);
                    &[
                        TaskStatus::Queued,
                        TaskStatus::Resolving,
                        TaskStatus::Copying,
                        TaskStatus::Verifying,
                    ]
                }
                (TaskKind::Push, _) => {
                    allowed.retain(|edge| *edge == (TaskStatus::Queued, TaskStatus::Resolving));
                    allowed.extend([
                        (TaskStatus::Resolving, TaskStatus::Uploading),
                        (TaskStatus::Uploading, TaskStatus::Committing),
                        (TaskStatus::Committing, TaskStatus::Completed),
                    ]);
                    &[
                        TaskStatus::Queued,
                        TaskStatus::Resolving,
                        TaskStatus::Uploading,
                        TaskStatus::Committing,
                    ]
                }
                (TaskKind::Receive, _) => {
                    allowed.retain(|edge| {
                        *edge != (TaskStatus::Queued, TaskStatus::Resolving)
                            && *edge != (TaskStatus::Resolving, TaskStatus::Verifying)
                    });
                    allowed.extend([
                        (TaskStatus::Queued, TaskStatus::Receiving),
                        (TaskStatus::Receiving, TaskStatus::Verifying),
                    ]);
                    &[
                        TaskStatus::Queued,
                        TaskStatus::Receiving,
                        TaskStatus::Verifying,
                    ]
                }
            };
            for &status in active {
                allowed.push((status, TaskStatus::Failed));
                if status != TaskStatus::Committing {
                    allowed.push((status, TaskStatus::Canceled));
                }
            }
            for &current in TaskStatus::ALL {
                for &next in TaskStatus::ALL {
                    assert_eq!(
                        current.can_transition_to(next, kind, ownership),
                        allowed.contains(&(current, next)),
                        "unexpected {kind}/{ownership} transition {current} -> {next}"
                    );
                }
            }
        }
    }

    #[test]
    fn error_catalog_has_the_frozen_codes() {
        assert_eq!(ErrorCode::ALL.len(), 72);
        assert_eq!(
            ErrorCode::RegistrySchemaMismatch.as_str(),
            "REGISTRY_SCHEMA_MISMATCH"
        );
        assert_eq!(
            serde_json::to_string(&ErrorCode::TargetAmbiguous).unwrap(),
            "\"TARGET_AMBIGUOUS\""
        );
    }

    #[test]
    fn shell_mapping_matches_the_frozen_error_catalog() {
        let catalog_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-error-catalog-v2.json");
        let catalog: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(catalog_path).unwrap()).unwrap();
        let errors = catalog["errors"].as_array().unwrap();
        assert_eq!(errors.len(), ErrorCode::ALL.len());
        for code in ErrorCode::ALL {
            let entry = errors
                .iter()
                .find(|entry| entry["code"] == code.as_str())
                .unwrap_or_else(|| panic!("missing catalog entry for {code}"));
            assert_eq!(entry["exit_code"], u64::from(code.shell_exit_code()));
            assert_eq!(entry["default_retryable"], code.default_retryable());
        }
    }
}
