use std::fmt::{self, Display};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;
use ulid::Ulid;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DomainError {
    #[error("invalid model reference: {0}")]
    InvalidModelRef(String),
    #[error("invalid source: {0}")]
    InvalidSource(String),
    #[error("invalid {kind}: {value}")]
    InvalidValue { kind: &'static str, value: String },
    #[error("invalid {kind}: {value}")]
    InvalidId { kind: &'static str, value: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelSource {
    Huggingface,
    Modelscope,
    Local,
}

impl Display for ModelSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Huggingface => "huggingface",
            Self::Modelscope => "modelscope",
            Self::Local => "local",
        })
    }
}

impl FromStr for ModelSource {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "huggingface" => Ok(Self::Huggingface),
            "modelscope" => Ok(Self::Modelscope),
            "local" => Ok(Self::Local),
            _ => Err(DomainError::InvalidSource(value.to_owned())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ModelRef {
    pub namespace: String,
    pub repository: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

impl ModelRef {
    #[must_use]
    pub fn repository_id(&self) -> String {
        format!("{}/{}", self.namespace, self.repository)
    }
}

impl Display for ModelRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.namespace, self.repository)?;
        if let Some(revision) = &self.revision {
            write!(formatter, "@{revision}")?;
        }
        Ok(())
    }
}

impl FromStr for ModelRef {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (repository_id, revision) = match value.split_once('@') {
            Some((repository_id, revision))
                if !revision.is_empty() && !revision.contains('@') && valid_revision(revision) =>
            {
                (repository_id, Some(revision.to_owned()))
            }
            Some(_) => return Err(DomainError::InvalidModelRef(value.to_owned())),
            None => (value, None),
        };
        let Some((namespace, repository)) = repository_id.split_once('/') else {
            return Err(DomainError::InvalidModelRef(value.to_owned()));
        };
        if repository.contains('/')
            || !valid_repository_component(namespace)
            || !valid_repository_component(repository)
        {
            return Err(DomainError::InvalidModelRef(value.to_owned()));
        }
        Ok(Self {
            namespace: namespace.to_owned(),
            repository: repository.to_owned(),
            revision,
        })
    }
}

fn valid_repository_component(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && !value.chars().any(|character| {
            character.is_control() || character.is_whitespace() || "\\/@".contains(character)
        })
}

fn valid_revision(value: &str) -> bool {
    !value.is_empty()
        && value
            .split('/')
            .all(|component| !component.is_empty() && component != "." && component != "..")
        && !value.chars().any(|character| {
            character.is_control() || character.is_whitespace() || character == '\\'
        })
}

pub const MIN_ID_SELECTOR_SUFFIX_LENGTH: usize = 12;
const ULID_STRING_LENGTH: usize = 26;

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

fn parse_id_selector(
    value: &str,
    prefix: &'static str,
    kind: &'static str,
) -> Result<String, DomainError> {
    let Some(raw_suffix) = value.strip_prefix(prefix) else {
        return Err(invalid_id(kind, value));
    };
    let suffix = raw_suffix.to_ascii_uppercase();
    if !(MIN_ID_SELECTOR_SUFFIX_LENGTH..=ULID_STRING_LENGTH).contains(&suffix.len())
        || !has_valid_ulid_leading_character(&suffix)
        || !suffix.bytes().all(is_crockford_character)
    {
        return Err(invalid_id(kind, value));
    }
    Ok(format!("{prefix}{suffix}"))
}

macro_rules! prefixed_id {
    ($name:ident, $prefix:literal, $kind:literal) => {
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
    };
}

prefixed_id!(ModelId, "mdl_", "model ID");
prefixed_id!(RequestId, "req_", "request ID");

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskId(String);

impl TaskId {
    #[must_use]
    pub fn new() -> Self {
        Self(format!("pull_{}", Ulid::new()))
    }

    #[must_use]
    pub fn new_import() -> Self {
        Self(format!("imp_{}", Ulid::new()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn prefix(&self) -> &'static str {
        if self.0.starts_with("imp_") {
            "imp_"
        } else {
            "pull_"
        }
    }
}

impl Default for TaskId {
    fn default() -> Self {
        Self::new()
    }
}

impl Display for TaskId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for TaskId {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (prefix, raw_ulid) =
            task_id_parts(value).ok_or_else(|| invalid_id("task ID", value))?;
        if !has_valid_ulid_leading_character(raw_ulid) {
            return Err(invalid_id("task ID", value));
        }
        let ulid = Ulid::from_string(raw_ulid).map_err(|_| invalid_id("task ID", value))?;
        Ok(Self(format!("{prefix}{ulid}")))
    }
}

impl Serialize for TaskId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for TaskId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

fn task_id_parts(value: &str) -> Option<(&'static str, &str)> {
    if let Some(suffix) = value.strip_prefix("pull_") {
        Some(("pull_", suffix))
    } else {
        value.strip_prefix("imp_").map(|suffix| ("imp_", suffix))
    }
}

macro_rules! prefixed_id_selector {
    ($name:ident, $prefix:literal, $kind:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            #[must_use]
            pub fn is_exact(&self) -> bool {
                self.suffix().len() == ULID_STRING_LENGTH
            }

            #[must_use]
            pub fn suffix(&self) -> &str {
                &self.0[$prefix.len()..]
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
                parse_id_selector(value, $prefix, $kind).map(Self)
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
    };
}

prefixed_id_selector!(ModelIdSelector, "mdl_", "model ID selector");
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskIdSelector(String);

impl TaskIdSelector {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn is_exact(&self) -> bool {
        self.suffix().len() == ULID_STRING_LENGTH
    }

    #[must_use]
    pub fn suffix(&self) -> &str {
        &self.0[self.prefix().len()..]
    }

    #[must_use]
    pub fn prefix(&self) -> &'static str {
        if self.0.starts_with("imp_") {
            "imp_"
        } else {
            "pull_"
        }
    }
}

impl Display for TaskIdSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for TaskIdSelector {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (prefix, suffix) =
            task_id_parts(value).ok_or_else(|| invalid_id("task ID selector", value))?;
        let suffix = suffix.to_ascii_uppercase();
        if !(MIN_ID_SELECTOR_SUFFIX_LENGTH..=ULID_STRING_LENGTH).contains(&suffix.len())
            || !has_valid_ulid_leading_character(&suffix)
            || !suffix.bytes().all(is_crockford_character)
        {
            return Err(invalid_id("task ID selector", value));
        }
        Ok(Self(format!("{prefix}{suffix}")))
    }
}

impl Serialize for TaskIdSelector {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for TaskIdSelector {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ModelSelector {
    Id(ModelIdSelector),
    Ref(ModelRef),
    Local(String),
}

impl Display for ModelSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(selector) => Display::fmt(selector, formatter),
            Self::Ref(model_ref) => Display::fmt(model_ref, formatter),
            Self::Local(name) => formatter.write_str(name),
        }
    }
}

impl FromStr for ModelSelector {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if !value.contains('/') && value.starts_with("mdl_") {
            value.parse().map(Self::Id)
        } else if value.contains('/') {
            value.parse().map(Self::Ref)
        } else if valid_repository_component(value) {
            Ok(Self::Local(value.to_owned()))
        } else {
            Err(DomainError::InvalidModelRef(value.to_owned()))
        }
    }
}

impl Serialize for ModelSelector {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ModelSelector {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TaskSelector {
    Id(TaskIdSelector),
    Model(ModelSelector),
}

impl Display for TaskSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(selector) => Display::fmt(selector, formatter),
            Self::Model(selector) => Display::fmt(selector, formatter),
        }
    }
}

impl FromStr for TaskSelector {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if !value.contains('/') && (value.starts_with("pull_") || value.starts_with("imp_")) {
            value.parse().map(Self::Id)
        } else {
            value.parse().map(Self::Model)
        }
    }
}

impl Serialize for TaskSelector {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for TaskSelector {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Queued,
    Resolving,
    Downloading,
    Verifying,
    Completed,
    Failed,
    Canceled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileProgressStatus {
    Pending,
    Downloading,
    Cached,
    Completed,
    Retrying,
    Failed,
}

impl TaskStatus {
    pub const ALL: [Self; 7] = [
        Self::Queued,
        Self::Resolving,
        Self::Downloading,
        Self::Verifying,
        Self::Completed,
        Self::Failed,
        Self::Canceled,
    ];

    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Queued, Self::Resolving | Self::Canceled)
                | (
                    Self::Resolving,
                    Self::Downloading | Self::Verifying | Self::Failed | Self::Canceled
                )
                | (
                    Self::Downloading,
                    Self::Resolving | Self::Verifying | Self::Failed | Self::Canceled
                )
                | (
                    Self::Verifying,
                    Self::Completed | Self::Failed | Self::Canceled
                )
        )
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }

    #[must_use]
    pub const fn is_active(self) -> bool {
        matches!(
            self,
            Self::Queued | Self::Resolving | Self::Downloading | Self::Verifying
        )
    }
}

impl Display for TaskStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = serde_json::to_value(self).map_err(|_| fmt::Error)?;
        formatter.write_str(value.as_str().ok_or(fmt::Error)?)
    }
}

impl FromStr for TaskStatus {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        serde_json::from_value(serde_json::Value::String(value.to_owned())).map_err(|_| {
            DomainError::InvalidValue {
                kind: "task status",
                value: value.to_owned(),
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationStatus {
    Pending,
    Verified,
    Failed,
}

impl Display for VerificationStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = serde_json::to_value(self).map_err(|_| fmt::Error)?;
        formatter.write_str(value.as_str().ok_or(fmt::Error)?)
    }
}

impl FromStr for VerificationStatus {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        serde_json::from_value(serde_json::Value::String(value.to_owned())).map_err(|_| {
            DomainError::InvalidValue {
                kind: "verification status",
                value: value.to_owned(),
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChecksumKind {
    Sha256,
    Md5,
    None,
}

impl Display for ChecksumKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = serde_json::to_value(self).map_err(|_| fmt::Error)?;
        formatter.write_str(value.as_str().ok_or(fmt::Error)?)
    }
}

impl FromStr for ChecksumKind {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        serde_json::from_value(serde_json::Value::String(value.to_owned())).map_err(|_| {
            DomainError::InvalidValue {
                kind: "checksum kind",
                value: value.to_owned(),
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelListStatus {
    Completed,
    Failed,
    Active,
    All,
}

impl Display for ModelListStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = serde_json::to_value(self).map_err(|_| fmt::Error)?;
        formatter.write_str(value.as_str().ok_or(fmt::Error)?)
    }
}

impl FromStr for ModelListStatus {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        serde_json::from_value(serde_json::Value::String(value.to_owned())).map_err(|_| {
            DomainError::InvalidValue {
                kind: "model list status",
                value: value.to_owned(),
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidArgument,
    SelectionRequired,
    InvalidModelRef,
    InvalidSource,
    ConfigInvalid,
    PathNotWritable,
    DaemonStartFailed,
    DaemonUnavailable,
    ProtocolVersionMismatch,
    RegistryOpenFailed,
    RegistryMigrationFailed,
    StateConflict,
    ModelNotFound,
    RevisionNotFound,
    AuthRequired,
    Forbidden,
    LicenseRequired,
    RateLimited,
    NetworkError,
    ServerError,
    WorkerStartFailed,
    WorkerCrashed,
    WorkerProtocolError,
    DiskFull,
    IntegrityError,
    AtomicReplaceUnsupported,
    CommitRecoveryRequired,
    InteractionRequired,
    PullPlanExpired,
    TaskNotFound,
    ModelNotFoundLocal,
}

impl ErrorCode {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::SelectionRequired => "SELECTION_REQUIRED",
            Self::InvalidModelRef => "INVALID_MODEL_REF",
            Self::InvalidSource => "INVALID_SOURCE",
            Self::ConfigInvalid => "CONFIG_INVALID",
            Self::PathNotWritable => "PATH_NOT_WRITABLE",
            Self::DaemonStartFailed => "DAEMON_START_FAILED",
            Self::DaemonUnavailable => "DAEMON_UNAVAILABLE",
            Self::ProtocolVersionMismatch => "PROTOCOL_VERSION_MISMATCH",
            Self::RegistryOpenFailed => "REGISTRY_OPEN_FAILED",
            Self::RegistryMigrationFailed => "REGISTRY_MIGRATION_FAILED",
            Self::StateConflict => "STATE_CONFLICT",
            Self::ModelNotFound => "MODEL_NOT_FOUND",
            Self::RevisionNotFound => "REVISION_NOT_FOUND",
            Self::AuthRequired => "AUTH_REQUIRED",
            Self::Forbidden => "FORBIDDEN",
            Self::LicenseRequired => "LICENSE_REQUIRED",
            Self::RateLimited => "RATE_LIMITED",
            Self::NetworkError => "NETWORK_ERROR",
            Self::ServerError => "SERVER_ERROR",
            Self::WorkerStartFailed => "WORKER_START_FAILED",
            Self::WorkerCrashed => "WORKER_CRASHED",
            Self::WorkerProtocolError => "WORKER_PROTOCOL_ERROR",
            Self::DiskFull => "DISK_FULL",
            Self::IntegrityError => "INTEGRITY_ERROR",
            Self::AtomicReplaceUnsupported => "ATOMIC_REPLACE_UNSUPPORTED",
            Self::CommitRecoveryRequired => "COMMIT_RECOVERY_REQUIRED",
            Self::InteractionRequired => "INTERACTION_REQUIRED",
            Self::PullPlanExpired => "PULL_PLAN_EXPIRED",
            Self::TaskNotFound => "TASK_NOT_FOUND",
            Self::ModelNotFoundLocal => "MODEL_NOT_FOUND_LOCAL",
        }
    }
}

impl Display for ErrorCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::{
        ErrorCode, ModelId, ModelIdSelector, ModelRef, ModelSelector, ModelSource, TaskId,
        TaskIdSelector, TaskSelector, TaskStatus,
    };

    #[test]
    fn parses_model_reference_and_revision() {
        let reference = ModelRef::from_str("Qwen/Qwen3.6-27B@refs/pr/2").unwrap();
        assert_eq!(reference.namespace, "Qwen");
        assert_eq!(reference.repository, "Qwen3.6-27B");
        assert_eq!(reference.revision.as_deref(), Some("refs/pr/2"));
        assert_eq!(reference.to_string(), "Qwen/Qwen3.6-27B@refs/pr/2");
    }

    #[test]
    fn rejects_ambiguous_or_unsafe_model_references() {
        for value in [
            "Qwen",
            "/repo",
            "owner/",
            "owner/repo/extra",
            "../repo",
            "owner/..",
            "owner/repo@",
            "owner/repo@main@other",
            "owner/repo@../escape",
            "owner/repo@refs//main",
            "owner/repo@refs/./main",
            "owner/re po",
        ] {
            assert!(ModelRef::from_str(value).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn source_has_stable_text_and_json() {
        assert_eq!(
            ModelSource::from_str("modelscope").unwrap().to_string(),
            "modelscope"
        );
        assert_eq!(
            serde_json::to_string(&ModelSource::Huggingface).unwrap(),
            "\"huggingface\""
        );
        assert!(ModelSource::from_str("other").is_err());
    }

    #[test]
    fn prefixed_id_round_trips_and_rejects_wrong_prefix() {
        let id = ModelId::new();
        assert_eq!(ModelId::from_str(id.as_str()).unwrap(), id);
        assert!(ModelId::from_str("pull_01ARZ3NDEKTSV4RRFFQ69G5FAV").is_err());
        assert!(ModelId::from_str("mdl_01ARZ3NDEKTS").is_err());
        assert!(ModelId::from_str("mdl_81ARZ3NDEKTSV4RRFFQ69G5FAV").is_err());

        let model_id = ModelId::from_str("mdl_01arz3ndektsv4rrffq69g5fav").unwrap();
        assert_eq!(model_id.as_str(), "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV");
        let task_id = TaskId::from_str("pull_01arz3ndektsv4rrffq69g5fav").unwrap();
        assert_eq!(task_id.as_str(), "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV");
    }

    #[test]
    fn id_selectors_accept_normalized_prefixes_and_exact_ids() {
        let model = ModelIdSelector::from_str("mdl_01arz3ndekts").unwrap();
        assert_eq!(model.as_str(), "mdl_01ARZ3NDEKTS");
        assert_eq!(model.suffix(), "01ARZ3NDEKTS");
        assert!(!model.is_exact());

        let model = ModelIdSelector::from_str("mdl_01arz3ndektsv4rrffq69g5fav").unwrap();
        assert_eq!(model.as_str(), "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV");
        assert!(model.is_exact());

        let task = TaskIdSelector::from_str("pull_01arz3ndekts").unwrap();
        assert_eq!(task.as_str(), "pull_01ARZ3NDEKTS");
        assert_eq!(task.suffix(), "01ARZ3NDEKTS");
        assert!(!task.is_exact());
    }

    #[test]
    fn id_selectors_reject_unsafe_or_noncanonical_prefixes() {
        for value in [
            "mdl_01ARZ3NDEKT",
            "mdl_81ARZ3NDEKTS",
            "mdl_01ARZ3NDEKTI",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV0",
            "pull_01ARZ3NDEKTS",
        ] {
            assert!(
                ModelIdSelector::from_str(value).is_err(),
                "accepted {value}"
            );
        }
        for value in [
            "pull_01ARZ3NDEKT",
            "pull_81ARZ3NDEKTS",
            "pull_01ARZ3NDEKTO",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV0",
            "mdl_01ARZ3NDEKTS",
        ] {
            assert!(TaskIdSelector::from_str(value).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn model_selector_distinguishes_ids_from_model_references() {
        let id = ModelSelector::from_str("mdl_01arz3ndekts").unwrap();
        assert!(matches!(
            &id,
            ModelSelector::Id(selector) if selector.as_str() == "mdl_01ARZ3NDEKTS"
        ));
        assert_eq!(id.to_string(), "mdl_01ARZ3NDEKTS");

        let reference = ModelSelector::from_str("mdl_team/repo@refs/pr/2").unwrap();
        assert!(matches!(
            &reference,
            ModelSelector::Ref(model_ref)
                if model_ref.namespace == "mdl_team"
                    && model_ref.repository == "repo"
                    && model_ref.revision.as_deref() == Some("refs/pr/2")
        ));
        assert_eq!(reference.to_string(), "mdl_team/repo@refs/pr/2");
        assert_eq!(
            ModelSelector::from_str("Qwen").unwrap(),
            ModelSelector::Local("Qwen".to_owned())
        );

        let import_task = TaskId::from_str("imp_01arz3ndektsv4rrffq69g5fav").unwrap();
        assert_eq!(import_task.as_str(), "imp_01ARZ3NDEKTSV4RRFFQ69G5FAV");

        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"mdl_01ARZ3NDEKTS\"");
        assert_eq!(serde_json::from_str::<ModelSelector>(&json).unwrap(), id);
    }

    #[test]
    fn task_selector_accepts_task_ids_and_model_selectors() {
        let task = TaskSelector::from_str("pull_01arz3ndekts").unwrap();
        assert!(matches!(
            &task,
            TaskSelector::Id(selector) if selector.as_str() == "pull_01ARZ3NDEKTS"
        ));

        let model_id = TaskSelector::from_str("mdl_01arz3ndekts").unwrap();
        assert!(matches!(
            &model_id,
            TaskSelector::Model(ModelSelector::Id(selector))
                if selector.as_str() == "mdl_01ARZ3NDEKTS"
        ));

        let model_ref = TaskSelector::from_str("pull_team/repo@main").unwrap();
        assert!(matches!(
            &model_ref,
            TaskSelector::Model(ModelSelector::Ref(reference))
                if reference.namespace == "pull_team"
                    && reference.repository == "repo"
                    && reference.revision.as_deref() == Some("main")
        ));
        assert!(TaskSelector::from_str("pull_01ARZ3NDEKT").is_err());

        let json = serde_json::to_string(&task).unwrap();
        assert_eq!(json, "\"pull_01ARZ3NDEKTS\"");
        assert_eq!(serde_json::from_str::<TaskSelector>(&json).unwrap(), task);
    }

    #[test]
    fn state_machine_accepts_only_documented_transitions() {
        let allowed = [
            (TaskStatus::Queued, TaskStatus::Resolving),
            (TaskStatus::Queued, TaskStatus::Canceled),
            (TaskStatus::Resolving, TaskStatus::Downloading),
            (TaskStatus::Resolving, TaskStatus::Verifying),
            (TaskStatus::Resolving, TaskStatus::Failed),
            (TaskStatus::Resolving, TaskStatus::Canceled),
            (TaskStatus::Downloading, TaskStatus::Resolving),
            (TaskStatus::Downloading, TaskStatus::Verifying),
            (TaskStatus::Downloading, TaskStatus::Failed),
            (TaskStatus::Downloading, TaskStatus::Canceled),
            (TaskStatus::Verifying, TaskStatus::Completed),
            (TaskStatus::Verifying, TaskStatus::Failed),
            (TaskStatus::Verifying, TaskStatus::Canceled),
        ];

        for current in TaskStatus::ALL {
            for next in TaskStatus::ALL {
                assert_eq!(
                    current.can_transition_to(next),
                    allowed.contains(&(current, next)),
                    "unexpected transition {current} -> {next}"
                );
            }
        }
    }

    #[test]
    fn terminal_and_active_statuses_are_disjoint() {
        for status in TaskStatus::ALL {
            assert_ne!(status.is_terminal(), status.is_active());
        }
    }

    #[test]
    fn error_code_serialization_is_stable() {
        assert_eq!(ErrorCode::StateConflict.as_str(), "STATE_CONFLICT");
        assert_eq!(ErrorCode::SelectionRequired.as_str(), "SELECTION_REQUIRED");
        assert_eq!(
            serde_json::to_string(&ErrorCode::SelectionRequired).unwrap(),
            "\"SELECTION_REQUIRED\""
        );
        assert_eq!(
            serde_json::to_string(&ErrorCode::PathNotWritable).unwrap(),
            "\"PATH_NOT_WRITABLE\""
        );
    }
}
