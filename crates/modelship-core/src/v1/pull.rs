use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::domain::{ErrorCode, RemoteSource};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChecksumKind {
    Sha256,
    Md5,
    None,
}

impl ChecksumKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sha256 => "sha256",
            Self::Md5 => "md5",
            Self::None => "none",
        }
    }
}

impl FromStr for ChecksumKind {
    type Err = PullValueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "sha256" => Ok(Self::Sha256),
            "md5" => Ok(Self::Md5),
            "none" => Ok(Self::None),
            _ => Err(PullValueError(format!("invalid checksum kind: {value}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileStatus {
    Pending,
    Downloading,
    Copying,
    Uploading,
    Receiving,
    Verifying,
    Cached,
    Completed,
    Retrying,
    Failed,
}

impl FileStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Downloading => "downloading",
            Self::Copying => "copying",
            Self::Uploading => "uploading",
            Self::Receiving => "receiving",
            Self::Verifying => "verifying",
            Self::Cached => "cached",
            Self::Completed => "completed",
            Self::Retrying => "retrying",
            Self::Failed => "failed",
        }
    }
}

impl FromStr for FileStatus {
    type Err = PullValueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "downloading" => Ok(Self::Downloading),
            "copying" => Ok(Self::Copying),
            "uploading" => Ok(Self::Uploading),
            "receiving" => Ok(Self::Receiving),
            "verifying" => Ok(Self::Verifying),
            "cached" => Ok(Self::Cached),
            "completed" => Ok(Self::Completed),
            "retrying" => Ok(Self::Retrying),
            "failed" => Ok(Self::Failed),
            _ => Err(PullValueError(format!("invalid file status: {value}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceAttemptStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
}

impl SourceAttemptStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

impl FromStr for SourceAttemptStatus {
    type Err = PullValueError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            _ => Err(PullValueError(format!(
                "invalid source attempt status: {value}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceAttempt {
    pub attempt_number: u64,
    pub source: RemoteSource,
    pub status: SourceAttemptStatus,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub error_code: Option<ErrorCode>,
    pub error_message: Option<String>,
    pub fallback: bool,
}

impl SourceAttempt {
    #[must_use]
    pub fn pending(attempt_number: u64, source: RemoteSource, fallback: bool) -> Self {
        Self {
            attempt_number,
            source,
            status: SourceAttemptStatus::Pending,
            started_at: None,
            finished_at: None,
            error_code: None,
            error_message: None,
            fallback,
        }
    }

    /// Validates timestamp and error fields for the recorded attempt status.
    ///
    /// # Errors
    ///
    /// Returns an error when the attempt number is zero or status metadata is
    /// incomplete or contradictory.
    pub fn validate(&self) -> Result<(), PullValueError> {
        if self.attempt_number == 0 {
            return Err(PullValueError(
                "source attempt number must be positive".to_owned(),
            ));
        }
        let has_error = self.error_code.is_some()
            && self
                .error_message
                .as_deref()
                .is_some_and(|message| !message.is_empty());
        let valid = match self.status {
            SourceAttemptStatus::Pending => {
                self.started_at.is_none()
                    && self.finished_at.is_none()
                    && self.error_code.is_none()
                    && self.error_message.is_none()
            }
            SourceAttemptStatus::Running => {
                self.started_at.is_some()
                    && self.finished_at.is_none()
                    && self.error_code.is_none()
                    && self.error_message.is_none()
            }
            SourceAttemptStatus::Succeeded => {
                self.started_at.is_some()
                    && self.finished_at.is_some()
                    && self.error_code.is_none()
                    && self.error_message.is_none()
            }
            SourceAttemptStatus::Failed => {
                self.started_at.is_some() && self.finished_at.is_some() && has_error
            }
        };
        if valid {
            Ok(())
        } else {
            Err(PullValueError(format!(
                "inconsistent source attempt metadata for attempt {}",
                self.attempt_number
            )))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestFile {
    pub relative_path: String,
    pub size_bytes: Option<u64>,
    pub checksum_kind: ChecksumKind,
    pub checksum_value: Option<String>,
    pub source_etag: Option<String>,
}

impl ManifestFile {
    /// Validates the source manifest path and checksum tuple.
    ///
    /// # Errors
    ///
    /// Returns an error for an unsafe path or inconsistent checksum metadata.
    pub fn validate(&self) -> Result<(), PullValueError> {
        let path = &self.relative_path;
        if path.is_empty()
            || path.starts_with('/')
            || path.contains('\\')
            || path
                .split('/')
                .any(|part| part.is_empty() || matches!(part, "." | ".."))
        {
            return Err(PullValueError(format!("unsafe manifest path: {path}")));
        }
        match (self.checksum_kind, self.checksum_value.as_deref()) {
            (ChecksumKind::None, None) => {}
            (ChecksumKind::Sha256, Some(value))
                if value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) => {}
            (ChecksumKind::Md5, Some(value))
                if value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) => {}
            _ => {
                return Err(PullValueError(format!(
                    "inconsistent checksum metadata for {path}"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskFileProgress {
    pub manifest: ManifestFile,
    pub status: FileStatus,
    pub bytes_completed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct PullValueError(String);

/// Validates a complete, deterministically ordered source manifest.
///
/// # Errors
///
/// Returns an error for invalid or duplicate paths, missing sizes, or overflow.
pub fn validate_manifest(files: &[ManifestFile]) -> Result<u64, PullValueError> {
    if files.is_empty() {
        return Err(PullValueError(
            "manifest must contain at least one file".to_owned(),
        ));
    }
    let mut previous: Option<&str> = None;
    let mut total = 0_u64;
    for file in files {
        file.validate()?;
        if previous.is_some_and(|path| path >= file.relative_path.as_str()) {
            return Err(PullValueError(
                "manifest paths must be unique and bytewise sorted".to_owned(),
            ));
        }
        let size = file.size_bytes.ok_or_else(|| {
            PullValueError(format!(
                "manifest file has unknown size: {}",
                file.relative_path
            ))
        })?;
        total = total
            .checked_add(size)
            .ok_or_else(|| PullValueError("manifest total size overflow".to_owned()))?;
        previous = Some(&file.relative_path);
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str) -> ManifestFile {
        ManifestFile {
            relative_path: path.to_owned(),
            size_bytes: Some(3),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some("a".repeat(64)),
            source_etag: None,
        }
    }

    #[test]
    fn manifest_requires_safe_sorted_unique_paths() {
        assert_eq!(validate_manifest(&[file("a"), file("b/c")]).unwrap(), 6);
        assert!(validate_manifest(&[]).is_err());
        assert!(validate_manifest(&[file("b"), file("a")]).is_err());
        assert!(validate_manifest(&[file("../a")]).is_err());
    }
}
