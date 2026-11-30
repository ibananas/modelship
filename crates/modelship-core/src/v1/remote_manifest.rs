use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::domain::ContentDigest;
use super::local::LOCAL_SNAPSHOT_DOMAIN;
use super::pull::{ChecksumKind, ManifestFile};

pub const REMOTE_MANIFEST_PAGE_DOMAIN: &[u8] = b"modelship-remote-manifest-page-v1\0";
pub const MAX_REMOTE_FILES: u64 = 100_000;
pub const MAX_REMOTE_PAGE_ITEMS: usize = 256;
pub const MAX_REMOTE_PAGE_BYTES: usize = 256 * 1024;
pub const MAX_REMOTE_PATH_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteManifestFile {
    pub file_index: u64,
    pub relative_path: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteManifestPage {
    pub schema_version: String,
    pub operation_id: String,
    pub page_index: u32,
    pub final_page: bool,
    pub total_files: u64,
    pub total_size_bytes: u64,
    pub content_digest: ContentDigest,
    pub page_digest: String,
    pub items: Vec<RemoteManifestFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RemoteManifestError {
    #[error("invalid remote manifest: {0}")]
    Invalid(String),
    #[error("remote manifest integer or byte count overflow")]
    Overflow,
}

impl RemoteManifestFile {
    /// Validates one immutable remote manifest item.
    ///
    /// # Errors
    ///
    /// Returns an error for an out-of-range index, unsafe path, or invalid digest.
    pub fn validate(&self) -> Result<(), RemoteManifestError> {
        if self.file_index >= MAX_REMOTE_FILES {
            return Err(invalid("file index exceeds the protocol limit"));
        }
        validate_relative_path(&self.relative_path)?;
        decode_sha256(&self.sha256)
            .ok_or_else(|| invalid("file SHA-256 must be 64 lowercase hexadecimal characters"))?;
        Ok(())
    }

    #[must_use]
    pub fn as_manifest_file(&self) -> ManifestFile {
        ManifestFile {
            relative_path: self.relative_path.clone(),
            size_bytes: Some(self.size_bytes),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(self.sha256.clone()),
            source_etag: Some(format!("\"sha256:{}\"", self.sha256)),
        }
    }
}

impl RemoteManifestPage {
    /// Validates the closed page, frozen digest, and protocol resource bounds.
    ///
    /// # Errors
    ///
    /// Returns an error when any page field or item violates the v1 contract.
    pub fn validate(&self) -> Result<(), RemoteManifestError> {
        if self.schema_version != "1" {
            return Err(invalid("schema_version must be 1"));
        }
        validate_operation_id(&self.operation_id)?;
        if !(1..=MAX_REMOTE_FILES).contains(&self.total_files) {
            return Err(invalid("total_files is outside 1..=100000"));
        }
        if self.items.is_empty() || self.items.len() > MAX_REMOTE_PAGE_ITEMS {
            return Err(invalid("a page must contain between 1 and 256 items"));
        }
        let mut previous_index = None;
        let mut previous_path: Option<&[u8]> = None;
        for item in &self.items {
            item.validate()?;
            if previous_index.is_some_and(|index| item.file_index != index + 1) {
                return Err(invalid("file indexes in a page must be consecutive"));
            }
            if previous_path.is_some_and(|path| path >= item.relative_path.as_bytes()) {
                return Err(invalid("paths in a page must be strictly bytewise sorted"));
            }
            previous_index = Some(item.file_index);
            previous_path = Some(item.relative_path.as_bytes());
        }
        if previous_index.is_some_and(|index| index >= self.total_files) {
            return Err(invalid("file index exceeds the declared total"));
        }
        if self.final_page && previous_index.is_some_and(|index| index + 1 != self.total_files) {
            return Err(invalid("the final page does not end at total_files"));
        }
        let expected = self.computed_page_digest()?;
        if self.page_digest != expected {
            return Err(invalid("page_digest does not match the frozen framing"));
        }
        let encoded = serde_json::to_vec(self)
            .map_err(|error| invalid(format!("cannot encode manifest page: {error}")))?;
        if encoded.len() > MAX_REMOTE_PAGE_BYTES {
            return Err(invalid("encoded manifest page exceeds 256 KiB"));
        }
        Ok(())
    }

    /// Computes the P23 frozen binary digest for this page.
    ///
    /// # Errors
    ///
    /// Returns an error when a field cannot be represented by the frozen framing.
    pub fn computed_page_digest(&self) -> Result<String, RemoteManifestError> {
        page_digest(
            &self.operation_id,
            self.page_index,
            self.final_page,
            self.total_files,
            self.total_size_bytes,
            &self.content_digest,
            &self.items,
        )
    }
}

/// Computes the P23 frozen binary digest for one remote manifest page.
///
/// # Errors
///
/// Returns an error for invalid or unrepresentable fields.
#[allow(clippy::too_many_arguments)]
pub fn page_digest(
    operation_id: &str,
    page_index: u32,
    final_page: bool,
    total_files: u64,
    total_size_bytes: u64,
    content_digest: &ContentDigest,
    items: &[RemoteManifestFile],
) -> Result<String, RemoteManifestError> {
    validate_operation_id(operation_id)?;
    if items.is_empty() || items.len() > MAX_REMOTE_PAGE_ITEMS {
        return Err(invalid("a page must contain between 1 and 256 items"));
    }
    let operation = operation_id.as_bytes();
    let operation_length =
        u16::try_from(operation.len()).map_err(|_| RemoteManifestError::Overflow)?;
    let item_count = u16::try_from(items.len()).map_err(|_| RemoteManifestError::Overflow)?;
    let content_digest = decode_sha256(content_digest.as_str())
        .ok_or_else(|| invalid("content digest is not lowercase SHA-256"))?;
    let mut digest = Sha256::new();
    digest.update(REMOTE_MANIFEST_PAGE_DOMAIN);
    digest.update(operation_length.to_be_bytes());
    digest.update(operation);
    digest.update(page_index.to_be_bytes());
    digest.update([u8::from(final_page)]);
    digest.update(total_files.to_be_bytes());
    digest.update(total_size_bytes.to_be_bytes());
    digest.update(content_digest);
    digest.update(item_count.to_be_bytes());
    for item in items {
        item.validate()?;
        let path = item.relative_path.as_bytes();
        let path_length = u32::try_from(path.len()).map_err(|_| RemoteManifestError::Overflow)?;
        let sha256 =
            decode_sha256(&item.sha256).ok_or_else(|| invalid("file SHA-256 is invalid"))?;
        digest.update(item.file_index.to_be_bytes());
        digest.update(path_length.to_be_bytes());
        digest.update(path);
        digest.update(item.size_bytes.to_be_bytes());
        digest.update(sha256);
    }
    Ok(format!("{:x}", digest.finalize()))
}

/// Incrementally computes the existing local snapshot content digest without
/// retaining the complete manifest in memory.
pub struct ContentDigestBuilder {
    digest: Sha256,
    next_index: u64,
    total_size: u64,
    previous_path: Option<Vec<u8>>,
}

impl Default for ContentDigestBuilder {
    fn default() -> Self {
        let mut digest = Sha256::new();
        digest.update(LOCAL_SNAPSHOT_DOMAIN);
        Self {
            digest,
            next_index: 0,
            total_size: 0,
            previous_path: None,
        }
    }
}

impl ContentDigestBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the next globally ordered item.
    ///
    /// # Errors
    ///
    /// Returns an error for an index gap, unsafe or unsorted path, invalid hash,
    /// or aggregate overflow.
    pub fn push(&mut self, item: &RemoteManifestFile) -> Result<(), RemoteManifestError> {
        item.validate()?;
        if item.file_index != self.next_index {
            return Err(invalid(
                "manifest file indexes must start at zero and be consecutive",
            ));
        }
        if self
            .previous_path
            .as_deref()
            .is_some_and(|path| path >= item.relative_path.as_bytes())
        {
            return Err(invalid("manifest paths must be globally bytewise sorted"));
        }
        let path = item.relative_path.as_bytes();
        let path_length = u64::try_from(path.len()).map_err(|_| RemoteManifestError::Overflow)?;
        let sha256 =
            decode_sha256(&item.sha256).ok_or_else(|| invalid("file SHA-256 is invalid"))?;
        self.digest.update(path_length.to_be_bytes());
        self.digest.update(path);
        self.digest.update(item.size_bytes.to_be_bytes());
        self.digest.update(sha256);
        self.next_index = self
            .next_index
            .checked_add(1)
            .ok_or(RemoteManifestError::Overflow)?;
        self.total_size = self
            .total_size
            .checked_add(item.size_bytes)
            .ok_or(RemoteManifestError::Overflow)?;
        self.previous_path = Some(path.to_vec());
        Ok(())
    }

    /// Finalizes and validates declared aggregate values.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty/incomplete manifest or digest mismatch.
    pub fn finish(
        self,
        total_files: u64,
        total_size_bytes: u64,
        expected_digest: Option<&ContentDigest>,
    ) -> Result<ContentDigest, RemoteManifestError> {
        if self.next_index == 0
            || self.next_index != total_files
            || self.total_size != total_size_bytes
        {
            return Err(invalid(
                "manifest aggregates do not match the declared totals",
            ));
        }
        let actual: ContentDigest = format!("{:x}", self.digest.finalize())
            .parse()
            .map_err(|error: super::domain::DomainError| invalid(error.to_string()))?;
        if expected_digest.is_some_and(|expected| expected != &actual) {
            return Err(invalid(
                "content digest does not match the complete manifest",
            ));
        }
        Ok(actual)
    }

    #[must_use]
    pub const fn file_count(&self) -> u64 {
        self.next_index
    }

    #[must_use]
    pub const fn total_size_bytes(&self) -> u64 {
        self.total_size
    }
}

fn validate_relative_path(path: &str) -> Result<(), RemoteManifestError> {
    if path.is_empty()
        || path.len() > MAX_REMOTE_PATH_BYTES
        || path.starts_with('/')
        || path.contains('\0')
        || path.contains('\\')
        || path
            .split('/')
            .any(|component| component.is_empty() || matches!(component, "." | ".."))
    {
        return Err(invalid(
            "relative path is unsafe or exceeds 4096 UTF-8 bytes",
        ));
    }
    Ok(())
}

fn validate_operation_id(value: &str) -> Result<(), RemoteManifestError> {
    let suffix = value
        .strip_prefix("exp_")
        .or_else(|| value.strip_prefix("xfr_"))
        .ok_or_else(|| invalid("operation_id must use the exp_ or xfr_ prefix"))?;
    if suffix.len() != 26
        || !suffix.as_bytes().first().is_some_and(|value| matches!(value, b'0'..=b'7'))
        || !suffix.bytes().all(|value| {
            matches!(value, b'0'..=b'9' | b'A'..=b'H' | b'J'..=b'K' | b'M'..=b'N' | b'P'..=b'T' | b'V'..=b'Z')
        })
    {
        return Err(invalid("operation_id is not a canonical prefixed ULID"));
    }
    Ok(())
}

fn decode_sha256(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut bytes = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let high = hex_digit(pair[0])?;
        let low = hex_digit(pair[1])?;
        bytes[index] = (high << 4) | low;
    }
    Some(bytes)
}

const fn hex_digit(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

fn invalid(message: impl Into<String>) -> RemoteManifestError {
    RemoteManifestError::Invalid(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(index: u64, path: &str, payload: &[u8]) -> RemoteManifestFile {
        RemoteManifestFile {
            file_index: index,
            relative_path: path.to_owned(),
            size_bytes: u64::try_from(payload.len()).unwrap(),
            sha256: format!("{:x}", Sha256::digest(payload)),
        }
    }

    #[test]
    fn page_digest_matches_the_frozen_p23_vectors() {
        let content_digest: ContentDigest =
            "f43d7ee79f1597a36c50e08a4a3fc0308fcecb70e2aa02a62adfd922b12bec1a"
                .parse()
                .unwrap();
        let first = page_digest(
            "exp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            0,
            false,
            2,
            5,
            &content_digest,
            &[item(0, "config.json", b"{}")],
        )
        .unwrap();
        assert_eq!(
            first,
            "9996294ed91d48fb8c5dc69c2fa2a4208229bf6141bfc2e8080fd50bb1f0f6b9"
        );
        let final_page = page_digest(
            "exp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            1,
            true,
            2,
            5,
            &content_digest,
            &[item(1, "weights/model.bin", b"abc")],
        )
        .unwrap();
        assert_eq!(
            final_page,
            "ef12ef229af51cbc401ab138e0fa367cbff6648bc7f282eecdf56c9038c7fa7a"
        );
    }

    #[test]
    fn streaming_content_digest_matches_the_existing_local_digest() {
        let items = [
            item(0, "config.json", b"{}"),
            item(1, "weights/model.bin", b"abc"),
        ];
        let files = items
            .iter()
            .map(RemoteManifestFile::as_manifest_file)
            .collect::<Vec<_>>();
        let expected = super::super::local::content_digest(&files).unwrap();
        let mut builder = ContentDigestBuilder::new();
        for item in &items {
            builder.push(item).unwrap();
        }
        assert_eq!(builder.finish(2, 5, Some(&expected)).unwrap(), expected);
    }

    #[test]
    fn validation_rejects_unsafe_paths_and_unbounded_pages() {
        let mut unsafe_item = item(0, "../secret", b"x");
        assert!(unsafe_item.validate().is_err());
        unsafe_item.relative_path = "safe".to_owned();
        unsafe_item.sha256 = "A".repeat(64);
        assert!(unsafe_item.validate().is_err());
    }
}
