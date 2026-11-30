use sha2::{Digest, Sha256};
use thiserror::Error;

use super::domain::ContentDigest;
use super::pull::{ChecksumKind, ManifestFile, validate_manifest};

pub const LOCAL_SNAPSHOT_DOMAIN: &[u8] = b"modelship-local-snapshot-v1\0";

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LocalSnapshotError {
    #[error("invalid local snapshot manifest: {0}")]
    InvalidManifest(String),
    #[error("local snapshot file does not have a SHA-256 checksum: {0}")]
    MissingSha256(String),
    #[error("local snapshot file has an invalid SHA-256 checksum: {0}")]
    InvalidSha256(String),
    #[error("local snapshot path is too long: {0}")]
    PathTooLong(String),
}

/// Computes the frozen `modelship-local-snapshot-v1` digest from a stable
/// bytewise-sorted per-file manifest.
///
/// # Errors
///
/// Returns an error for an unsafe or unsorted manifest, an unknown file size,
/// or a missing/invalid SHA-256 checksum.
pub fn content_digest(files: &[ManifestFile]) -> Result<ContentDigest, LocalSnapshotError> {
    validate_manifest(files)
        .map_err(|error| LocalSnapshotError::InvalidManifest(error.to_string()))?;
    let mut digest = Sha256::new();
    digest.update(LOCAL_SNAPSHOT_DOMAIN);
    for file in files {
        let checksum = match (file.checksum_kind, file.checksum_value.as_deref()) {
            (ChecksumKind::Sha256, Some(value)) => decode_sha256(value, &file.relative_path)?,
            _ => {
                return Err(LocalSnapshotError::MissingSha256(
                    file.relative_path.clone(),
                ));
            }
        };
        let path = file.relative_path.as_bytes();
        let path_length = u64::try_from(path.len())
            .map_err(|_| LocalSnapshotError::PathTooLong(file.relative_path.clone()))?;
        let size = file.size_bytes.ok_or_else(|| {
            LocalSnapshotError::InvalidManifest(format!(
                "manifest file has unknown size: {}",
                file.relative_path
            ))
        })?;
        digest.update(path_length.to_be_bytes());
        digest.update(path);
        digest.update(size.to_be_bytes());
        digest.update(checksum);
    }
    format!("{:x}", digest.finalize())
        .parse()
        .map_err(|error: super::domain::DomainError| {
            LocalSnapshotError::InvalidManifest(error.to_string())
        })
}

fn decode_sha256(value: &str, path: &str) -> Result<[u8; 32], LocalSnapshotError> {
    if value.len() != 64 {
        return Err(LocalSnapshotError::InvalidSha256(path.to_owned()));
    }
    let mut bytes = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let high =
            hex_digit(pair[0]).ok_or_else(|| LocalSnapshotError::InvalidSha256(path.to_owned()))?;
        let low =
            hex_digit(pair[1]).ok_or_else(|| LocalSnapshotError::InvalidSha256(path.to_owned()))?;
        bytes[index] = (high << 4) | low;
    }
    Ok(bytes)
}

const fn hex_digit(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, size: u64, checksum: &str) -> ManifestFile {
        ManifestFile {
            relative_path: path.to_owned(),
            size_bytes: Some(size),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(checksum.to_owned()),
            source_etag: None,
        }
    }

    #[test]
    fn digest_matches_the_frozen_binary_framing() {
        let files = [
            file("config.json", 2, &format!("{:x}", Sha256::digest(b"{}"))),
            file(
                "weights/model.bin",
                3,
                &format!("{:x}", Sha256::digest(b"abc")),
            ),
        ];
        let actual = content_digest(&files).unwrap();

        let mut expected = Sha256::new();
        expected.update(LOCAL_SNAPSHOT_DOMAIN);
        for (path, payload) in [
            ("config.json", b"{}".as_slice()),
            ("weights/model.bin", b"abc".as_slice()),
        ] {
            expected.update(u64::try_from(path.len()).unwrap().to_be_bytes());
            expected.update(path.as_bytes());
            expected.update(u64::try_from(payload.len()).unwrap().to_be_bytes());
            expected.update(Sha256::digest(payload));
        }
        assert_eq!(actual.as_str(), format!("{:x}", expected.finalize()));
        assert_eq!(actual.resolved_revision().len(), 40);
    }

    #[test]
    fn digest_rejects_non_sha256_and_unstable_order() {
        let mut missing = file("a", 1, &"a".repeat(64));
        missing.checksum_kind = ChecksumKind::None;
        missing.checksum_value = None;
        assert!(matches!(
            content_digest(&[missing]),
            Err(LocalSnapshotError::MissingSha256(_))
        ));
        assert!(matches!(
            content_digest(&[file("b", 1, &"b".repeat(64)), file("a", 1, &"a".repeat(64)),]),
            Err(LocalSnapshotError::InvalidManifest(_))
        ));
    }
}
