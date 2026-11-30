use std::fs::{self, File, Metadata};
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use modelship_core::domain::ChecksumKind;
use modelship_core::registry::NewModelFile;
use sha2::{Digest, Sha256};
use thiserror::Error;

const HASH_BUFFER_SIZE: usize = 1024 * 1024;
const MANIFEST_DOMAIN: &[u8] = b"modelship-local-snapshot-v1\0";

#[derive(Debug, Error)]
pub(crate) enum ImportError {
    #[error("{0}")]
    Invalid(String),
    #[error("local import was canceled")]
    Canceled,
    #[error("filesystem operation failed for {path}: {source}")]
    Io { path: PathBuf, source: io::Error },
}

#[derive(Debug)]
pub(crate) struct ScannedModel {
    pub revision: String,
    pub content_sha256: String,
    pub files: Vec<NewModelFile>,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScanProgress {
    pub bytes_total: u64,
    pub bytes_hashed: u64,
    pub files_total: usize,
    pub files_hashed: usize,
    pub current_file: Option<String>,
}

pub(crate) fn discover(root: &Path, recursive: bool) -> Result<Vec<PathBuf>, ImportError> {
    require_directory(root)?;
    if !recursive {
        return Ok(vec![root.to_path_buf()]);
    }
    let mut candidates = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        if is_model_root(&directory)? {
            candidates.push(directory);
            continue;
        }
        let mut children = child_directories(&directory)?;
        children.sort();
        children.reverse();
        pending.extend(children);
    }
    candidates.sort();
    if candidates.is_empty() {
        return Err(ImportError::Invalid(format!(
            "no model directories found below {}",
            root.display()
        )));
    }
    Ok(candidates)
}

#[cfg(test)]
pub(crate) fn scan(root: &Path) -> Result<ScannedModel, ImportError> {
    scan_with_progress(root, |_| {}, || false)
}

pub(crate) fn scan_with_progress<P, C>(
    root: &Path,
    mut report: P,
    mut canceled: C,
) -> Result<ScannedModel, ImportError>
where
    P: FnMut(ScanProgress),
    C: FnMut() -> bool,
{
    require_directory(root)?;
    let initial = collect_files(root)?;
    if initial.is_empty() {
        return Err(ImportError::Invalid(format!(
            "model directory is empty: {}",
            root.display()
        )));
    }
    let bytes_total = initial.iter().try_fold(0_u64, |total, (_, _, metadata)| {
        total
            .checked_add(metadata.len())
            .ok_or_else(|| ImportError::Invalid("model size exceeds supported range".to_owned()))
    })?;
    let files_total = initial.len();
    let mut bytes_hashed = 0_u64;
    report(ScanProgress {
        bytes_total,
        bytes_hashed,
        files_total,
        files_hashed: 0,
        current_file: None,
    });
    let mut manifest_digest = Sha256::new();
    manifest_digest.update(MANIFEST_DOMAIN);
    let mut files = Vec::with_capacity(initial.len());
    let mut size_bytes = 0_u64;
    for (file_index, (relative_path, absolute_path, expected)) in initial.iter().enumerate() {
        if canceled() {
            return Err(ImportError::Canceled);
        }
        let (size, digest) = hash_stable_file(absolute_path, expected, &mut canceled, |count| {
            bytes_hashed = bytes_hashed.saturating_add(count);
            report(ScanProgress {
                bytes_total,
                bytes_hashed,
                files_total,
                files_hashed: file_index,
                current_file: Some(relative_path.clone()),
            });
        })?;
        report(ScanProgress {
            bytes_total,
            bytes_hashed,
            files_total,
            files_hashed: file_index + 1,
            current_file: Some(relative_path.clone()),
        });
        size_bytes = size_bytes
            .checked_add(size)
            .ok_or_else(|| ImportError::Invalid("model size exceeds supported range".to_owned()))?;
        let path_bytes = relative_path.as_bytes();
        manifest_digest.update(
            u64::try_from(path_bytes.len())
                .map_err(|_| ImportError::Invalid("model path is too long".to_owned()))?
                .to_be_bytes(),
        );
        manifest_digest.update(path_bytes);
        manifest_digest.update(size.to_be_bytes());
        manifest_digest.update(digest);
        files.push(NewModelFile {
            relative_path: relative_path.clone(),
            size_bytes: i64::try_from(size)
                .map_err(|_| ImportError::Invalid(format!("file is too large: {relative_path}")))?,
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(hex(&digest)),
            source_etag: None,
            verified: true,
        });
    }
    let final_files = collect_files(root)?;
    if !same_file_set(&initial, &final_files) {
        return Err(ImportError::Invalid(format!(
            "model directory changed while it was being imported: {}",
            root.display()
        )));
    }
    let content_sha256 = hex(&manifest_digest.finalize().into());
    Ok(ScannedModel {
        revision: content_sha256[..40].to_owned(),
        content_sha256,
        files,
        size_bytes,
    })
}

pub(crate) fn copy_snapshot(
    source: &Path,
    destination: &Path,
    files: &[NewModelFile],
) -> Result<(), ImportError> {
    fs::create_dir_all(destination).map_err(|source_error| ImportError::Io {
        path: destination.to_path_buf(),
        source: source_error,
    })?;
    for file in files {
        let from = source.join(&file.relative_path);
        let to = destination.join(&file.relative_path);
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent).map_err(|source_error| ImportError::Io {
                path: parent.to_path_buf(),
                source: source_error,
            })?;
        }
        fs::copy(&from, &to).map_err(|source_error| ImportError::Io {
            path: from,
            source: source_error,
        })?;
    }
    Ok(())
}

fn require_directory(path: &Path) -> Result<(), ImportError> {
    let metadata = fs::symlink_metadata(path).map_err(|source| ImportError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink() {
        return Err(ImportError::Invalid(format!(
            "symbolic links are not allowed: {}",
            path.display()
        )));
    }
    if !metadata.is_dir() {
        return Err(ImportError::Invalid(format!(
            "model path is not a directory: {}",
            path.display()
        )));
    }
    Ok(())
}

fn child_directories(path: &Path) -> Result<Vec<PathBuf>, ImportError> {
    let mut directories = Vec::new();
    for entry in read_directory(path)? {
        let file_type = entry.file_type().map_err(|source| ImportError::Io {
            path: entry.path(),
            source,
        })?;
        if file_type.is_symlink() {
            return Err(ImportError::Invalid(format!(
                "symbolic links are not allowed during discovery: {}",
                entry.path().display()
            )));
        }
        if file_type.is_dir() && !ignored_discovery_directory(&entry.file_name()) {
            directories.push(entry.path());
        }
    }
    Ok(directories)
}

fn ignored_discovery_directory(name: &std::ffi::OsStr) -> bool {
    matches!(
        name.to_str(),
        Some(".git" | ".cache" | ".modelship-staging" | ".modelship-journal")
    )
}

fn is_model_root(path: &Path) -> Result<bool, ImportError> {
    let mut has_weight = false;
    for entry in read_directory(path)? {
        let file_type = entry.file_type().map_err(|source| ImportError::Io {
            path: entry.path(),
            source,
        })?;
        if !file_type.is_file() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name == ".modelship-model" {
            return Ok(true);
        }
        let lower = name.to_ascii_lowercase();
        let extension = Path::new(&lower)
            .extension()
            .and_then(std::ffi::OsStr::to_str);
        has_weight |= matches!(extension, Some("safetensors" | "gguf" | "onnx"))
            || (extension == Some("bin")
                && (lower.starts_with("pytorch_model") || lower.starts_with("model")));
    }
    Ok(has_weight)
}

fn collect_files(root: &Path) -> Result<Vec<(String, PathBuf, Metadata)>, ImportError> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in read_directory(&directory)? {
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(|source| ImportError::Io {
                path: path.clone(),
                source,
            })?;
            if metadata.file_type().is_symlink() {
                return Err(ImportError::Invalid(format!(
                    "symbolic links are not allowed: {}",
                    path.display()
                )));
            }
            if metadata.is_dir() {
                pending.push(path);
            } else if metadata.is_file() {
                let relative = path.strip_prefix(root).map_err(|_| {
                    ImportError::Invalid(format!("path escaped model root: {}", path.display()))
                })?;
                let relative = relative.to_str().ok_or_else(|| {
                    ImportError::Invalid(format!("non-UTF-8 model path: {}", path.display()))
                })?;
                files.push((relative.to_owned(), path, metadata));
            } else {
                return Err(ImportError::Invalid(format!(
                    "unsupported filesystem entry: {}",
                    path.display()
                )));
            }
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(files)
}

fn read_directory(path: &Path) -> Result<Vec<fs::DirEntry>, ImportError> {
    fs::read_dir(path)
        .map_err(|source| ImportError::Io {
            path: path.to_path_buf(),
            source,
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| ImportError::Io {
            path: path.to_path_buf(),
            source,
        })
}

fn hash_stable_file<C, P>(
    path: &Path,
    expected: &Metadata,
    canceled: &mut C,
    mut report: P,
) -> Result<(u64, [u8; 32]), ImportError>
where
    C: FnMut() -> bool,
    P: FnMut(u64),
{
    let mut file = File::open(path).map_err(|source| ImportError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let before = file.metadata().map_err(|source| ImportError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !same_metadata(expected, &before) {
        return Err(changed_file(path));
    }
    let mut digest = Sha256::new();
    let mut buffer = vec![0_u8; HASH_BUFFER_SIZE];
    loop {
        if canceled() {
            return Err(ImportError::Canceled);
        }
        let count = file.read(&mut buffer).map_err(|source| ImportError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
        report(u64::try_from(count).expect("read buffer length fits in u64"));
    }
    let after = file.metadata().map_err(|source| ImportError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !same_metadata(&before, &after) {
        return Err(changed_file(path));
    }
    Ok((after.len(), digest.finalize().into()))
}

fn same_metadata(left: &Metadata, right: &Metadata) -> bool {
    left.dev() == right.dev()
        && left.ino() == right.ino()
        && left.len() == right.len()
        && left.mtime() == right.mtime()
        && left.mtime_nsec() == right.mtime_nsec()
        && left.ctime() == right.ctime()
        && left.ctime_nsec() == right.ctime_nsec()
}

fn same_file_set(
    left: &[(String, PathBuf, Metadata)],
    right: &[(String, PathBuf, Metadata)],
) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| left.0 == right.0 && same_metadata(&left.2, &right.2))
}

fn changed_file(path: &Path) -> ImportError {
    ImportError::Invalid(format!(
        "file changed while it was being imported: {}",
        path.display()
    ))
}

fn hex(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::fs;

    use tempfile::TempDir;

    use super::{ImportError, discover, scan, scan_with_progress};

    #[test]
    fn content_revision_is_stable_and_changes_with_content() {
        let directory = TempDir::new().unwrap();
        fs::write(directory.path().join("config.json"), b"{}").unwrap();
        fs::write(directory.path().join("model.safetensors"), b"one").unwrap();
        let first = scan(directory.path()).unwrap();
        let second = scan(directory.path()).unwrap();
        assert_eq!(first.revision, second.revision);
        assert_eq!(first.revision.len(), 40);
        assert_eq!(first.content_sha256.len(), 64);
        assert!(first.content_sha256.starts_with(&first.revision));
        fs::write(directory.path().join("model.safetensors"), b"two").unwrap();
        assert_ne!(first.revision, scan(directory.path()).unwrap().revision);
    }

    #[test]
    fn scan_reports_progress_and_honors_cancellation() {
        let directory = TempDir::new().unwrap();
        fs::write(directory.path().join("model.safetensors"), vec![1_u8; 32]).unwrap();
        let cancel = Cell::new(false);
        let result = scan_with_progress(
            directory.path(),
            |progress| {
                assert_eq!(progress.bytes_total, 32);
                cancel.set(true);
            },
            || cancel.get(),
        );
        assert!(matches!(result, Err(ImportError::Canceled)));
    }

    #[test]
    fn recursive_discovery_stops_at_model_roots() {
        let directory = TempDir::new().unwrap();
        let model = directory.path().join("Qwen3.6-27B");
        fs::create_dir_all(model.join("tokenizer")).unwrap();
        fs::write(model.join("config.json"), b"{}").unwrap();
        fs::write(model.join("model.safetensors"), b"weights").unwrap();
        fs::write(model.join("tokenizer/vocab.json"), b"{}").unwrap();
        assert_eq!(discover(directory.path(), true).unwrap(), [model]);
    }
}
