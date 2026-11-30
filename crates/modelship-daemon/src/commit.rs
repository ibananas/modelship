use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};

use md5::Md5;
use modelship_core::domain::{ChecksumKind, ModelId, TaskId};
use modelship_core::registry::NewModelFile;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const JOURNAL_DIRECTORY: &str = ".modelship-journal";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerificationProgress {
    pub bytes_total: u64,
    pub bytes_verified: u64,
    pub files_total: usize,
    pub files_verified: usize,
    pub current_file: Option<String>,
}

#[derive(Debug, Error)]
pub enum CommitError {
    #[error("commit path is outside its storage root: {0}")]
    UnsafePath(PathBuf),
    #[error("download staging contains a symbolic link: {0}")]
    SymbolicLink(PathBuf),
    #[error("downloaded file is missing: {0}")]
    MissingFile(String),
    #[error("downloaded file is not a regular file: {0}")]
    InvalidFileType(String),
    #[error("downloaded file size mismatch: {0}")]
    SizeMismatch(String),
    #[error("downloaded file checksum mismatch: {0}")]
    ChecksumMismatch(String),
    #[error("atomic directory exchange is unsupported: {0}")]
    AtomicExchangeUnsupported(String),
    #[error("invalid commit journal {path}: {message}")]
    InvalidJournal { path: PathBuf, message: String },
    #[error("commit filesystem operation failed for {path}: {source}")]
    Io { path: PathBuf, source: io::Error },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalState {
    Prepared,
    Swapped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitJournal {
    pub version: u32,
    pub task_id: TaskId,
    pub model_id: ModelId,
    pub storage_root: PathBuf,
    pub staging_path: PathBuf,
    pub final_path: PathBuf,
    pub replacement: bool,
    pub state: JournalState,
}

#[derive(Debug)]
pub struct CommitHandle {
    journal: CommitJournal,
    journal_path: PathBuf,
}

impl CommitHandle {
    /// Removes the old snapshot, journal, and empty staging control directories after the
    /// Registry transaction has committed.
    pub fn finish(self) -> Result<(), CommitError> {
        if self.journal.replacement && self.journal.staging_path.exists() {
            remove_snapshot(&self.journal.staging_path)?;
        }
        remove_journal(&self.journal_path)?;
        remove_empty_staging_parents(&self.journal);
        Ok(())
    }
}

/// Verifies a staging snapshot against the immutable task manifest.
pub fn verify_snapshot(
    snapshot: &Path,
    files: &[NewModelFile],
) -> Result<Vec<NewModelFile>, CommitError> {
    verify_snapshot_with_progress(snapshot, files, |_| {})
}

/// Verifies a staging snapshot and reports aggregate checksum progress.
pub(crate) fn verify_snapshot_with_progress<P>(
    snapshot: &Path,
    files: &[NewModelFile],
    mut report: P,
) -> Result<Vec<NewModelFile>, CommitError>
where
    P: FnMut(VerificationProgress),
{
    reject_symlinks(snapshot)?;
    let bytes_total = files.iter().fold(0_u64, |total, file| {
        total.saturating_add(u64::try_from(file.size_bytes).unwrap_or(0))
    });
    let files_total = files.len();
    let mut bytes_verified = 0_u64;
    report(VerificationProgress {
        bytes_total,
        bytes_verified,
        files_total,
        files_verified: 0,
        current_file: None,
    });
    let mut verified = Vec::with_capacity(files.len());
    for (file_index, file) in files.iter().enumerate() {
        let path = snapshot.join(&file.relative_path);
        let metadata = path
            .symlink_metadata()
            .map_err(|source| match source.kind() {
                io::ErrorKind::NotFound => CommitError::MissingFile(file.relative_path.clone()),
                _ => CommitError::Io {
                    path: path.clone(),
                    source,
                },
            })?;
        if !metadata.file_type().is_file() {
            return Err(CommitError::InvalidFileType(file.relative_path.clone()));
        }
        if metadata.len() != u64::try_from(file.size_bytes).unwrap_or(u64::MAX) {
            return Err(CommitError::SizeMismatch(file.relative_path.clone()));
        }
        if let Some(expected) = file.checksum_value.as_deref() {
            let actual = checksum_with_progress(&path, file.checksum_kind, |count| {
                bytes_verified = bytes_verified.saturating_add(count);
                report(VerificationProgress {
                    bytes_total,
                    bytes_verified,
                    files_total,
                    files_verified: file_index,
                    current_file: Some(file.relative_path.clone()),
                });
            })?;
            if !actual.eq_ignore_ascii_case(expected) {
                return Err(CommitError::ChecksumMismatch(file.relative_path.clone()));
            }
        } else {
            bytes_verified = bytes_verified.saturating_add(metadata.len());
        }
        let mut file = file.clone();
        file.verified = true;
        verified.push(file);
        report(VerificationProgress {
            bytes_total,
            bytes_verified,
            files_total,
            files_verified: file_index + 1,
            current_file: Some(files[file_index].relative_path.clone()),
        });
    }
    Ok(verified)
}

/// Writes a durable journal and atomically publishes the verified staging snapshot.
pub fn prepare_and_swap(
    storage_root: &Path,
    task_id: &TaskId,
    model_id: &ModelId,
    staging_path: &Path,
    final_path: &Path,
) -> Result<CommitHandle, CommitError> {
    validate_commit_paths(storage_root, staging_path, final_path)?;
    let replacement = final_path.exists();
    if replacement && !final_path.is_dir() {
        return Err(CommitError::InvalidFileType(
            final_path.display().to_string(),
        ));
    }
    let journal_path = journal_path(storage_root, task_id);
    let mut journal = CommitJournal {
        version: 1,
        task_id: task_id.clone(),
        model_id: model_id.clone(),
        storage_root: storage_root.to_path_buf(),
        staging_path: staging_path.to_path_buf(),
        final_path: final_path.to_path_buf(),
        replacement,
        state: JournalState::Prepared,
    };
    write_journal(&journal_path, &journal)?;
    inject_crash("before_exchange");
    if replacement {
        exchange(staging_path, final_path)?;
    } else {
        let parent = final_path
            .parent()
            .ok_or_else(|| CommitError::UnsafePath(final_path.to_path_buf()))?;
        fs::create_dir_all(parent).map_err(|source| CommitError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
        fs::rename(staging_path, final_path).map_err(|source| CommitError::Io {
            path: final_path.to_path_buf(),
            source,
        })?;
        sync_directory(parent)?;
    }
    inject_crash("after_exchange");
    journal.state = JournalState::Swapped;
    write_journal(&journal_path, &journal)?;
    Ok(CommitHandle {
        journal,
        journal_path,
    })
}

pub fn load_journals(storage_root: &Path) -> Result<Vec<(PathBuf, CommitJournal)>, CommitError> {
    let directory = storage_root.join(JOURNAL_DIRECTORY);
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(CommitError::Io {
                path: directory,
                source,
            });
        }
    };
    let mut journals = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| CommitError::Io {
            path: directory.clone(),
            source,
        })?;
        let path = entry.path();
        if path.extension().and_then(|value| value.to_str()) != Some("json") {
            continue;
        }
        let bytes = fs::read(&path).map_err(|source| CommitError::Io {
            path: path.clone(),
            source,
        })?;
        let journal: CommitJournal =
            serde_json::from_slice(&bytes).map_err(|error| CommitError::InvalidJournal {
                path: path.clone(),
                message: error.to_string(),
            })?;
        if journal.version != 1
            || journal.storage_root != storage_root
            || path != journal_path(storage_root, &journal.task_id)
        {
            return Err(CommitError::InvalidJournal {
                path,
                message: "journal identity or version does not match its location".to_owned(),
            });
        }
        validate_commit_paths(storage_root, &journal.staging_path, &journal.final_path)?;
        journals.push((path, journal));
    }
    journals.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(journals)
}

pub fn mark_swapped(path: &Path, journal: &mut CommitJournal) -> Result<(), CommitError> {
    journal.state = JournalState::Swapped;
    write_journal(path, journal)
}

pub fn resume_swap(journal: &CommitJournal) -> Result<(), CommitError> {
    if journal.replacement {
        exchange(&journal.staging_path, &journal.final_path)
    } else {
        let parent = journal
            .final_path
            .parent()
            .ok_or_else(|| CommitError::UnsafePath(journal.final_path.clone()))?;
        fs::create_dir_all(parent).map_err(|source| CommitError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
        fs::rename(&journal.staging_path, &journal.final_path).map_err(|source| {
            CommitError::Io {
                path: journal.final_path.clone(),
                source,
            }
        })?;
        sync_directory(parent)
    }
}

pub fn finish_recovered(path: &Path, journal: &CommitJournal) -> Result<(), CommitError> {
    if journal.replacement && journal.staging_path.exists() {
        remove_snapshot(&journal.staging_path)?;
    }
    remove_journal(path)?;
    remove_empty_staging_parents(journal);
    Ok(())
}

fn validate_commit_paths(
    storage_root: &Path,
    staging_path: &Path,
    final_path: &Path,
) -> Result<(), CommitError> {
    let expected_staging = storage_root.join(".modelship-staging");
    if !storage_root.is_absolute()
        || !is_strict_descendant(&expected_staging, staging_path)
        || !is_strict_descendant(storage_root, final_path)
        || is_descendant_or_equal(&expected_staging, final_path)
        || is_descendant_or_equal(&storage_root.join(JOURNAL_DIRECTORY), final_path)
        || staging_path == final_path
    {
        return Err(CommitError::UnsafePath(staging_path.to_path_buf()));
    }
    validate_existing_ancestors(storage_root, staging_path)?;
    validate_existing_ancestors(storage_root, final_path)?;
    Ok(())
}

fn is_strict_descendant(root: &Path, path: &Path) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let components = relative.components().collect::<Vec<_>>();
    !components.is_empty()
        && components
            .iter()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
}

fn is_descendant_or_equal(root: &Path, path: &Path) -> bool {
    path == root || is_strict_descendant(root, path)
}

fn validate_existing_ancestors(storage_root: &Path, path: &Path) -> Result<(), CommitError> {
    let canonical_root = storage_root
        .canonicalize()
        .map_err(|source| CommitError::Io {
            path: storage_root.to_path_buf(),
            source,
        })?;

    let relative = path
        .strip_prefix(storage_root)
        .map_err(|_| CommitError::UnsafePath(path.to_path_buf()))?;
    let mut current = storage_root.to_path_buf();
    let mut existing = storage_root.to_path_buf();
    let component_count = relative.components().count();
    for (index, component) in relative.components().enumerate() {
        let std::path::Component::Normal(component) = component else {
            return Err(CommitError::UnsafePath(path.to_path_buf()));
        };
        current.push(component);
        match current.symlink_metadata() {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(CommitError::SymbolicLink(current));
                }
                if index + 1 < component_count && !metadata.is_dir() {
                    return Err(CommitError::InvalidFileType(current.display().to_string()));
                }
                existing.clone_from(&current);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(source) => {
                return Err(CommitError::Io {
                    path: current,
                    source,
                });
            }
        }
    }
    let canonical_existing = existing.canonicalize().map_err(|source| CommitError::Io {
        path: existing.clone(),
        source,
    })?;
    if canonical_existing != canonical_root
        && !is_strict_descendant(&canonical_root, &canonical_existing)
    {
        return Err(CommitError::UnsafePath(path.to_path_buf()));
    }
    Ok(())
}

fn checksum_with_progress<P>(
    path: &Path,
    kind: ChecksumKind,
    mut report: P,
) -> Result<String, CommitError>
where
    P: FnMut(u64),
{
    let file = File::open(path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let mut reader = BufReader::new(file);
    let mut buffer = vec![0_u8; 1024 * 1024].into_boxed_slice();
    match kind {
        ChecksumKind::Sha256 => {
            let mut digest = Sha256::new();
            loop {
                let read = reader.read(&mut buffer).map_err(|source| CommitError::Io {
                    path: path.to_path_buf(),
                    source,
                })?;
                if read == 0 {
                    break;
                }
                digest.update(&buffer[..read]);
                report(u64::try_from(read).expect("read buffer length fits in u64"));
            }
            Ok(format!("{:x}", digest.finalize()))
        }
        ChecksumKind::Md5 => {
            let mut digest = Md5::new();
            loop {
                let read = reader.read(&mut buffer).map_err(|source| CommitError::Io {
                    path: path.to_path_buf(),
                    source,
                })?;
                if read == 0 {
                    break;
                }
                digest.update(&buffer[..read]);
                report(u64::try_from(read).expect("read buffer length fits in u64"));
            }
            Ok(format!("{:x}", digest.finalize()))
        }
        ChecksumKind::None => Ok(String::new()),
    }
}

fn reject_symlinks(path: &Path) -> Result<(), CommitError> {
    let entries = fs::read_dir(path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| CommitError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let entry_path = entry.path();
        let metadata = entry_path
            .symlink_metadata()
            .map_err(|source| CommitError::Io {
                path: entry_path.clone(),
                source,
            })?;
        if metadata.file_type().is_symlink() {
            return Err(CommitError::SymbolicLink(entry_path));
        }
        if metadata.is_dir() {
            reject_symlinks(&entry_path)?;
        }
    }
    Ok(())
}

fn write_journal(path: &Path, journal: &CommitJournal) -> Result<(), CommitError> {
    let directory = path
        .parent()
        .ok_or_else(|| CommitError::UnsafePath(path.to_path_buf()))?;
    fs::create_dir_all(directory).map_err(|source| CommitError::Io {
        path: directory.to_path_buf(),
        source,
    })?;
    let temporary = path.with_extension("json.tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|source| CommitError::Io {
            path: temporary.clone(),
            source,
        })?;
    serde_json::to_writer(&mut file, journal).map_err(|error| CommitError::InvalidJournal {
        path: temporary.clone(),
        message: error.to_string(),
    })?;
    file.write_all(b"\n").map_err(|source| CommitError::Io {
        path: temporary.clone(),
        source,
    })?;
    file.sync_all().map_err(|source| CommitError::Io {
        path: temporary.clone(),
        source,
    })?;
    fs::rename(&temporary, path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    sync_directory(directory)
}

fn journal_path(storage_root: &Path, task_id: &TaskId) -> PathBuf {
    storage_root
        .join(JOURNAL_DIRECTORY)
        .join(format!("{}.json", task_id.as_str()))
}

fn remove_snapshot(path: &Path) -> Result<(), CommitError> {
    let metadata = path.symlink_metadata().map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(CommitError::UnsafePath(path.to_path_buf()));
    }
    fs::remove_dir_all(path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn remove_journal(path: &Path) -> Result<(), CommitError> {
    fs::remove_file(path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if let Some(parent) = path.parent() {
        sync_directory(parent)?;
    }
    Ok(())
}

fn remove_empty_staging_parents(journal: &CommitJournal) {
    let staging_root = journal.storage_root.join(".modelship-staging");
    let mut current = journal.staging_path.parent();
    while let Some(path) = current {
        if path == staging_root {
            break;
        }
        if fs::remove_dir(path).is_err() {
            break;
        }
        current = path.parent();
    }
}

fn sync_directory(path: &Path) -> Result<(), CommitError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| CommitError::Io {
            path: path.to_path_buf(),
            source,
        })
}

fn inject_crash(point: &str) {
    if std::env::var("MODELSHIP_COMMIT_CRASH_POINT").as_deref() == Ok(point) {
        std::process::exit(86);
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn exchange(left: &Path, right: &Path) -> Result<(), CommitError> {
    use nix::fcntl::{AT_FDCWD, RenameFlags, renameat2};

    renameat2(
        AT_FDCWD,
        left,
        AT_FDCWD,
        right,
        RenameFlags::RENAME_EXCHANGE,
    )
    .map_err(|error| CommitError::AtomicExchangeUnsupported(error.to_string()))?;
    if let Some(parent) = right.parent() {
        sync_directory(parent)?;
    }
    if left.parent() != right.parent()
        && let Some(parent) = left.parent()
    {
        sync_directory(parent)?;
    }
    Ok(())
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn exchange(_left: &Path, _right: &Path) -> Result<(), CommitError> {
    Err(CommitError::AtomicExchangeUnsupported(
        "renameat2(RENAME_EXCHANGE) requires Linux".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::symlink;

    use tempfile::TempDir;

    use super::*;

    fn file(relative_path: &str, content: &[u8]) -> NewModelFile {
        let mut digest = Sha256::new();
        digest.update(content);
        NewModelFile {
            relative_path: relative_path.to_owned(),
            size_bytes: i64::try_from(content.len()).unwrap(),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(format!("{:x}", digest.finalize())),
            source_etag: Some("fixture-etag".to_owned()),
            verified: false,
        }
    }

    #[test]
    fn verifies_size_checksum_and_preserves_etag() {
        let directory = TempDir::new().unwrap();
        fs::write(directory.path().join("weights.bin"), b"payload").unwrap();
        let verified =
            verify_snapshot(directory.path(), &[file("weights.bin", b"payload")]).unwrap();
        assert!(verified[0].verified);
        assert_eq!(verified[0].source_etag.as_deref(), Some("fixture-etag"));

        fs::write(directory.path().join("weights.bin"), b"damaged").unwrap();
        assert!(matches!(
            verify_snapshot(directory.path(), &[file("weights.bin", b"payload")]),
            Err(CommitError::ChecksumMismatch(_))
        ));
    }

    #[test]
    fn reports_aggregate_verification_progress() {
        let directory = TempDir::new().unwrap();
        fs::write(directory.path().join("weights.bin"), b"payload").unwrap();
        let mut progress = Vec::new();

        let verified = verify_snapshot_with_progress(
            directory.path(),
            &[file("weights.bin", b"payload")],
            |snapshot| progress.push(snapshot),
        )
        .unwrap();

        assert!(verified[0].verified);
        assert_eq!(
            progress.first(),
            Some(&VerificationProgress {
                bytes_total: 7,
                bytes_verified: 0,
                files_total: 1,
                files_verified: 0,
                current_file: None,
            })
        );
        assert_eq!(
            progress.last(),
            Some(&VerificationProgress {
                bytes_total: 7,
                bytes_verified: 7,
                files_total: 1,
                files_verified: 1,
                current_file: Some("weights.bin".to_owned()),
            })
        );
    }

    #[test]
    fn first_commit_writes_swapped_journal_and_publishes_snapshot() {
        let directory = TempDir::new().unwrap();
        let storage = directory.path();
        let staging = storage.join(".modelship-staging/stg/source/snapshot");
        let final_path = storage.join("huggingface/owner/repo/revision");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("weights.bin"), b"new").unwrap();
        let task_id: TaskId = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        let model_id: ModelId = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();

        let handle = prepare_and_swap(storage, &task_id, &model_id, &staging, &final_path).unwrap();
        assert_eq!(handle.journal.state, JournalState::Swapped);
        assert_eq!(fs::read(final_path.join("weights.bin")).unwrap(), b"new");
        assert_eq!(load_journals(storage).unwrap().len(), 1);
        handle.finish().unwrap();
        assert!(load_journals(storage).unwrap().is_empty());
    }

    #[test]
    fn commit_rejects_lexical_path_escape() {
        let directory = TempDir::new().unwrap();
        let storage = directory.path();
        let staging = storage.join(".modelship-staging/stg/source/snapshot");
        fs::create_dir_all(&staging).unwrap();

        assert!(matches!(
            validate_commit_paths(
                storage,
                &staging,
                &storage.join("huggingface/owner/../../../../outside")
            ),
            Err(CommitError::UnsafePath(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn commit_rejects_symlinked_final_path_ancestor() {
        let directory = TempDir::new().unwrap();
        let storage = directory.path().join("storage");
        let outside = directory.path().join("outside");
        let staging = storage.join(".modelship-staging/stg/source/snapshot");
        fs::create_dir_all(&staging).unwrap();
        fs::create_dir_all(&outside).unwrap();
        symlink(&outside, storage.join("huggingface")).unwrap();

        assert!(matches!(
            validate_commit_paths(
                &storage,
                &staging,
                &storage.join("huggingface/owner/repo/revision")
            ),
            Err(CommitError::SymbolicLink(_))
        ));
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn replacement_exchange_keeps_old_snapshot_until_db_commit() {
        let directory = TempDir::new().unwrap();
        let storage = directory.path();
        let staging = storage.join(".modelship-staging/stg/source/snapshot");
        let final_path = storage.join("huggingface/owner/repo/revision");
        fs::create_dir_all(&staging).unwrap();
        fs::create_dir_all(&final_path).unwrap();
        fs::write(staging.join("weights.bin"), b"new").unwrap();
        fs::write(final_path.join("weights.bin"), b"old").unwrap();
        let task_id: TaskId = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        let model_id: ModelId = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();

        let handle = prepare_and_swap(storage, &task_id, &model_id, &staging, &final_path).unwrap();
        assert_eq!(fs::read(final_path.join("weights.bin")).unwrap(), b"new");
        assert_eq!(fs::read(staging.join("weights.bin")).unwrap(), b"old");
        handle.finish().unwrap();
        assert!(!staging.exists());
        assert_eq!(fs::read(final_path.join("weights.bin")).unwrap(), b"new");
    }
}
