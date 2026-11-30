use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, BufReader, Read, Write};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

use md5::Md5;
use modelship_core::v1::domain::{ModelId, TaskId};
use modelship_core::v1::pull::{ChecksumKind, ManifestFile};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const JOURNAL_DIRECTORY: &str = ".modelship-journal-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileStamp {
    device: u64,
    inode: u64,
    size: u64,
    modified_seconds: i64,
    modified_nanoseconds: i64,
    changed_seconds: i64,
    changed_nanoseconds: i64,
}

impl FileStamp {
    pub(crate) fn from_metadata(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerificationProgress {
    pub bytes_total: u64,
    pub bytes_verified: u64,
    pub files_total: usize,
    pub files_verified: usize,
    pub current_file: Option<String>,
}

#[derive(Debug, Error)]
pub(crate) enum CommitError {
    #[error("unsafe snapshot path: {0}")]
    UnsafePath(PathBuf),
    #[error("snapshot contains a symbolic link: {0}")]
    SymbolicLink(PathBuf),
    #[error("snapshot file is missing: {0}")]
    MissingFile(String),
    #[error("snapshot contains a file outside its manifest: {0}")]
    UnexpectedFile(String),
    #[error("snapshot file is not regular: {0}")]
    InvalidFileType(String),
    #[error("snapshot file size mismatch: {0}")]
    SizeMismatch(String),
    #[error("snapshot file checksum mismatch: {0}")]
    ChecksumMismatch(String),
    #[error("snapshot verification was canceled")]
    Canceled,
    #[error("atomic directory exchange is unsupported: {0}")]
    AtomicExchangeUnsupported(String),
    #[error("invalid commit journal {path}: {message}")]
    InvalidJournal { path: PathBuf, message: String },
    #[error("commit filesystem operation failed for {path}: {source}")]
    Io { path: PathBuf, source: io::Error },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JournalState {
    Prepared,
    Swapped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CommitJournal {
    pub version: u32,
    pub task_id: TaskId,
    pub model_id: ModelId,
    pub storage_root: PathBuf,
    pub staging_path: PathBuf,
    pub final_path: PathBuf,
    pub replacement: bool,
    pub state: JournalState,
}

pub(crate) struct CommitHandle {
    journal: CommitJournal,
    journal_path: PathBuf,
}

impl CommitHandle {
    pub(crate) fn finish(self) -> Result<(), CommitError> {
        if self.journal.replacement && self.journal.staging_path.exists() {
            remove_snapshot(&self.journal.staging_path)?;
        }
        remove_journal(&self.journal_path)?;
        Ok(())
    }

    pub(crate) fn rollback(self) -> Result<(), CommitError> {
        if self.journal.replacement {
            exchange(&self.journal.staging_path, &self.journal.final_path)?;
            if self.journal.staging_path.exists() {
                remove_snapshot(&self.journal.staging_path)?;
            }
        } else if self.journal.final_path.exists() {
            remove_snapshot(&self.journal.final_path)?;
        }
        remove_journal(&self.journal_path)
    }
}

pub(crate) fn verify_snapshot<P>(
    snapshot: &Path,
    files: &[ManifestFile],
    report: P,
) -> Result<(), CommitError>
where
    P: FnMut(VerificationProgress),
{
    verify_snapshot_cancellable(snapshot, files, report, || false)
}

pub(crate) fn verify_snapshot_cancellable<P, C>(
    snapshot: &Path,
    files: &[ManifestFile],
    mut report: P,
    mut canceled: C,
) -> Result<(), CommitError>
where
    P: FnMut(VerificationProgress),
    C: FnMut() -> bool,
{
    if canceled() {
        return Err(CommitError::Canceled);
    }
    let actual_files = snapshot_files(snapshot)?;
    let canonical_snapshot = fs::canonicalize(snapshot).map_err(|source| CommitError::Io {
        path: snapshot.to_path_buf(),
        source,
    })?;
    let expected_files = files
        .iter()
        .map(|file| file.relative_path.clone())
        .collect::<Vec<_>>();
    if let Some(path) = actual_files
        .iter()
        .find(|path| expected_files.binary_search(path).is_err())
    {
        return Err(CommitError::UnexpectedFile(path.clone()));
    }
    if let Some(path) = expected_files
        .iter()
        .find(|path| actual_files.binary_search(path).is_err())
    {
        return Err(CommitError::MissingFile(path.clone()));
    }
    let bytes_total = files.iter().filter_map(|file| file.size_bytes).sum::<u64>();
    let mut bytes_verified = 0_u64;
    report(VerificationProgress {
        bytes_total,
        bytes_verified,
        files_total: files.len(),
        files_verified: 0,
        current_file: None,
    });
    for (index, file) in files.iter().enumerate() {
        if canceled() {
            return Err(CommitError::Canceled);
        }
        let path = snapshot.join(&file.relative_path);
        let (mut opened, stamp) =
            open_snapshot_file(&canonical_snapshot, &path, &file.relative_path)?;
        let metadata = opened.metadata().map_err(|source| CommitError::Io {
            path: path.clone(),
            source,
        })?;
        if file.size_bytes != Some(metadata.len()) {
            return Err(CommitError::SizeMismatch(file.relative_path.clone()));
        }
        if let Some(expected) = file.checksum_value.as_deref() {
            let actual = checksum(
                &mut opened,
                &path,
                file.checksum_kind,
                |count| {
                    bytes_verified = bytes_verified.saturating_add(count);
                    report(VerificationProgress {
                        bytes_total,
                        bytes_verified,
                        files_total: files.len(),
                        files_verified: index,
                        current_file: Some(file.relative_path.clone()),
                    });
                },
                &mut canceled,
            )?;
            if !actual.eq_ignore_ascii_case(expected) {
                return Err(CommitError::ChecksumMismatch(file.relative_path.clone()));
            }
        } else {
            bytes_verified = bytes_verified.saturating_add(metadata.len());
        }
        validate_open_snapshot_file(
            &opened,
            &canonical_snapshot,
            &path,
            &file.relative_path,
            stamp,
        )?;
        report(VerificationProgress {
            bytes_total,
            bytes_verified,
            files_total: files.len(),
            files_verified: index + 1,
            current_file: Some(file.relative_path.clone()),
        });
    }
    Ok(())
}

/// Verifies one bounded page of an already enumerated manifest without
/// materializing or rescanning the complete snapshot.
pub(crate) fn verify_snapshot_page<C>(
    snapshot: &Path,
    files: &[ManifestFile],
    mut canceled: C,
) -> Result<u64, CommitError>
where
    C: FnMut() -> bool,
{
    if canceled() {
        return Err(CommitError::Canceled);
    }
    let metadata = snapshot
        .symlink_metadata()
        .map_err(|source| CommitError::Io {
            path: snapshot.to_path_buf(),
            source,
        })?;
    if metadata.file_type().is_symlink() {
        return Err(CommitError::SymbolicLink(snapshot.to_path_buf()));
    }
    if !metadata.is_dir() {
        return Err(CommitError::InvalidFileType(snapshot.display().to_string()));
    }
    let canonical_snapshot = fs::canonicalize(snapshot).map_err(|source| CommitError::Io {
        path: snapshot.to_path_buf(),
        source,
    })?;
    let mut verified = 0_u64;
    for file in files {
        if canceled() {
            return Err(CommitError::Canceled);
        }
        let path = snapshot.join(&file.relative_path);
        let (mut opened, stamp) =
            open_snapshot_file(&canonical_snapshot, &path, &file.relative_path)?;
        let metadata = opened.metadata().map_err(|source| CommitError::Io {
            path: path.clone(),
            source,
        })?;
        if file.size_bytes != Some(metadata.len()) {
            return Err(CommitError::SizeMismatch(file.relative_path.clone()));
        }
        if let Some(expected) = file.checksum_value.as_deref() {
            let actual = checksum(
                &mut opened,
                &path,
                file.checksum_kind,
                |_| {},
                &mut canceled,
            )?;
            if !actual.eq_ignore_ascii_case(expected) {
                return Err(CommitError::ChecksumMismatch(file.relative_path.clone()));
            }
        }
        validate_open_snapshot_file(
            &opened,
            &canonical_snapshot,
            &path,
            &file.relative_path,
            stamp,
        )?;
        verified = verified
            .checked_add(metadata.len())
            .ok_or_else(|| CommitError::SizeMismatch(file.relative_path.clone()))?;
    }
    Ok(verified)
}

/// Counts regular snapshot files with memory bounded by directory depth.
pub(crate) fn snapshot_file_count<C>(snapshot: &Path, mut canceled: C) -> Result<u64, CommitError>
where
    C: FnMut() -> bool,
{
    let metadata = snapshot
        .symlink_metadata()
        .map_err(|source| CommitError::Io {
            path: snapshot.to_path_buf(),
            source,
        })?;
    if metadata.file_type().is_symlink() {
        return Err(CommitError::SymbolicLink(snapshot.to_path_buf()));
    }
    if !metadata.is_dir() {
        return Err(CommitError::InvalidFileType(snapshot.display().to_string()));
    }
    count_snapshot_files(snapshot, &mut canceled)
}

pub(crate) fn prepare_and_swap(
    storage_root: &Path,
    task_id: &TaskId,
    model_id: &ModelId,
    staging_path: &Path,
    final_path: &Path,
) -> Result<CommitHandle, CommitError> {
    validate_paths(storage_root, staging_path, final_path)?;
    sync_snapshot(staging_path)?;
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
    publish(&journal)?;
    inject_crash("after_exchange");
    journal.state = JournalState::Swapped;
    write_journal(&journal_path, &journal)?;
    Ok(CommitHandle {
        journal,
        journal_path,
    })
}

pub(crate) fn load_journals(
    storage_root: &Path,
) -> Result<Vec<(PathBuf, CommitJournal)>, CommitError> {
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
                message: "journal identity or location mismatch".to_owned(),
            });
        }
        validate_paths(storage_root, &journal.staging_path, &journal.final_path)?;
        journals.push((path, journal));
    }
    journals.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(journals)
}

pub(crate) fn resume_prepared(journal: &CommitJournal) -> Result<(), CommitError> {
    publish(journal)
}

pub(crate) fn mark_swapped(path: &Path, journal: &mut CommitJournal) -> Result<(), CommitError> {
    journal.state = JournalState::Swapped;
    write_journal(path, journal)
}

pub(crate) fn finish_recovered(path: &Path, journal: &CommitJournal) -> Result<(), CommitError> {
    if journal.replacement && journal.staging_path.exists() {
        remove_snapshot(&journal.staging_path)?;
    }
    remove_journal(path)
}

pub(crate) fn rollback_recovered(path: &Path, journal: &CommitJournal) -> Result<(), CommitError> {
    if journal.replacement {
        exchange(&journal.staging_path, &journal.final_path)?;
        if journal.staging_path.exists() {
            remove_snapshot(&journal.staging_path)?;
        }
    } else if journal.final_path.exists() {
        remove_snapshot(&journal.final_path)?;
    }
    remove_journal(path)
}

fn publish(journal: &CommitJournal) -> Result<(), CommitError> {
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

fn checksum<P, C>(
    file: &mut File,
    path: &Path,
    kind: ChecksumKind,
    mut progress: P,
    canceled: &mut C,
) -> Result<String, CommitError>
where
    P: FnMut(u64),
    C: FnMut() -> bool,
{
    let mut reader = BufReader::new(file);
    let mut buffer = vec![0_u8; 1024 * 1024];
    match kind {
        ChecksumKind::Sha256 => {
            let mut digest = Sha256::new();
            read_digest(
                &mut reader,
                &mut buffer,
                &mut digest,
                &mut progress,
                canceled,
                path,
            )?;
            Ok(format!("{:x}", digest.finalize()))
        }
        ChecksumKind::Md5 => {
            let mut digest = Md5::new();
            read_digest(
                &mut reader,
                &mut buffer,
                &mut digest,
                &mut progress,
                canceled,
                path,
            )?;
            Ok(format!("{:x}", digest.finalize()))
        }
        ChecksumKind::None => Ok(String::new()),
    }
}

fn open_snapshot_file(
    canonical_snapshot: &Path,
    path: &Path,
    relative_path: &str,
) -> Result<(File, FileStamp), CommitError> {
    let path_metadata = path.symlink_metadata().map_err(|source| {
        if source.kind() == io::ErrorKind::NotFound {
            CommitError::MissingFile(relative_path.to_owned())
        } else {
            CommitError::Io {
                path: path.to_path_buf(),
                source,
            }
        }
    })?;
    if path_metadata.file_type().is_symlink() {
        return Err(CommitError::SymbolicLink(path.to_path_buf()));
    }
    if !path_metadata.is_file() {
        return Err(CommitError::InvalidFileType(relative_path.to_owned()));
    }
    let canonical_path = fs::canonicalize(path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let expected_path = canonical_snapshot.join(relative_path);
    if canonical_path != expected_path || !strict_descendant(canonical_snapshot, &canonical_path) {
        return Err(CommitError::UnsafePath(path.to_path_buf()));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)
        .map_err(|source| CommitError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    let stamp = FileStamp::from_metadata(&path_metadata);
    validate_open_snapshot_file(&file, canonical_snapshot, path, relative_path, stamp)?;
    Ok((file, stamp))
}

fn validate_open_snapshot_file(
    file: &File,
    #[cfg_attr(not(target_os = "linux"), allow(unused_variables))] canonical_snapshot: &Path,
    path: &Path,
    relative_path: &str,
    expected_stamp: FileStamp,
) -> Result<(), CommitError> {
    match path.symlink_metadata() {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(CommitError::SymbolicLink(path.to_path_buf()));
        }
        Ok(metadata) if FileStamp::from_metadata(&metadata) != expected_stamp => {
            return Err(CommitError::ChecksumMismatch(relative_path.to_owned()));
        }
        Ok(_) => {}
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            return Err(CommitError::MissingFile(relative_path.to_owned()));
        }
        Err(source) => {
            return Err(CommitError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    }
    let metadata = file.metadata().map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !metadata.is_file() || FileStamp::from_metadata(&metadata) != expected_stamp {
        return Err(CommitError::ChecksumMismatch(relative_path.to_owned()));
    }
    #[cfg(target_os = "linux")]
    {
        let descriptor = PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()));
        let target = fs::read_link(&descriptor).map_err(|source| CommitError::Io {
            path: descriptor,
            source,
        })?;
        let expected_path = canonical_snapshot.join(relative_path);
        if target != expected_path || !strict_descendant(canonical_snapshot, &target) {
            return Err(CommitError::UnsafePath(path.to_path_buf()));
        }
    }
    Ok(())
}

fn read_digest<R, D, P, C>(
    reader: &mut R,
    buffer: &mut [u8],
    digest: &mut D,
    progress: &mut P,
    canceled: &mut C,
    path: &Path,
) -> Result<(), CommitError>
where
    R: Read,
    D: Digest,
    P: FnMut(u64),
    C: FnMut() -> bool,
{
    loop {
        if canceled() {
            return Err(CommitError::Canceled);
        }
        let count = reader.read(buffer).map_err(|source| CommitError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        if count == 0 {
            return Ok(());
        }
        digest.update(&buffer[..count]);
        progress(u64::try_from(count).expect("read length fits u64"));
        import_test_delay();
    }
}

fn import_test_delay() {
    let Ok(value) = std::env::var("MODELSHIP_V1_IMPORT_CHUNK_DELAY_MS") else {
        return;
    };
    let Ok(milliseconds) = value.parse::<u64>() else {
        return;
    };
    if milliseconds > 0 {
        std::thread::sleep(std::time::Duration::from_millis(milliseconds));
    }
}

fn validate_paths(root: &Path, staging: &Path, final_path: &Path) -> Result<(), CommitError> {
    let staging_root = root.join(".modelship-staging-v1");
    if !root.is_absolute()
        || !strict_descendant(&staging_root, staging)
        || !strict_descendant(root, final_path)
        || final_path.starts_with(&staging_root)
        || final_path.starts_with(root.join(JOURNAL_DIRECTORY))
        || staging == final_path
    {
        return Err(CommitError::UnsafePath(staging.to_path_buf()));
    }
    reject_symlink_ancestors(root, staging)?;
    reject_symlink_ancestors(root, final_path)
}

fn strict_descendant(root: &Path, path: &Path) -> bool {
    path.strip_prefix(root).is_ok_and(|relative| {
        let parts = relative.components().collect::<Vec<_>>();
        !parts.is_empty()
            && parts
                .iter()
                .all(|part| matches!(part, Component::Normal(_)))
    })
}

fn reject_symlink_ancestors(root: &Path, path: &Path) -> Result<(), CommitError> {
    let mut current = root.to_path_buf();
    for component in path
        .strip_prefix(root)
        .map_err(|_| CommitError::UnsafePath(path.to_path_buf()))?
        .components()
    {
        let Component::Normal(component) = component else {
            return Err(CommitError::UnsafePath(path.to_path_buf()));
        };
        current.push(component);
        match current.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(CommitError::SymbolicLink(current));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(source) => {
                return Err(CommitError::Io {
                    path: current,
                    source,
                });
            }
        }
    }
    Ok(())
}

fn snapshot_files(root: &Path) -> Result<Vec<String>, CommitError> {
    let metadata = root.symlink_metadata().map_err(|source| CommitError::Io {
        path: root.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink() {
        return Err(CommitError::SymbolicLink(root.to_path_buf()));
    }
    if !metadata.is_dir() {
        return Err(CommitError::InvalidFileType(root.display().to_string()));
    }
    let mut files = Vec::new();
    collect_snapshot_files(root, root, &mut files)?;
    files.sort();
    Ok(files)
}

fn count_snapshot_files<C>(directory: &Path, canceled: &mut C) -> Result<u64, CommitError>
where
    C: FnMut() -> bool,
{
    let mut count = 0_u64;
    for entry in fs::read_dir(directory).map_err(|source| CommitError::Io {
        path: directory.to_path_buf(),
        source,
    })? {
        if canceled() {
            return Err(CommitError::Canceled);
        }
        let entry = entry.map_err(|source| CommitError::Io {
            path: directory.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let metadata = path.symlink_metadata().map_err(|source| CommitError::Io {
            path: path.clone(),
            source,
        })?;
        if metadata.file_type().is_symlink() {
            return Err(CommitError::SymbolicLink(path));
        }
        if metadata.is_dir() {
            count = count
                .checked_add(count_snapshot_files(&path, canceled)?)
                .ok_or_else(|| CommitError::InvalidFileType(directory.display().to_string()))?;
        } else if metadata.is_file() {
            count = count
                .checked_add(1)
                .ok_or_else(|| CommitError::InvalidFileType(directory.display().to_string()))?;
        } else {
            return Err(CommitError::InvalidFileType(path.display().to_string()));
        }
    }
    Ok(count)
}

fn collect_snapshot_files(
    root: &Path,
    directory: &Path,
    files: &mut Vec<String>,
) -> Result<(), CommitError> {
    for entry in fs::read_dir(directory).map_err(|source| CommitError::Io {
        path: directory.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| CommitError::Io {
            path: directory.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let metadata = path.symlink_metadata().map_err(|source| CommitError::Io {
            path: path.clone(),
            source,
        })?;
        if metadata.file_type().is_symlink() {
            return Err(CommitError::SymbolicLink(path));
        }
        if metadata.is_dir() {
            collect_snapshot_files(root, &path, files)?;
        } else if metadata.is_file() {
            let relative = path
                .strip_prefix(root)
                .map_err(|_| CommitError::UnsafePath(path.clone()))?;
            let value = relative
                .to_str()
                .ok_or_else(|| CommitError::UnsafePath(path.clone()))?;
            if value.is_empty() || value.contains('\\') {
                return Err(CommitError::UnsafePath(path));
            }
            files.push(value.to_owned());
        } else {
            return Err(CommitError::InvalidFileType(path.display().to_string()));
        }
    }
    Ok(())
}

fn sync_snapshot(path: &Path) -> Result<(), CommitError> {
    let metadata = path.symlink_metadata().map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink() {
        return Err(CommitError::SymbolicLink(path.to_path_buf()));
    }
    if metadata.is_file() {
        return File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|source| CommitError::Io {
                path: path.to_path_buf(),
                source,
            });
    }
    if !metadata.is_dir() {
        return Err(CommitError::InvalidFileType(path.display().to_string()));
    }
    for entry in fs::read_dir(path).map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| CommitError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        sync_snapshot(&entry.path())?;
    }
    sync_directory(path)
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

fn journal_path(root: &Path, task_id: &TaskId) -> PathBuf {
    root.join(JOURNAL_DIRECTORY)
        .join(format!("{}.json", task_id.as_str()))
}

fn remove_snapshot(path: &Path) -> Result<(), CommitError> {
    let metadata = path.symlink_metadata().map_err(|source| CommitError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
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

fn sync_directory(path: &Path) -> Result<(), CommitError> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|source| CommitError::Io {
            path: path.to_path_buf(),
            source,
        })
}

pub(crate) fn inject_crash(point: &str) {
    if std::env::var("MODELSHIP_V1_COMMIT_CRASH_POINT").as_deref() == Ok(point) {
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
    #[cfg(target_os = "linux")]
    use std::cell::Cell;
    #[cfg(unix)]
    use std::os::unix::{fs::symlink, net::UnixListener};

    use tempfile::TempDir;

    use super::*;

    fn manifest(content: &[u8]) -> ManifestFile {
        ManifestFile {
            relative_path: "weights.bin".to_owned(),
            size_bytes: Some(content.len() as u64),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(format!("{:x}", Sha256::digest(content))),
            source_etag: None,
        }
    }

    #[test]
    fn verifies_manifest_content() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("weights.bin"), b"payload").unwrap();
        verify_snapshot(root.path(), &[manifest(b"payload")], |_| {}).unwrap();
        assert!(matches!(
            verify_snapshot(root.path(), &[manifest(b"other")], |_| {}),
            Err(CommitError::SizeMismatch(_) | CommitError::ChecksumMismatch(_))
        ));
    }

    #[test]
    fn rejects_file_outside_manifest() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("weights.bin"), b"payload").unwrap();
        fs::write(root.path().join("unexpected.bin"), b"extra").unwrap();

        assert!(matches!(
            verify_snapshot(root.path(), &[manifest(b"payload")], |_| {}),
            Err(CommitError::UnexpectedFile(path)) if path == "unexpected.bin"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symbolic_link_snapshot_root() {
        let root = TempDir::new().unwrap();
        let snapshot = root.path().join("snapshot");
        let link = root.path().join("snapshot-link");
        fs::create_dir(&snapshot).unwrap();
        fs::write(snapshot.join("weights.bin"), b"payload").unwrap();
        symlink(&snapshot, &link).unwrap();

        assert!(matches!(
            verify_snapshot(&link, &[manifest(b"payload")], |_| {}),
            Err(CommitError::SymbolicLink(path)) if path == link
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rejects_file_replaced_by_symlink_after_open() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let path = root.path().join("weights.bin");
        let outside_path = outside.path().join("weights.bin");
        fs::write(&path, b"payload").unwrap();
        fs::write(&outside_path, b"payload").unwrap();
        let replaced = Cell::new(false);

        let error = verify_snapshot(root.path(), &[manifest(b"payload")], |progress| {
            if progress.current_file.is_some() && !replaced.replace(true) {
                fs::remove_file(&path).unwrap();
                symlink(&outside_path, &path).unwrap();
            }
        })
        .unwrap_err();

        assert!(
            matches!(error, CommitError::SymbolicLink(ref found) if found == &path),
            "unexpected replacement error: {error:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejects_special_file_in_snapshot() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("weights.bin"), b"payload").unwrap();
        let socket = root.path().join("worker.sock");
        let _listener = UnixListener::bind(&socket).unwrap();

        assert!(matches!(
            verify_snapshot(root.path(), &[manifest(b"payload")], |_| {}),
            Err(CommitError::InvalidFileType(path)) if path == socket.display().to_string()
        ));
    }
}
