use std::ffi::OsStr;
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

use modelship_core::v1::domain::{ContentDigest, ErrorCode};
use modelship_core::v1::local::content_digest;
use modelship_core::v1::pull::{ChecksumKind, ManifestFile};
use sha2::{Digest, Sha256};
use thiserror::Error;

const HASH_BUFFER_SIZE: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub(crate) enum ImportError {
    #[error("import path does not exist: {0}")]
    PathNotFound(PathBuf),
    #[error("import path is not a directory: {0}")]
    PathNotDirectory(PathBuf),
    #[error("import path is not UTF-8: {0}")]
    NonUtf8Path(PathBuf),
    #[error("symbolic links are not allowed in an import: {0}")]
    SymbolicLink(PathBuf),
    #[error("unsupported filesystem entry in an import: {0}")]
    UnsupportedFileType(PathBuf),
    #[error("unsafe path escaped the import root: {0}")]
    UnsafePath(PathBuf),
    #[error("model directory is empty: {0}")]
    EmptyModel(PathBuf),
    #[error("no model directories were found below: {0}")]
    NoModels(PathBuf),
    #[error("import source changed while it was being read: {0}")]
    SourceChanged(PathBuf),
    #[error("local import was canceled")]
    Canceled,
    #[error("filesystem operation failed for {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

impl ImportError {
    pub(crate) fn code(&self) -> ErrorCode {
        match self {
            Self::PathNotFound(_) => ErrorCode::PathNotFound,
            Self::PathNotDirectory(_) => ErrorCode::PathNotDirectory,
            Self::NonUtf8Path(_) => ErrorCode::NonUtf8Path,
            Self::SymbolicLink(_) => ErrorCode::SymlinkNotAllowed,
            Self::UnsupportedFileType(_) => ErrorCode::UnsupportedFileType,
            Self::UnsafePath(_) => ErrorCode::PathOutsideRoot,
            Self::SourceChanged(_) => ErrorCode::SourceChanged,
            Self::Canceled => ErrorCode::StateConflict,
            Self::EmptyModel(_) | Self::NoModels(_) => ErrorCode::InvalidArgument,
            Self::Io { source, .. } if source.raw_os_error() == Some(nix::libc::ENOSPC) => {
                ErrorCode::DiskFull
            }
            Self::Io { .. } => ErrorCode::IntegrityError,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ImportPlan {
    pub files: Vec<ManifestFile>,
    pub size_bytes: u64,
    root: PathBuf,
    entries: Vec<FileEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HashedSnapshot {
    pub digest: ContentDigest,
    pub files: Vec<ManifestFile>,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ImportProgress {
    pub bytes_total: u64,
    pub bytes_processed: u64,
    pub files_total: usize,
    pub files_processed: usize,
    pub current_file: Option<String>,
}

#[derive(Debug, Clone)]
struct FileEntry {
    relative_path: String,
    absolute_path: PathBuf,
    stamp: FileStamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    device: u64,
    inode: u64,
    size: u64,
    modified_seconds: i64,
    modified_nanoseconds: i64,
    changed_seconds: i64,
    changed_nanoseconds: i64,
}

impl FileStamp {
    fn from_metadata(metadata: &Metadata) -> Self {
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

pub(crate) fn discover(root: &Path, recursive: bool) -> Result<Vec<PathBuf>, ImportError> {
    reject_symlink_components(root)?;
    let root = canonical_directory(root)?;
    if !recursive {
        let files = collect_files(&root)?;
        if files.is_empty() {
            return Err(ImportError::EmptyModel(root));
        }
        return Ok(vec![root]);
    }

    let mut candidates = Vec::new();
    let mut pending = vec![root.clone()];
    while let Some(directory) = pending.pop() {
        let inspection = inspect_discovery_directory(&directory)?;
        if inspection.is_model_root {
            let files = collect_files(&directory)?;
            if files.is_empty() {
                return Err(ImportError::EmptyModel(directory));
            }
            candidates.push(directory);
        } else {
            pending.extend(inspection.children.into_iter().rev());
        }
    }
    candidates.sort_by(|left, right| {
        left.as_os_str()
            .as_bytes()
            .cmp(right.as_os_str().as_bytes())
    });
    if candidates.is_empty() {
        Err(ImportError::NoModels(root))
    } else {
        Ok(candidates)
    }
}

pub(crate) fn plan<C>(root: &Path, mut canceled: C) -> Result<ImportPlan, ImportError>
where
    C: FnMut() -> bool,
{
    import_test_delay();
    if canceled() {
        return Err(ImportError::Canceled);
    }
    let root = canonical_directory(root)?;
    let entries = collect_files_cancellable(&root, &mut canceled)?;
    if entries.is_empty() {
        return Err(ImportError::EmptyModel(root));
    }
    let size_bytes = entries.iter().try_fold(0_u64, |total, entry| {
        total
            .checked_add(entry.stamp.size)
            .ok_or_else(|| ImportError::SourceChanged(root.clone()))
    })?;
    let files = entries
        .iter()
        .map(|entry| ManifestFile {
            relative_path: entry.relative_path.clone(),
            size_bytes: Some(entry.stamp.size),
            checksum_kind: ChecksumKind::None,
            checksum_value: None,
            source_etag: None,
        })
        .collect();
    Ok(ImportPlan {
        files,
        size_bytes,
        root,
        entries,
    })
}

pub(crate) fn hash_plan<C, P>(
    root: &Path,
    plan: &ImportPlan,
    mut canceled: C,
    mut report: P,
) -> Result<HashedSnapshot, ImportError>
where
    C: FnMut() -> bool,
    P: FnMut(ImportProgress),
{
    let root = canonical_directory(root)?;
    validate_plan_root(&root, plan)?;
    let mut files = Vec::with_capacity(plan.entries.len());
    let mut bytes_processed = 0_u64;
    report_progress(plan, bytes_processed, 0, None, &mut report);
    for (index, entry) in plan.entries.iter().enumerate() {
        if canceled() {
            return Err(ImportError::Canceled);
        }
        let mut file = open_stable_file(&root, entry)?;
        let mut digest = Sha256::new();
        let mut size = 0_u64;
        let mut buffer = vec![0_u8; HASH_BUFFER_SIZE];
        loop {
            if canceled() {
                return Err(ImportError::Canceled);
            }
            let count = file
                .read(&mut buffer)
                .map_err(|source| io_error(&entry.absolute_path, source))?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
            let count = u64::try_from(count).expect("buffer length fits u64");
            size = size
                .checked_add(count)
                .ok_or_else(|| ImportError::SourceChanged(entry.absolute_path.clone()))?;
            bytes_processed = bytes_processed
                .checked_add(count)
                .ok_or_else(|| ImportError::SourceChanged(root.clone()))?;
            report_progress(
                plan,
                bytes_processed,
                index,
                Some(entry.relative_path.clone()),
                &mut report,
            );
            import_test_delay();
        }
        validate_source_after_read(&file, entry, size)?;
        files.push(hashed_manifest_file(entry, digest.finalize()));
        report_progress(
            plan,
            bytes_processed,
            index + 1,
            Some(entry.relative_path.clone()),
            &mut report,
        );
    }
    validate_final_file_set(&root, plan, &mut canceled)?;
    hashed_snapshot(files, bytes_processed, plan)
}

pub(crate) fn copy_and_hash_plan<C, P>(
    source_root: &Path,
    destination: &Path,
    plan: &ImportPlan,
    mut canceled: C,
    mut report: P,
) -> Result<HashedSnapshot, ImportError>
where
    C: FnMut() -> bool,
    P: FnMut(ImportProgress),
{
    let source_root = canonical_directory(source_root)?;
    validate_plan_root(&source_root, plan)?;
    fs::create_dir_all(destination).map_err(|source| io_error(destination, source))?;
    let mut files = Vec::with_capacity(plan.entries.len());
    let mut bytes_processed = 0_u64;
    report_progress(plan, bytes_processed, 0, None, &mut report);
    for (index, entry) in plan.entries.iter().enumerate() {
        if canceled() {
            return Err(ImportError::Canceled);
        }
        let mut source = open_stable_file(&source_root, entry)?;
        let target = destination.join(&entry.relative_path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|source| io_error(parent, source))?;
        }
        let mut output = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&target)
            .map_err(|source| io_error(&target, source))?;
        let mut digest = Sha256::new();
        let mut copied = 0_u64;
        let mut buffer = vec![0_u8; HASH_BUFFER_SIZE];
        loop {
            if canceled() {
                return Err(ImportError::Canceled);
            }
            let count = source
                .read(&mut buffer)
                .map_err(|source| io_error(&entry.absolute_path, source))?;
            if count == 0 {
                break;
            }
            output
                .write_all(&buffer[..count])
                .map_err(|source| io_error(&target, source))?;
            digest.update(&buffer[..count]);
            let count = u64::try_from(count).expect("buffer length fits u64");
            copied = copied
                .checked_add(count)
                .ok_or_else(|| ImportError::SourceChanged(entry.absolute_path.clone()))?;
            bytes_processed = bytes_processed
                .checked_add(count)
                .ok_or_else(|| ImportError::SourceChanged(source_root.clone()))?;
            report_progress(
                plan,
                bytes_processed,
                index,
                Some(entry.relative_path.clone()),
                &mut report,
            );
            import_test_delay();
        }
        validate_source_after_read(&source, entry, copied)?;
        files.push(hashed_manifest_file(entry, digest.finalize()));
        report_progress(
            plan,
            bytes_processed,
            index + 1,
            Some(entry.relative_path.clone()),
            &mut report,
        );
    }
    validate_final_file_set(&source_root, plan, &mut canceled)?;
    hashed_snapshot(files, bytes_processed, plan)
}

fn validate_plan_root(root: &Path, plan: &ImportPlan) -> Result<(), ImportError> {
    if root == plan.root {
        Ok(())
    } else {
        Err(ImportError::SourceChanged(root.to_path_buf()))
    }
}

fn validate_source_after_read(
    file: &File,
    entry: &FileEntry,
    size: u64,
) -> Result<(), ImportError> {
    let after = file
        .metadata()
        .map_err(|source| io_error(&entry.absolute_path, source))?;
    if FileStamp::from_metadata(&after) != entry.stamp || size != entry.stamp.size {
        Err(ImportError::SourceChanged(entry.absolute_path.clone()))
    } else {
        Ok(())
    }
}

fn validate_final_file_set<C>(
    root: &Path,
    plan: &ImportPlan,
    canceled: &mut C,
) -> Result<(), ImportError>
where
    C: FnMut() -> bool,
{
    let final_files = collect_files_cancellable(root, canceled)?;
    if same_file_set(&plan.entries, &final_files) {
        Ok(())
    } else {
        Err(ImportError::SourceChanged(root.to_path_buf()))
    }
}

fn hashed_manifest_file(entry: &FileEntry, digest: sha2::digest::Output<Sha256>) -> ManifestFile {
    ManifestFile {
        relative_path: entry.relative_path.clone(),
        size_bytes: Some(entry.stamp.size),
        checksum_kind: ChecksumKind::Sha256,
        checksum_value: Some(format!("{digest:x}")),
        source_etag: None,
    }
}

fn hashed_snapshot(
    files: Vec<ManifestFile>,
    bytes_processed: u64,
    plan: &ImportPlan,
) -> Result<HashedSnapshot, ImportError> {
    if bytes_processed != plan.size_bytes {
        return Err(ImportError::SourceChanged(plan.root.clone()));
    }
    let digest =
        content_digest(&files).map_err(|_| ImportError::SourceChanged(plan.root.clone()))?;
    Ok(HashedSnapshot {
        digest,
        files,
        size_bytes: bytes_processed,
    })
}

fn report_progress<P>(
    plan: &ImportPlan,
    bytes_processed: u64,
    files_processed: usize,
    current_file: Option<String>,
    report: &mut P,
) where
    P: FnMut(ImportProgress),
{
    report(ImportProgress {
        bytes_total: plan.size_bytes,
        bytes_processed,
        files_total: plan.entries.len(),
        files_processed,
        current_file,
    });
}

struct DiscoveryInspection {
    is_model_root: bool,
    children: Vec<PathBuf>,
}

fn inspect_discovery_directory(path: &Path) -> Result<DiscoveryInspection, ImportError> {
    let mut children = Vec::new();
    let mut is_model_root = false;
    for entry in read_directory(path)? {
        let entry_path = entry.path();
        let file_name = entry.file_name();
        let name = utf8_name(&entry_path, &file_name)?;
        let metadata =
            fs::symlink_metadata(&entry_path).map_err(|source| io_error(&entry_path, source))?;
        if metadata.file_type().is_symlink() {
            return Err(ImportError::SymbolicLink(entry_path));
        }
        if metadata.is_file() {
            is_model_root |= is_weight_marker(name);
        } else if metadata.is_dir() {
            if !ignored_discovery_directory(name) {
                children.push(entry_path);
            }
        } else {
            return Err(ImportError::UnsupportedFileType(entry_path));
        }
    }
    children.sort_by(|left, right| {
        left.as_os_str()
            .as_bytes()
            .cmp(right.as_os_str().as_bytes())
    });
    Ok(DiscoveryInspection {
        is_model_root,
        children,
    })
}

fn is_weight_marker(name: &str) -> bool {
    if name == ".modelship-model" {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    let extension = Path::new(&lower).extension().and_then(OsStr::to_str);
    matches!(extension, Some("safetensors" | "gguf" | "onnx"))
        || (extension == Some("bin")
            && (lower.starts_with("pytorch_model") || lower.starts_with("model")))
}

fn ignored_discovery_directory(name: &str) -> bool {
    matches!(
        name,
        ".git" | ".cache" | ".modelship-staging" | ".modelship-journal"
    ) || matches!(name, ".modelship-staging-v1" | ".modelship-journal-v1")
}

fn collect_files(root: &Path) -> Result<Vec<FileEntry>, ImportError> {
    collect_files_cancellable(root, &mut || false)
}

fn collect_files_cancellable<C>(
    root: &Path,
    canceled: &mut C,
) -> Result<Vec<FileEntry>, ImportError>
where
    C: FnMut() -> bool,
{
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        if canceled() {
            return Err(ImportError::Canceled);
        }
        for entry in read_directory(&directory)? {
            if canceled() {
                return Err(ImportError::Canceled);
            }
            let path = entry.path();
            let _ = utf8_name(&path, &entry.file_name())?;
            let metadata = fs::symlink_metadata(&path).map_err(|source| io_error(&path, source))?;
            if metadata.file_type().is_symlink() {
                return Err(ImportError::SymbolicLink(path));
            }
            if metadata.is_dir() {
                pending.push(path);
            } else if metadata.is_file() {
                let relative = path
                    .strip_prefix(root)
                    .map_err(|_| ImportError::UnsafePath(path.clone()))?;
                let relative = relative
                    .to_str()
                    .ok_or_else(|| ImportError::NonUtf8Path(path.clone()))?;
                if relative.is_empty()
                    || relative.contains('\\')
                    || relative
                        .split('/')
                        .any(|component| component.is_empty() || matches!(component, "." | ".."))
                {
                    return Err(ImportError::UnsafePath(path));
                }
                files.push(FileEntry {
                    relative_path: relative.to_owned(),
                    absolute_path: path,
                    stamp: FileStamp::from_metadata(&metadata),
                });
            } else {
                return Err(ImportError::UnsupportedFileType(path));
            }
        }
    }
    files.sort_by(|left, right| {
        left.relative_path
            .as_bytes()
            .cmp(right.relative_path.as_bytes())
    });
    Ok(files)
}

fn open_stable_file(root: &Path, entry: &FileEntry) -> Result<File, ImportError> {
    let path_metadata = fs::symlink_metadata(&entry.absolute_path)
        .map_err(|source| io_error(&entry.absolute_path, source))?;
    if path_metadata.file_type().is_symlink() {
        return Err(ImportError::SymbolicLink(entry.absolute_path.clone()));
    }
    if !path_metadata.is_file() || FileStamp::from_metadata(&path_metadata) != entry.stamp {
        return Err(ImportError::SourceChanged(entry.absolute_path.clone()));
    }
    let canonical = fs::canonicalize(&entry.absolute_path)
        .map_err(|source| io_error(&entry.absolute_path, source))?;
    if !strict_descendant(root, &canonical) {
        return Err(ImportError::UnsafePath(entry.absolute_path.clone()));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(&entry.absolute_path)
        .map_err(|source| io_error(&entry.absolute_path, source))?;
    let metadata = file
        .metadata()
        .map_err(|source| io_error(&entry.absolute_path, source))?;
    if !metadata.is_file() || FileStamp::from_metadata(&metadata) != entry.stamp {
        return Err(ImportError::SourceChanged(entry.absolute_path.clone()));
    }
    #[cfg(target_os = "linux")]
    {
        let descriptor = PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()));
        let target = fs::read_link(&descriptor).map_err(|source| io_error(&descriptor, source))?;
        if !strict_descendant(root, &target) {
            return Err(ImportError::UnsafePath(entry.absolute_path.clone()));
        }
    }
    Ok(file)
}

fn same_file_set(left: &[FileEntry], right: &[FileEntry]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            left.relative_path == right.relative_path && left.stamp == right.stamp
        })
}

fn canonical_directory(path: &Path) -> Result<PathBuf, ImportError> {
    let metadata = fs::symlink_metadata(path).map_err(|source| match source.kind() {
        io::ErrorKind::NotFound => ImportError::PathNotFound(path.to_path_buf()),
        _ => io_error(path, source),
    })?;
    if metadata.file_type().is_symlink() {
        return Err(ImportError::SymbolicLink(path.to_path_buf()));
    }
    if !metadata.is_dir() {
        return Err(ImportError::PathNotDirectory(path.to_path_buf()));
    }
    let canonical = fs::canonicalize(path).map_err(|source| io_error(path, source))?;
    canonical
        .to_str()
        .ok_or_else(|| ImportError::NonUtf8Path(canonical.clone()))?;
    Ok(canonical)
}

fn reject_symlink_components(path: &Path) -> Result<(), ImportError> {
    if !path.is_absolute() {
        return Err(ImportError::UnsafePath(path.to_path_buf()));
    }
    let mut current = PathBuf::from("/");
    for component in path.components() {
        match component {
            Component::RootDir => continue,
            Component::Normal(value) => current.push(value),
            _ => return Err(ImportError::UnsafePath(path.to_path_buf())),
        }
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ImportError::SymbolicLink(current));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(source) => return Err(io_error(&current, source)),
        }
    }
    Ok(())
}

fn strict_descendant(root: &Path, path: &Path) -> bool {
    path.strip_prefix(root).is_ok_and(|relative| {
        let components = relative.components().collect::<Vec<_>>();
        !components.is_empty()
            && components
                .iter()
                .all(|component| matches!(component, Component::Normal(_)))
    })
}

fn read_directory(path: &Path) -> Result<Vec<fs::DirEntry>, ImportError> {
    let mut entries = fs::read_dir(path)
        .map_err(|source| io_error(path, source))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| io_error(path, source))?;
    entries.sort_by(|left, right| {
        left.file_name()
            .as_bytes()
            .cmp(right.file_name().as_bytes())
    });
    Ok(entries)
}

fn utf8_name<'a>(path: &Path, name: &'a OsStr) -> Result<&'a str, ImportError> {
    name.to_str()
        .ok_or_else(|| ImportError::NonUtf8Path(path.to_path_buf()))
}

fn io_error(path: &Path, source: io::Error) -> ImportError {
    ImportError::Io {
        path: path.to_path_buf(),
        source,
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

#[cfg(test)]
mod tests {
    use std::os::unix::ffi::OsStringExt;

    use nix::sys::stat::Mode;
    use nix::unistd::mkfifo;
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn plan_hash_and_copy_are_stable() {
        let source = TempDir::new().unwrap();
        fs::create_dir(source.path().join("weights")).unwrap();
        fs::write(source.path().join("config.json"), b"{}").unwrap();
        fs::write(source.path().join("weights/model.bin"), b"payload").unwrap();

        let plan = plan(source.path(), || false).unwrap();
        assert!(
            plan.files
                .iter()
                .all(|file| file.checksum_kind == ChecksumKind::None)
        );
        let first = hash_plan(source.path(), &plan, || false, |_| {}).unwrap();
        let second = hash_plan(source.path(), &plan, || false, |_| {}).unwrap();
        assert_eq!(first.digest, second.digest);
        assert_eq!(first.digest.as_str().len(), 64);
        assert_eq!(first.files.len(), 2);

        let destination = TempDir::new().unwrap();
        let copied = destination.path().join("snapshot");
        let copied_snapshot =
            copy_and_hash_plan(source.path(), &copied, &plan, || false, |_| {}).unwrap();
        assert_eq!(copied_snapshot, first);
        assert_eq!(
            fs::read(copied.join("weights/model.bin")).unwrap(),
            b"payload"
        );
    }

    #[test]
    fn recursive_discovery_stops_at_roots_and_rejects_unsafe_entries() {
        let root = TempDir::new().unwrap();
        let model = root.path().join("model-a");
        fs::create_dir_all(model.join("nested")).unwrap();
        fs::write(model.join("model.safetensors"), b"weights").unwrap();
        fs::write(model.join("nested/config.json"), b"{}").unwrap();
        assert_eq!(
            discover(root.path(), true).unwrap(),
            std::slice::from_ref(&model)
        );

        std::os::unix::fs::symlink("model.safetensors", model.join("unsafe-link")).unwrap();
        assert!(matches!(
            discover(root.path(), true),
            Err(ImportError::SymbolicLink(_))
        ));
    }

    #[test]
    fn discovery_rejects_non_utf8_names_for_the_whole_batch() {
        let root = TempDir::new().unwrap();
        let invalid = std::ffi::OsString::from_vec(vec![b'm', 0xff]);
        fs::write(root.path().join(invalid), b"unsafe").unwrap();
        assert!(matches!(
            discover(root.path(), true),
            Err(ImportError::NonUtf8Path(_))
        ));
    }

    #[test]
    fn preflight_rejects_special_files_and_scan_rejects_changed_metadata() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("model.safetensors"), b"old").unwrap();
        let fifo = root.path().join("unsafe-fifo");
        mkfifo(&fifo, Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
        assert!(matches!(
            discover(root.path(), false),
            Err(ImportError::UnsupportedFileType(_))
        ));
        fs::remove_file(fifo).unwrap();

        let plan = plan(root.path(), || false).unwrap();
        fs::write(root.path().join("model.safetensors"), b"new-longer").unwrap();
        assert!(matches!(
            hash_plan(root.path(), &plan, || false, |_| {}),
            Err(ImportError::SourceChanged(_))
        ));
    }

    #[test]
    fn hash_rejects_path_replacement_after_opening_the_source() {
        let root = TempDir::new().unwrap();
        let source = root.path().join("model.safetensors");
        fs::write(&source, vec![1_u8; HASH_BUFFER_SIZE * 2]).unwrap();
        let initial_plan = plan(root.path(), || false).unwrap();
        let replacement_root = TempDir::new().unwrap();
        let replacement = replacement_root.path().join("replacement");
        fs::write(&replacement, vec![1_u8; HASH_BUFFER_SIZE * 2]).unwrap();
        let mut replaced = false;
        let result = hash_plan(
            root.path(),
            &initial_plan,
            || false,
            |progress| {
                if progress.bytes_processed > 0 && !replaced {
                    fs::rename(&replacement, &source).unwrap();
                    replaced = true;
                }
            },
        );
        assert!(matches!(result, Err(ImportError::SourceChanged(_))));

        let outside = TempDir::new().unwrap();
        let outside_file = outside.path().join("outside");
        fs::write(&source, vec![2_u8; HASH_BUFFER_SIZE * 2]).unwrap();
        fs::write(&outside_file, vec![2_u8; HASH_BUFFER_SIZE * 2]).unwrap();
        let symlink_plan = plan(root.path(), || false).unwrap();
        let mut replaced = false;
        let result = hash_plan(
            root.path(),
            &symlink_plan,
            || false,
            |progress| {
                if progress.bytes_processed > 0 && !replaced {
                    fs::remove_file(&source).unwrap();
                    std::os::unix::fs::symlink(&outside_file, &source).unwrap();
                    replaced = true;
                }
            },
        );
        assert!(matches!(
            result,
            Err(ImportError::SourceChanged(_) | ImportError::SymbolicLink(_))
        ));
    }
}
