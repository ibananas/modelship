use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Component, Path, PathBuf};

use modelship_core::v1::contract::RemoteOrigin;
use modelship_core::v1::domain::{CanonicalPath, ErrorCode};
use modelship_core::v1::registry::TransferFileRecord;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat, renameat};
use nix::sys::stat::{Mode, SFlag, fstat, fstatat, mkdirat};
use nix::unistd::{UnlinkatFlags, fsync, unlinkat};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

pub(crate) const MAX_CHUNK_BYTES: u64 = 8 * 1024 * 1024;
pub(crate) const RECEIVE_BUFFER_BYTES: usize = 256 * 1024;
const RECEIVE_DECLARATION_FILE: &str = "origin.json";
const RECEIVE_DECLARATION_TEMP: &str = ".origin.json.tmp";
const RECEIVE_DECLARATION_MAX_BYTES: usize = 8 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiveDeclaration {
    format_version: u8,
    origin: Option<RemoteOrigin>,
}

#[derive(Debug)]
pub(crate) struct ReceiveError {
    pub code: ErrorCode,
    pub message: String,
}

impl ReceiveError {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ChunkWriter {
    file: Option<File>,
    parent: Option<OwnedFd>,
    path: PathBuf,
    expected_length: u64,
    written: u64,
    digest: Sha256,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecoveryOutcome {
    Preserved,
    ResetRequired,
}

pub(crate) fn snapshot_path(storage_root: &CanonicalPath, staging_key: &str) -> PathBuf {
    storage_root
        .as_path()
        .join(".modelship-staging-v1")
        .join(staging_key)
        .join("modelship")
        .join("snapshot")
}

pub(crate) fn ensure_receive_staging(
    storage_root: &CanonicalPath,
    staging_key: &str,
) -> Result<PathBuf, ReceiveError> {
    let (snapshot, _) = open_snapshot(storage_root, staging_key, true)?;
    Ok(snapshot)
}

pub(crate) fn persist_receive_origin(
    storage_root: &CanonicalPath,
    staging_key: &str,
    origin: Option<RemoteOrigin>,
) -> Result<(), ReceiveError> {
    let declaration = ReceiveDeclaration {
        format_version: 1,
        origin,
    };
    let encoded = serde_json::to_vec(&declaration).map_err(|error| {
        ReceiveError::new(
            ErrorCode::InvalidArgument,
            format!("cannot encode receive origin declaration: {error}"),
        )
    })?;
    if encoded.len() > RECEIVE_DECLARATION_MAX_BYTES {
        return Err(ReceiveError::new(
            ErrorCode::InvalidArgument,
            "receive origin declaration exceeds 8 KiB",
        ));
    }
    let (modelship_path, modelship) = open_modelship(storage_root, staging_key, true)?;
    match read_declaration_at(&modelship, &modelship_path) {
        Ok(existing) if existing == declaration => return Ok(()),
        Ok(_) => {
            return Err(ReceiveError::new(
                ErrorCode::StateConflict,
                "transfer operation is already bound to a different origin declaration",
            ));
        }
        Err(error) if error.code == ErrorCode::ModelNotFound => {}
        Err(error) => return Err(error),
    }

    remove_regular_file_if_exists(
        &modelship,
        OsStr::new(RECEIVE_DECLARATION_TEMP),
        &modelship_path.join(RECEIVE_DECLARATION_TEMP),
    )?;
    let temp_path = modelship_path.join(RECEIVE_DECLARATION_TEMP);
    let opened = openat(
        &modelship,
        OsStr::new(RECEIVE_DECLARATION_TEMP),
        OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::S_IRUSR | Mode::S_IWUSR,
    )
    .map_err(|error| nix_path_error("create receive origin declaration", &temp_path, error))?;
    let mut file = File::from(opened);
    let publish = (|| {
        file.write_all(&encoded).map_err(|error| {
            io_file_error("write receive origin declaration", &temp_path, &error)
        })?;
        file.sync_all().map_err(|error| {
            io_file_error("sync receive origin declaration", &temp_path, &error)
        })?;
        renameat(
            &modelship,
            OsStr::new(RECEIVE_DECLARATION_TEMP),
            &modelship,
            OsStr::new(RECEIVE_DECLARATION_FILE),
        )
        .map_err(|error| {
            nix_file_error(
                "publish receive origin declaration",
                &modelship_path.join(RECEIVE_DECLARATION_FILE),
                error,
            )
        })?;
        sync_fd(
            &modelship,
            "sync receive origin declaration directory",
            &modelship_path,
        )
    })();
    if publish.is_err() {
        let _ = remove_regular_file_if_exists(
            &modelship,
            OsStr::new(RECEIVE_DECLARATION_TEMP),
            &temp_path,
        );
    }
    publish
}

pub(crate) fn read_receive_origin(
    storage_root: &CanonicalPath,
    staging_key: &str,
) -> Result<Option<RemoteOrigin>, ReceiveError> {
    let (modelship_path, modelship) = open_modelship(storage_root, staging_key, false)?;
    let declaration = read_declaration_at(&modelship, &modelship_path)?;
    if declaration.format_version != 1 {
        return Err(ReceiveError::new(
            ErrorCode::IntegrityError,
            "receive origin declaration has an unsupported version",
        ));
    }
    Ok(declaration.origin)
}

pub(crate) fn reset_receive_staging(
    storage_root: &CanonicalPath,
    staging_key: &str,
) -> Result<PathBuf, ReceiveError> {
    validate_staging_key(staging_key)?;
    let (modelship_path, modelship) = open_modelship(storage_root, staging_key, true)?;
    let snapshot = modelship_path.join("snapshot");
    match fstatat(
        &modelship,
        OsStr::new("snapshot"),
        AtFlags::AT_SYMLINK_NOFOLLOW,
    ) {
        Ok(metadata) => {
            let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
            if kind != SFlag::S_IFDIR {
                return Err(ReceiveError::new(
                    if kind == SFlag::S_IFLNK {
                        ErrorCode::SymlinkNotAllowed
                    } else {
                        ErrorCode::UnsupportedFileType
                    },
                    format!("unsafe receive snapshot path: {}", snapshot.display()),
                ));
            }
            remove_directory_at(&modelship, OsStr::new("snapshot"), &snapshot)?;
        }
        Err(Errno::ENOENT) => {}
        Err(error) => {
            return Err(nix_file_error("inspect receive snapshot", &snapshot, error));
        }
    }
    let snapshot_fd = open_or_create_directory(&modelship, OsStr::new("snapshot"), &snapshot)?;
    sync_fd(&snapshot_fd, "sync receive snapshot", &snapshot)?;
    sync_fd(&modelship, "sync receive staging", &modelship_path)?;
    Ok(snapshot)
}

pub(crate) fn open_chunk_writer(
    storage_root: &CanonicalPath,
    staging_key: &str,
    file: &TransferFileRecord,
    offset: u64,
    length: u64,
) -> Result<ChunkWriter, ReceiveError> {
    if offset != file.durable_offset
        || length == 0
        || length > MAX_CHUNK_BYTES
        || offset
            .checked_add(length)
            .is_none_or(|end| end > file.size_bytes)
    {
        return Err(ReceiveError::new(
            ErrorCode::TransferOffsetConflict,
            format!(
                "chunk does not continue durable offset {} for file {}",
                file.durable_offset, file.file_index
            ),
        ));
    }
    let (snapshot, snapshot_fd) = open_snapshot(storage_root, staging_key, true)?;
    let relative = safe_relative_path(&file.relative_path)?;
    let (opened, parent) = open_receive_file(&snapshot, snapshot_fd, relative, true)?;
    let path = snapshot.join(relative);
    let metadata = opened
        .metadata()
        .map_err(|error| io_file_error("inspect receive file", &path, &error))?;
    if !metadata.is_file() {
        return Err(ReceiveError::new(
            ErrorCode::UnsupportedFileType,
            format!("receive target is not a regular file: {}", path.display()),
        ));
    }
    let actual_length = metadata.len();
    if actual_length < file.durable_offset {
        return Err(ReceiveError::new(
            ErrorCode::IntegrityError,
            format!(
                "receive file is shorter than durable offset: {}",
                path.display()
            ),
        ));
    }
    let mut opened = opened;
    if actual_length > file.durable_offset {
        opened
            .set_len(file.durable_offset)
            .and_then(|()| opened.sync_data())
            .map_err(|error| io_file_error("truncate unconfirmed receive tail", &path, &error))?;
    }
    opened
        .seek(SeekFrom::Start(offset))
        .map_err(|error| io_file_error("seek receive file", &path, &error))?;
    Ok(ChunkWriter {
        file: Some(opened),
        parent: Some(parent),
        path,
        expected_length: length,
        written: 0,
        digest: Sha256::new(),
    })
}

impl ChunkWriter {
    pub(crate) async fn write_buffer(&mut self, bytes: Vec<u8>) -> Result<(), ReceiveError> {
        if bytes.is_empty() || bytes.len() > RECEIVE_BUFFER_BYTES {
            return Err(ReceiveError::new(
                ErrorCode::RemoteProtocolMismatch,
                "receive stream buffer is empty or exceeds 256 KiB",
            ));
        }
        let length = u64::try_from(bytes.len()).expect("buffer length fits u64");
        if self
            .written
            .checked_add(length)
            .is_none_or(|total| total > self.expected_length)
        {
            return Err(ReceiveError::new(
                ErrorCode::RemoteProtocolMismatch,
                "chunk body exceeds its declared length",
            ));
        }
        let mut next_digest = self.digest.clone();
        next_digest.update(&bytes);
        let mut file = self
            .file
            .take()
            .expect("receive writer owns its file until finish");
        let path = self.path.clone();
        let (returned, result) = tokio::task::spawn_blocking(move || {
            let result = file.write_all(&bytes);
            (file, result)
        })
        .await
        .map_err(|error| {
            ReceiveError::new(
                ErrorCode::InternalError,
                format!("receive file writer stopped unexpectedly: {error}"),
            )
        })?;
        self.file = Some(returned);
        result.map_err(|error| io_file_error("write receive chunk", &path, &error))?;
        self.digest = next_digest;
        self.written += length;
        Ok(())
    }

    pub(crate) async fn finish(mut self) -> Result<String, ReceiveError> {
        if self.written != self.expected_length {
            return Err(ReceiveError::new(
                ErrorCode::RemoteProtocolMismatch,
                format!(
                    "chunk body ended after {} bytes, expected {}",
                    self.written, self.expected_length
                ),
            ));
        }
        let file = self
            .file
            .take()
            .expect("receive writer owns its file until finish");
        let parent = self
            .parent
            .take()
            .expect("receive writer owns its parent until finish");
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            file.sync_data()
                .map_err(|error| io_file_error("sync receive chunk", &path, &error))?;
            sync_fd(&parent, "sync receive file parent", &path)
        })
        .await
        .map_err(|error| {
            ReceiveError::new(
                ErrorCode::InternalError,
                format!("receive sync worker stopped unexpectedly: {error}"),
            )
        })??;
        Ok(format!("{:x}", self.digest.finalize()))
    }
}

pub(crate) fn hash_durable_range(
    storage_root: &CanonicalPath,
    staging_key: &str,
    file: &TransferFileRecord,
    offset: u64,
    length: u64,
) -> Result<String, ReceiveError> {
    let end = offset.checked_add(length).ok_or_else(|| {
        ReceiveError::new(ErrorCode::TransferOffsetConflict, "chunk range overflow")
    })?;
    if length == 0 || length > MAX_CHUNK_BYTES || end > file.durable_offset {
        return Err(ReceiveError::new(
            ErrorCode::TransferOffsetConflict,
            "replayed chunk is outside the durable file range",
        ));
    }
    let (snapshot, snapshot_fd) = open_snapshot(storage_root, staging_key, false)?;
    let relative = safe_relative_path(&file.relative_path)?;
    let (mut opened, _) = open_receive_file(&snapshot, snapshot_fd, relative, false)?;
    hash_file_range(&mut opened, &snapshot.join(relative), offset, length)
}

pub(crate) fn recover_receive_file(
    storage_root: &CanonicalPath,
    staging_key: &str,
    file: &TransferFileRecord,
) -> Result<RecoveryOutcome, ReceiveError> {
    let (snapshot, snapshot_fd) = open_snapshot(storage_root, staging_key, true)?;
    let relative = safe_relative_path(&file.relative_path)?;
    let (mut opened, parent) = open_receive_file(&snapshot, snapshot_fd, relative, true)?;
    let path = snapshot.join(relative);
    let actual = opened
        .metadata()
        .map_err(|error| io_file_error("inspect receive recovery file", &path, &error))?
        .len();
    if file.durable_offset == 0 {
        if actual != 0 {
            opened
                .set_len(0)
                .and_then(|()| opened.sync_data())
                .map_err(|error| io_file_error("reset receive recovery file", &path, &error))?;
            sync_fd(&parent, "sync receive recovery parent", &path)?;
        }
        return Ok(RecoveryOutcome::Preserved);
    }
    let checkpoint_valid = file
        .last_chunk_offset
        .zip(file.last_chunk_length)
        .zip(file.last_chunk_sha256.as_deref())
        .is_some_and(|((offset, length), expected)| {
            offset.checked_add(length) == Some(file.durable_offset)
                && length > 0
                && length <= MAX_CHUNK_BYTES
                && actual >= file.durable_offset
                && hash_file_range(&mut opened, &path, offset, length)
                    .is_ok_and(|actual| actual == expected)
        });
    if checkpoint_valid {
        if actual > file.durable_offset {
            opened
                .set_len(file.durable_offset)
                .and_then(|()| opened.sync_data())
                .map_err(|error| io_file_error("truncate receive recovery tail", &path, &error))?;
            sync_fd(&parent, "sync receive recovery parent", &path)?;
        }
        return Ok(RecoveryOutcome::Preserved);
    }
    opened
        .set_len(0)
        .and_then(|()| opened.sync_data())
        .map_err(|error| io_file_error("reset corrupt receive checkpoint", &path, &error))?;
    sync_fd(&parent, "sync receive recovery parent", &path)?;
    Ok(RecoveryOutcome::ResetRequired)
}

fn open_snapshot(
    storage_root: &CanonicalPath,
    staging_key: &str,
    create: bool,
) -> Result<(PathBuf, OwnedFd), ReceiveError> {
    let (modelship_path, modelship) = open_modelship(storage_root, staging_key, create)?;
    let snapshot = modelship_path.join("snapshot");
    let snapshot_fd =
        open_directory_component(&modelship, OsStr::new("snapshot"), &snapshot, create)?;
    Ok((snapshot, snapshot_fd))
}

fn open_modelship(
    storage_root: &CanonicalPath,
    staging_key: &str,
    create: bool,
) -> Result<(PathBuf, OwnedFd), ReceiveError> {
    validate_staging_key(staging_key)?;
    let root = open_absolute_directory(storage_root.as_path(), "open receive storage root")?;
    let staging_path = storage_root.as_path().join(".modelship-staging-v1");
    let staging = open_directory_component(
        &root,
        OsStr::new(".modelship-staging-v1"),
        &staging_path,
        create,
    )?;
    let operation_path = staging_path.join(staging_key);
    let operation =
        open_directory_component(&staging, OsStr::new(staging_key), &operation_path, create)?;
    let modelship_path = operation_path.join("modelship");
    let modelship =
        open_directory_component(&operation, OsStr::new("modelship"), &modelship_path, create)?;
    Ok((modelship_path, modelship))
}

fn read_declaration_at(
    modelship: &OwnedFd,
    modelship_path: &Path,
) -> Result<ReceiveDeclaration, ReceiveError> {
    let path = modelship_path.join(RECEIVE_DECLARATION_FILE);
    let opened = match openat(
        modelship,
        OsStr::new(RECEIVE_DECLARATION_FILE),
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC | OFlag::O_NONBLOCK,
        Mode::empty(),
    ) {
        Ok(opened) => opened,
        Err(Errno::ENOENT) => {
            return Err(ReceiveError::new(
                ErrorCode::ModelNotFound,
                "receive origin declaration is missing",
            ));
        }
        Err(error) => {
            return Err(nix_path_error(
                "open receive origin declaration",
                &path,
                error,
            ));
        }
    };
    let metadata = fstat(&opened)
        .map_err(|error| nix_file_error("inspect receive origin declaration", &path, error))?;
    let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
    if kind != SFlag::S_IFREG {
        return Err(ReceiveError::new(
            if kind == SFlag::S_IFLNK {
                ErrorCode::SymlinkNotAllowed
            } else {
                ErrorCode::UnsupportedFileType
            },
            format!(
                "receive origin declaration is not a regular file: {}",
                path.display()
            ),
        ));
    }
    let mut file = File::from(opened);
    let mut encoded = Vec::new();
    Read::by_ref(&mut file)
        .take(u64::try_from(RECEIVE_DECLARATION_MAX_BYTES + 1).expect("bounded size fits u64"))
        .read_to_end(&mut encoded)
        .map_err(|error| io_file_error("read receive origin declaration", &path, &error))?;
    if encoded.len() > RECEIVE_DECLARATION_MAX_BYTES {
        return Err(ReceiveError::new(
            ErrorCode::IntegrityError,
            "receive origin declaration exceeds 8 KiB",
        ));
    }
    let declaration: ReceiveDeclaration = serde_json::from_slice(&encoded).map_err(|error| {
        ReceiveError::new(
            ErrorCode::IntegrityError,
            format!("receive origin declaration is invalid: {error}"),
        )
    })?;
    if declaration.format_version != 1 {
        return Err(ReceiveError::new(
            ErrorCode::IntegrityError,
            "receive origin declaration has an unsupported version",
        ));
    }
    Ok(declaration)
}

fn remove_regular_file_if_exists(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
) -> Result<(), ReceiveError> {
    let metadata = match fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(metadata) => metadata,
        Err(Errno::ENOENT) => return Ok(()),
        Err(error) => {
            return Err(nix_file_error(
                "inspect receive temporary file",
                path,
                error,
            ));
        }
    };
    let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
    if kind != SFlag::S_IFREG {
        return Err(ReceiveError::new(
            if kind == SFlag::S_IFLNK {
                ErrorCode::SymlinkNotAllowed
            } else {
                ErrorCode::UnsupportedFileType
            },
            format!("unsafe receive temporary file: {}", path.display()),
        ));
    }
    unlinkat(parent, name, UnlinkatFlags::NoRemoveDir)
        .map_err(|error| nix_file_error("remove receive temporary file", path, error))?;
    sync_fd(parent, "sync receive temporary file parent", path)
}

fn open_receive_file(
    snapshot: &Path,
    mut directory: OwnedFd,
    relative: &Path,
    create: bool,
) -> Result<(File, OwnedFd), ReceiveError> {
    let mut current = snapshot.to_path_buf();
    for component in relative
        .parent()
        .unwrap_or_else(|| Path::new(""))
        .components()
    {
        let Component::Normal(name) = component else {
            return Err(unsafe_path(relative));
        };
        current.push(name);
        directory = open_directory_component(&directory, name, &current, create)?;
    }
    let name = relative.file_name().ok_or_else(|| unsafe_path(relative))?;
    let path = snapshot.join(relative);
    let mut flags = OFlag::O_RDWR | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC | OFlag::O_NONBLOCK;
    if create {
        flags |= OFlag::O_CREAT;
    }
    let opened = openat(&directory, name, flags, Mode::S_IRUSR | Mode::S_IWUSR)
        .map_err(|error| nix_path_error("open receive file", &path, error))?;
    let metadata =
        fstat(&opened).map_err(|error| nix_file_error("inspect receive file", &path, error))?;
    let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
    if kind != SFlag::S_IFREG {
        return Err(ReceiveError::new(
            if kind == SFlag::S_IFLNK {
                ErrorCode::SymlinkNotAllowed
            } else {
                ErrorCode::UnsupportedFileType
            },
            format!("receive target is not a regular file: {}", path.display()),
        ));
    }
    Ok((File::from(opened), directory))
}

fn hash_file_range(
    file: &mut File,
    path: &Path,
    offset: u64,
    length: u64,
) -> Result<String, ReceiveError> {
    let metadata = file
        .metadata()
        .map_err(|error| io_file_error("inspect durable receive range", path, &error))?;
    if offset
        .checked_add(length)
        .is_none_or(|end| end > metadata.len())
    {
        return Err(ReceiveError::new(
            ErrorCode::IntegrityError,
            format!("durable receive range is missing from {}", path.display()),
        ));
    }
    file.seek(SeekFrom::Start(offset))
        .map_err(|error| io_file_error("seek durable receive range", path, &error))?;
    let mut remaining = length;
    let mut buffer = vec![0_u8; RECEIVE_BUFFER_BYTES];
    let mut digest = Sha256::new();
    while remaining > 0 {
        let requested = usize::try_from(remaining.min(RECEIVE_BUFFER_BYTES as u64))
            .expect("bounded read length fits usize");
        file.read_exact(&mut buffer[..requested])
            .map_err(|error| io_file_error("read durable receive range", path, &error))?;
        digest.update(&buffer[..requested]);
        remaining -= u64::try_from(requested).expect("buffer length fits u64");
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn validate_staging_key(staging_key: &str) -> Result<(), ReceiveError> {
    if staging_key.is_empty()
        || matches!(staging_key, "." | "..")
        || staging_key.as_bytes().contains(&0)
        || Path::new(staging_key).components().count() != 1
        || !matches!(
            Path::new(staging_key).components().next(),
            Some(Component::Normal(_))
        )
    {
        return Err(ReceiveError::new(
            ErrorCode::PathOutsideRoot,
            "unsafe receive staging key",
        ));
    }
    Ok(())
}

fn safe_relative_path(value: &str) -> Result<&Path, ReceiveError> {
    let path = Path::new(value);
    if value.is_empty()
        || value.as_bytes().contains(&0)
        || path.is_absolute()
        || !path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(unsafe_path(path));
    }
    Ok(path)
}

fn unsafe_path(path: &Path) -> ReceiveError {
    ReceiveError::new(
        ErrorCode::PathOutsideRoot,
        format!("unsafe receive path: {}", path.display()),
    )
}

fn open_absolute_directory(path: &Path, operation: &str) -> Result<OwnedFd, ReceiveError> {
    if !path.is_absolute()
        || !path
            .components()
            .all(|component| matches!(component, Component::RootDir | Component::Normal(_)))
    {
        return Err(ReceiveError::new(
            ErrorCode::PathOutsideRoot,
            format!("unsafe receive storage root: {}", path.display()),
        ));
    }
    let mut directory = open(Path::new("/"), directory_flags(), Mode::empty())
        .map_err(|error| nix_file_error(operation, Path::new("/"), error))?;
    let mut current = PathBuf::from("/");
    for component in path.components() {
        if let Component::Normal(name) = component {
            current.push(name);
            directory = openat(&directory, name, directory_flags(), Mode::empty())
                .map_err(|error| nix_path_error(operation, &current, error))?;
        }
    }
    Ok(directory)
}

fn open_directory_component(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
    create: bool,
) -> Result<OwnedFd, ReceiveError> {
    if create {
        match mkdirat(parent, name, Mode::S_IRWXU) {
            Ok(()) => sync_fd(parent, "sync receive directory parent", path)?,
            Err(Errno::EEXIST) => {}
            Err(error) => {
                return Err(nix_file_error("create receive directory", path, error));
            }
        }
    }
    openat(parent, name, directory_flags(), Mode::empty())
        .map_err(|error| nix_path_error("open receive directory", path, error))
}

fn open_or_create_directory(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
) -> Result<OwnedFd, ReceiveError> {
    open_directory_component(parent, name, path, true)
}

fn directory_flags() -> OFlag {
    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
}

fn remove_directory_at(parent: &OwnedFd, name: &OsStr, path: &Path) -> Result<(), ReceiveError> {
    let directory = openat(parent, name, directory_flags(), Mode::empty())
        .map_err(|error| nix_path_error("open receive staging for cleanup", path, error))?;
    let parent_stat = fstat(parent)
        .map_err(|error| nix_file_error("inspect receive staging parent", path, error))?;
    let directory_stat = fstat(&directory)
        .map_err(|error| nix_file_error("inspect receive staging", path, error))?;
    if parent_stat.st_dev != directory_stat.st_dev {
        return Err(ReceiveError::new(
            ErrorCode::PathOutsideRoot,
            format!(
                "receive staging crosses a filesystem boundary: {}",
                path.display()
            ),
        ));
    }
    let entries = fs::read_dir(fd_directory_path(&directory))
        .map_err(|error| io_file_error("read receive staging", path, &error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io_file_error("read receive staging", path, &error))?;
        let entry_name = entry.file_name();
        let entry_path = path.join(&entry_name);
        let metadata = fstatat(
            &directory,
            entry_name.as_os_str(),
            AtFlags::AT_SYMLINK_NOFOLLOW,
        )
        .map_err(|error| nix_file_error("inspect receive staging entry", &entry_path, error))?;
        let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
        if kind == SFlag::S_IFDIR {
            remove_directory_at(&directory, entry_name.as_os_str(), &entry_path)?;
        } else {
            unlinkat(
                &directory,
                entry_name.as_os_str(),
                UnlinkatFlags::NoRemoveDir,
            )
            .map_err(|error| nix_file_error("remove receive staging entry", &entry_path, error))?;
        }
    }
    let current = fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)
        .map_err(|error| nix_file_error("reinspect receive staging", path, error))?;
    if current.st_dev != directory_stat.st_dev || current.st_ino != directory_stat.st_ino {
        return Err(ReceiveError::new(
            ErrorCode::SourceChanged,
            format!("receive staging changed during cleanup: {}", path.display()),
        ));
    }
    sync_fd(&directory, "sync receive staging cleanup", path)?;
    unlinkat(parent, name, UnlinkatFlags::RemoveDir)
        .map_err(|error| nix_file_error("remove receive staging", path, error))?;
    sync_fd(parent, "sync receive staging parent", path)
}

fn fd_directory_path(directory: &OwnedFd) -> PathBuf {
    #[cfg(target_os = "linux")]
    let root = "/proc/self/fd";
    #[cfg(not(target_os = "linux"))]
    let root = "/dev/fd";
    Path::new(root).join(directory.as_raw_fd().to_string())
}

fn sync_fd(directory: &OwnedFd, operation: &str, path: &Path) -> Result<(), ReceiveError> {
    fsync(directory).map_err(|error| nix_file_error(operation, path, error))
}

fn nix_path_error(operation: &str, path: &Path, error: Errno) -> ReceiveError {
    let mut mapped = nix_file_error(operation, path, error);
    if matches!(error, Errno::ELOOP | Errno::ENOTDIR) {
        mapped.code = ErrorCode::SymlinkNotAllowed;
    }
    mapped
}

fn nix_file_error(operation: &str, path: &Path, error: Errno) -> ReceiveError {
    io_file_error(operation, path, &io::Error::from_raw_os_error(error as i32))
}

fn io_file_error(operation: &str, path: &Path, error: &io::Error) -> ReceiveError {
    let code = match error.raw_os_error() {
        Some(nix::libc::ENOSPC | nix::libc::EDQUOT) => ErrorCode::DiskFull,
        Some(nix::libc::ELOOP) => ErrorCode::SymlinkNotAllowed,
        Some(nix::libc::EISDIR) => ErrorCode::UnsupportedFileType,
        _ if error.kind() == io::ErrorKind::PermissionDenied => ErrorCode::PathNotWritable,
        _ => ErrorCode::IntegrityError,
    };
    ReceiveError::new(
        code,
        format!("{operation} failed for {}: {error}", path.display()),
    )
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use modelship_core::v1::domain::{ModelSource, TransferId};
    use tempfile::TempDir;

    use super::*;

    fn storage(root: &TempDir) -> CanonicalPath {
        CanonicalPath::new(root.path()).unwrap()
    }

    fn transfer_file(path: &str, size: u64) -> TransferFileRecord {
        TransferFileRecord {
            transfer_id: TransferId::new(),
            file_index: 0,
            relative_path: path.to_owned(),
            size_bytes: size,
            sha256: format!("{:064x}", 1),
            durable_offset: 0,
            last_chunk_offset: None,
            last_chunk_length: None,
            last_chunk_sha256: None,
            completed: false,
        }
    }

    fn origin() -> RemoteOrigin {
        RemoteOrigin {
            source: ModelSource::Local,
            name: "fixture".to_owned(),
            resolved_revision: Some("sha256:fixture".to_owned()),
            source_peer_id: None,
            description: "receive origin fixture".to_owned(),
        }
    }

    #[test]
    fn receive_origin_is_durable_idempotent_and_preserved_by_fresh_reset() {
        let root = TempDir::new().unwrap();
        let storage = storage(&root);
        let expected = origin();

        persist_receive_origin(&storage, "receive-test", Some(expected.clone())).unwrap();
        persist_receive_origin(&storage, "receive-test", Some(expected.clone())).unwrap();
        assert_eq!(
            read_receive_origin(&storage, "receive-test").unwrap(),
            Some(expected.clone())
        );

        let snapshot = ensure_receive_staging(&storage, "receive-test").unwrap();
        fs::write(snapshot.join("old.bin"), b"old").unwrap();
        reset_receive_staging(&storage, "receive-test").unwrap();
        assert!(!snapshot.join("old.bin").exists());
        assert_eq!(
            read_receive_origin(&storage, "receive-test").unwrap(),
            Some(expected)
        );
    }

    #[test]
    fn receive_origin_replay_rejects_changed_or_symlinked_declarations() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let storage = storage(&root);
        persist_receive_origin(&storage, "receive-test", None).unwrap();

        let error = persist_receive_origin(&storage, "receive-test", Some(origin())).unwrap_err();
        assert_eq!(error.code, ErrorCode::StateConflict);

        let declaration = root
            .path()
            .join(".modelship-staging-v1/receive-test/modelship/origin.json");
        fs::remove_file(&declaration).unwrap();
        symlink(outside.path().join("origin.json"), &declaration).unwrap();
        let error = read_receive_origin(&storage, "receive-test").unwrap_err();
        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
    }

    #[tokio::test]
    async fn receive_writer_syncs_and_replays_durable_ranges() {
        let root = TempDir::new().unwrap();
        let storage = storage(&root);
        reset_receive_staging(&storage, "receive-test").unwrap();
        let mut file = transfer_file("weights/model.bin", 7);
        let mut writer = open_chunk_writer(&storage, "receive-test", &file, 0, 7).unwrap();
        writer.write_buffer(b"payload".to_vec()).await.unwrap();
        let digest = writer.finish().await.unwrap();
        assert_eq!(
            digest,
            "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"
        );
        file.durable_offset = 7;
        file.last_chunk_offset = Some(0);
        file.last_chunk_length = Some(7);
        file.last_chunk_sha256 = Some(digest.clone());
        file.completed = true;
        assert_eq!(
            hash_durable_range(&storage, "receive-test", &file, 0, 7).unwrap(),
            digest
        );
        assert_eq!(
            recover_receive_file(&storage, "receive-test", &file).unwrap(),
            RecoveryOutcome::Preserved
        );
    }

    #[test]
    fn receive_recovery_truncates_unconfirmed_tail_and_resets_corrupt_checkpoint() {
        let root = TempDir::new().unwrap();
        let storage = storage(&root);
        let snapshot = reset_receive_staging(&storage, "receive-test").unwrap();
        fs::create_dir_all(snapshot.join("weights")).unwrap();
        fs::write(snapshot.join("weights/model.bin"), b"payload-tail").unwrap();
        let mut file = transfer_file("weights/model.bin", 12);
        file.durable_offset = 7;
        file.last_chunk_offset = Some(0);
        file.last_chunk_length = Some(7);
        file.last_chunk_sha256 =
            Some("239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5".to_owned());
        assert_eq!(
            recover_receive_file(&storage, "receive-test", &file).unwrap(),
            RecoveryOutcome::Preserved
        );
        assert_eq!(
            fs::metadata(snapshot.join("weights/model.bin"))
                .unwrap()
                .len(),
            7
        );
        file.last_chunk_sha256 = Some(format!("{:064x}", 0));
        assert_eq!(
            recover_receive_file(&storage, "receive-test", &file).unwrap(),
            RecoveryOutcome::ResetRequired
        );
        assert_eq!(
            fs::metadata(snapshot.join("weights/model.bin"))
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn receive_paths_reject_symlinked_parents_and_special_leafs() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let storage = storage(&root);
        let snapshot = reset_receive_staging(&storage, "receive-test").unwrap();
        symlink(outside.path(), snapshot.join("weights")).unwrap();
        let file = transfer_file("weights/model.bin", 1);
        let error = open_chunk_writer(&storage, "receive-test", &file, 0, 1).unwrap_err();
        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);

        fs::remove_file(snapshot.join("weights")).unwrap();
        fs::create_dir(snapshot.join("weights")).unwrap();
        fs::create_dir(snapshot.join("weights/model.bin")).unwrap();
        let error = open_chunk_writer(&storage, "receive-test", &file, 0, 1).unwrap_err();
        assert_eq!(error.code, ErrorCode::UnsupportedFileType);
    }

    #[test]
    fn fresh_receive_reset_never_follows_staging_symlinks() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let storage = storage(&root);
        let snapshot = reset_receive_staging(&storage, "receive-test").unwrap();
        fs::write(snapshot.join("old.bin"), b"old").unwrap();
        let modelship = snapshot.parent().unwrap();
        fs::remove_dir_all(modelship).unwrap();
        symlink(outside.path(), modelship).unwrap();

        let error = reset_receive_staging(&storage, "receive-test").unwrap_err();

        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
        assert!(outside.path().read_dir().unwrap().next().is_none());
    }
}
