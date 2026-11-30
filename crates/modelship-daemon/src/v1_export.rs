use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use md5::Md5;
use modelship_core::v1::domain::{ContentDigest, ErrorCode, Ownership};
use modelship_core::v1::pull::{ChecksumKind, ManifestFile};
use modelship_core::v1::registry::{ExportRecord, Registry, RegistryError};
use modelship_core::v1::remote_manifest::{ContentDigestBuilder, RemoteManifestFile};
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat};
use nix::sys::stat::{Mode, SFlag, fstat, fstatat, mkdirat};
use nix::unistd::{UnlinkatFlags, fsync, unlinkat};
use sha2::{Digest as _, Sha256};
use tokio::sync::Mutex;

use crate::v1_commit::FileStamp;

const EXPORT_BATCH_SIZE: usize = 256;
const COPY_BUFFER_SIZE: usize = 256 * 1024;

#[derive(Clone)]
pub(crate) struct ExportCancellation {
    server: Arc<AtomicBool>,
    operation: Arc<AtomicBool>,
}

impl ExportCancellation {
    pub(crate) fn new(server: Arc<AtomicBool>, operation: Arc<AtomicBool>) -> Self {
        Self { server, operation }
    }

    fn requested(&self) -> bool {
        self.server.load(Ordering::Acquire) || self.operation.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub(crate) struct ExportPrepareError {
    pub code: ErrorCode,
    pub message: String,
    pub canceled: bool,
}

impl ExportPrepareError {
    fn registry(error: &RegistryError) -> Self {
        Self {
            code: if matches!(error, RegistryError::LocalContentChanged(_)) {
                ErrorCode::SourceChanged
            } else {
                error.code()
            },
            message: error.to_string(),
            canceled: false,
        }
    }

    fn canceled() -> Self {
        Self {
            code: ErrorCode::StateConflict,
            message: "export preparation was interrupted".to_owned(),
            canceled: true,
        }
    }
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn prepare_export(
    registry: &Arc<Mutex<Registry>>,
    home: &Path,
    export: &ExportRecord,
    hash: &crate::v1_remote::hash_pool::HashJobPermit,
    canceled: ExportCancellation,
    lease_expires_at: &str,
    changed_at: &str,
) -> Result<(), ExportPrepareError> {
    let (model, external_root) = {
        let mut registry = registry.lock().await;
        let model = registry
            .model(&export.source_model_id)
            .map_err(|error| ExportPrepareError::registry(&error))?;
        registry
            .reset_export_preparation(&export.export_id, export.preparation_generation, changed_at)
            .map_err(|error| ExportPrepareError::registry(&error))?;
        let external_root = if model.ownership == Ownership::External {
            let root = export
                .staging_root
                .as_ref()
                .ok_or_else(|| ExportPrepareError {
                    code: ErrorCode::InternalError,
                    message: "external export is missing its staging root".to_owned(),
                    canceled: false,
                })?;
            let key = export
                .staging_key
                .as_deref()
                .ok_or_else(|| ExportPrepareError {
                    code: ErrorCode::InternalError,
                    message: "external export is missing its staging key".to_owned(),
                    canceled: false,
                })?;
            Some(
                root.as_path()
                    .join(".modelship-staging-v1")
                    .join(key)
                    .join("export"),
            )
        } else {
            None
        };
        (model, external_root)
    };

    if canceled.requested() {
        return Err(ExportPrepareError::canceled());
    }
    let source_root = model.final_path.as_path().to_path_buf();
    if let Some(destination) = external_root.as_ref() {
        let destination = destination.clone();
        hash.spawn_blocking(move || reset_export_staging(&destination))
            .await
            .map_err(|error| worker_join_error("reset export staging", error))??;
    }

    registry
        .lock()
        .await
        .validate_staging_capacity(|claims| crate::v1_storage::check_capacity(home, claims))
        .map_err(|error| ExportPrepareError::registry(&error))?;

    let mut after_path = None;
    let mut next_index = 0_u64;
    loop {
        if canceled.requested() {
            return Err(ExportPrepareError::canceled());
        }
        let page = registry
            .lock()
            .await
            .model_file_page(&model.model_id, after_path.as_deref(), EXPORT_BATCH_SIZE)
            .map_err(|error| ExportPrepareError::registry(&error))?;
        if page.items.is_empty() {
            if next_index == 0 {
                return Err(ExportPrepareError {
                    code: ErrorCode::IntegrityError,
                    message: "export source has an empty manifest".to_owned(),
                    canceled: false,
                });
            }
            break;
        }
        let batch_last = page
            .items
            .last()
            .expect("non-empty page has a last item")
            .relative_path
            .clone();
        let source = source_root.clone();
        let destination = external_root.clone();
        let files = page.items;
        let worker_canceled = canceled.clone();
        let hashed = hash
            .spawn_blocking(move || {
                hash_export_batch(
                    &source,
                    destination.as_deref(),
                    next_index,
                    &files,
                    &worker_canceled,
                )
            })
            .await
            .map_err(|error| worker_join_error("hash export files", error))??;
        next_index = next_index
            .checked_add(u64::try_from(hashed.len()).expect("bounded batch fits u64"))
            .ok_or_else(|| ExportPrepareError {
                code: ErrorCode::IntegrityError,
                message: "export file count overflow".to_owned(),
                canceled: false,
            })?;
        registry
            .lock()
            .await
            .append_export_files(
                &export.export_id,
                export.preparation_generation,
                &hashed,
                changed_at,
            )
            .map_err(|error| ExportPrepareError::registry(&error))?;
        after_path = Some(batch_last);
        if !page.has_more {
            break;
        }
    }

    let source = source_root.clone();
    let expected_count = next_index;
    let worker_canceled = canceled.clone();
    hash.spawn_blocking(move || validate_tree(&source, expected_count, true, &worker_canceled))
        .await
        .map_err(|error| worker_join_error("validate export source", error))??;

    let verified_external_digest = if let Some(destination) = external_root.as_ref() {
        let digest = verify_external_source(
            registry,
            &model.model_id,
            &source_root,
            export.content_digest.as_ref(),
            canceled.clone(),
            hash,
        )
        .await?;
        let destination = destination.clone();
        let worker_canceled = canceled.clone();
        hash.spawn_blocking(move || {
            validate_tree(&destination, expected_count, false, &worker_canceled)?;
            sync_directory(&destination)
        })
        .await
        .map_err(|error| worker_join_error("validate export staging", error))??;
        Some(digest)
    } else {
        None
    };

    if canceled.requested() {
        return Err(ExportPrepareError::canceled());
    }
    registry
        .lock()
        .await
        .seal_export(
            &export.export_id,
            export.preparation_generation,
            verified_external_digest
                .as_ref()
                .or(export.content_digest.as_ref()),
            lease_expires_at,
            changed_at,
        )
        .map_err(|error| ExportPrepareError::registry(&error))?;
    Ok(())
}

pub(crate) async fn cleanup_export_staging(
    export: &ExportRecord,
) -> Result<(), ExportPrepareError> {
    let (Some(staging_root), Some(staging_key)) =
        (export.staging_root.as_ref(), export.staging_key.as_deref())
    else {
        if export.staging_root.is_none() && export.staging_key.is_none() {
            return Ok(());
        }
        return Err(ExportPrepareError {
            code: ErrorCode::InternalError,
            message: "export has an incomplete persistent staging location".to_owned(),
            canceled: false,
        });
    };
    let path = staging_root
        .as_path()
        .join(".modelship-staging-v1")
        .join(staging_key)
        .join("export");
    tokio::task::spawn_blocking(move || remove_export_staging(&path))
        .await
        .map_err(|error| worker_join_error("clean export staging", error))?
}

async fn verify_external_source(
    registry: &Arc<Mutex<Registry>>,
    model_id: &modelship_core::v1::domain::ModelId,
    source_root: &Path,
    expected_digest: Option<&ContentDigest>,
    canceled: ExportCancellation,
    hash: &crate::v1_remote::hash_pool::HashJobPermit,
) -> Result<ContentDigest, ExportPrepareError> {
    let mut after_path = None;
    let mut next_index = 0_u64;
    let mut total_size = 0_u64;
    let mut builder = ContentDigestBuilder::new();
    loop {
        if canceled.requested() {
            return Err(ExportPrepareError::canceled());
        }
        let page = registry
            .lock()
            .await
            .model_file_page(model_id, after_path.as_deref(), EXPORT_BATCH_SIZE)
            .map_err(|error| ExportPrepareError::registry(&error))?;
        if page.items.is_empty() {
            break;
        }
        let last = page
            .items
            .last()
            .expect("non-empty page has a last item")
            .relative_path
            .clone();
        let source = source_root.to_path_buf();
        let files = page.items;
        let worker_canceled = canceled.clone();
        let hashed = hash
            .spawn_blocking(move || {
                hash_export_batch(&source, None, next_index, &files, &worker_canceled)
            })
            .await
            .map_err(|error| worker_join_error("revalidate external export source", error))??;
        for file in hashed {
            total_size =
                total_size
                    .checked_add(file.size_bytes)
                    .ok_or_else(|| ExportPrepareError {
                        code: ErrorCode::SourceChanged,
                        message: "external export size overflowed during revalidation".to_owned(),
                        canceled: false,
                    })?;
            builder.push(&file).map_err(|error| ExportPrepareError {
                code: ErrorCode::SourceChanged,
                message: error.to_string(),
                canceled: false,
            })?;
            next_index = next_index
                .checked_add(1)
                .ok_or_else(|| ExportPrepareError {
                    code: ErrorCode::SourceChanged,
                    message: "external export file count overflowed during revalidation".to_owned(),
                    canceled: false,
                })?;
        }
        after_path = Some(last);
        if !page.has_more {
            break;
        }
    }
    builder
        .finish(next_index, total_size, expected_digest)
        .map_err(|error| ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: error.to_string(),
            canceled: false,
        })
}

fn hash_export_batch(
    source_root: &Path,
    destination_root: Option<&Path>,
    first_index: u64,
    files: &[ManifestFile],
    canceled: &ExportCancellation,
) -> Result<Vec<RemoteManifestFile>, ExportPrepareError> {
    let mut result = Vec::with_capacity(files.len());
    for (offset, file) in files.iter().enumerate() {
        if canceled.requested() {
            return Err(ExportPrepareError::canceled());
        }
        let (size, sha256, md5) = hash_one_file(source_root, destination_root, file, canceled)?;
        validate_expected_file(file, size, &sha256, &md5)?;
        result.push(RemoteManifestFile {
            file_index: first_index
                .checked_add(u64::try_from(offset).expect("bounded batch offset fits u64"))
                .ok_or_else(|| ExportPrepareError {
                    code: ErrorCode::IntegrityError,
                    message: "export file index overflow".to_owned(),
                    canceled: false,
                })?,
            relative_path: file.relative_path.clone(),
            size_bytes: size,
            sha256,
        });
    }
    Ok(result)
}

fn hash_one_file(
    source_root: &Path,
    destination_root: Option<&Path>,
    manifest: &ManifestFile,
    canceled: &ExportCancellation,
) -> Result<(u64, String, String), ExportPrepareError> {
    let relative = safe_relative_path(&manifest.relative_path)?;
    let source_path = source_root.join(relative);
    let mut source = open_source_file(source_root, relative)?;
    let before = source
        .metadata()
        .map_err(|error| file_error("inspect export source", &source_path, error))?;
    if !before.is_file() {
        return Err(ExportPrepareError {
            code: ErrorCode::UnsupportedFileType,
            message: format!(
                "export source is not a regular file: {}",
                source_path.display()
            ),
            canceled: false,
        });
    }

    if manifest.size_bytes != Some(before.len()) {
        return Err(ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: format!("export source size changed: {}", source_path.display()),
            canceled: false,
        });
    }
    let mut destination = destination_root
        .map(|root| open_destination(root, relative))
        .transpose()?;
    let result = hash_file_contents(
        &mut source,
        destination.as_mut(),
        &source_path,
        before.len(),
        canceled,
    )?;
    let size = result.0;
    let after = source
        .metadata()
        .map_err(|error| file_error("reinspect export source", &source_path, error))?;
    if FileStamp::from_metadata(&before) != FileStamp::from_metadata(&after) || before.len() != size
    {
        return Err(ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: format!(
                "export source changed while being read: {}",
                source_path.display()
            ),
            canceled: false,
        });
    }
    if let Some((file, path, parent)) = destination {
        file.sync_all()
            .map_err(|error| file_error("sync export staging", &path, error))?;
        sync_fd(&parent, "sync export staging directory", &path)?;
    }
    Ok(result)
}

fn hash_file_contents(
    source: &mut File,
    mut destination: Option<&mut (File, PathBuf, OwnedFd)>,
    source_path: &Path,
    expected_size: u64,
    canceled: &ExportCancellation,
) -> Result<(u64, String, String), ExportPrepareError> {
    let mut digest = Sha256::new();
    let mut md5 = Md5::new();
    let mut size = 0_u64;
    let mut buffer = vec![0_u8; COPY_BUFFER_SIZE];
    let test_chunk_delay = std::env::var("MODELSHIP_V1_TEST_EXPORT_CHUNK_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(std::time::Duration::from_millis);
    let test_write_limit = std::env::var_os("MODELSHIP_V1_TEST_TRANSFER_SPACE_DIR")
        .and_then(|root| {
            fs::read_to_string(PathBuf::from(root).join("copy.enospc-after-bytes")).ok()
        })
        .and_then(|value| value.trim().parse::<u64>().ok());
    loop {
        if canceled.requested() {
            return Err(ExportPrepareError::canceled());
        }
        let count = source
            .read(&mut buffer)
            .map_err(|error| file_error("read export source", source_path, error))?;
        if count == 0 {
            break;
        }
        if size
            .checked_add(u64::try_from(count).expect("bounded buffer fits u64"))
            .is_none_or(|end| end > expected_size)
        {
            return Err(ExportPrepareError {
                code: ErrorCode::SourceChanged,
                message: format!(
                    "export source grew while reading: {}",
                    source_path.display()
                ),
                canceled: false,
            });
        }
        digest.update(&buffer[..count]);
        md5.update(&buffer[..count]);
        if let Some((file, path, _parent)) = destination.as_deref_mut() {
            if test_write_limit.is_some_and(|limit| size >= limit) {
                return Err(file_error(
                    "write export staging",
                    path,
                    io::Error::from_raw_os_error(nix::libc::ENOSPC),
                ));
            }
            file.write_all(&buffer[..count])
                .map_err(|error| file_error("write export staging", path, error))?;
        }
        if let Some(delay) = test_chunk_delay {
            std::thread::sleep(delay);
        }
        size = size
            .checked_add(u64::try_from(count).expect("buffer length fits u64"))
            .ok_or_else(|| ExportPrepareError {
                code: ErrorCode::SourceChanged,
                message: format!("export source size overflow: {}", source_path.display()),
                canceled: false,
            })?;
    }
    Ok((
        size,
        format!("{:x}", digest.finalize()),
        format!("{:x}", md5.finalize()),
    ))
}

fn validate_expected_file(
    manifest: &ManifestFile,
    size: u64,
    sha256: &str,
    md5: &str,
) -> Result<(), ExportPrepareError> {
    let checksum_matches = match manifest.checksum_kind {
        ChecksumKind::Sha256 => manifest.checksum_value.as_deref() == Some(sha256),
        ChecksumKind::Md5 => manifest.checksum_value.as_deref() == Some(md5),
        ChecksumKind::None => manifest.checksum_value.is_none(),
    };
    if manifest.size_bytes != Some(size) || !checksum_matches {
        return Err(ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: format!("export source no longer matches {}", manifest.relative_path),
            canceled: false,
        });
    }
    Ok(())
}

pub(crate) fn open_export_file(
    root: &Path,
    relative_path: &str,
    expected_size: u64,
    offset: u64,
) -> Result<File, ExportPrepareError> {
    let relative = safe_relative_path(relative_path)?;
    let path = root.join(relative);
    let mut file = open_source_file(root, relative)?;
    let metadata = file
        .metadata()
        .map_err(|error| file_error("inspect export file", &path, error))?;
    if !metadata.is_file() || metadata.len() != expected_size {
        return Err(ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: format!("export file size changed: {}", path.display()),
            canceled: false,
        });
    }
    file.seek(SeekFrom::Start(offset))
        .map_err(|error| file_error("seek export file", &path, error))?;
    Ok(file)
}

pub(crate) fn hash_export_file_range(
    root: &Path,
    relative_path: &str,
    expected_size: u64,
    offset: u64,
    length: u64,
) -> Result<String, ExportPrepareError> {
    if length == 0
        || offset
            .checked_add(length)
            .is_none_or(|end| end > expected_size)
    {
        return Err(ExportPrepareError {
            code: ErrorCode::InvalidArgument,
            message: "export range is outside the declared file".to_owned(),
            canceled: false,
        });
    }
    let mut file = open_export_file(root, relative_path, expected_size, offset)?;
    let path = root.join(safe_relative_path(relative_path)?);
    let mut remaining = length;
    let mut buffer = vec![0_u8; COPY_BUFFER_SIZE];
    let mut digest = Sha256::new();
    while remaining > 0 {
        let count = usize::try_from(remaining.min(COPY_BUFFER_SIZE as u64))
            .expect("bounded export read fits usize");
        file.read_exact(&mut buffer[..count])
            .map_err(|error| file_error("read export range", &path, error))?;
        digest.update(&buffer[..count]);
        remaining -= u64::try_from(count).expect("buffer length fits u64");
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn reset_export_staging(path: &Path) -> Result<(), ExportPrepareError> {
    let (storage_root, staging_key) = export_staging_components(path)?;
    let storage = open_absolute_directory(&storage_root, "open export storage root")?;
    let staging = open_or_create_directory(
        &storage,
        OsStr::new(".modelship-staging-v1"),
        &storage_root.join(".modelship-staging-v1"),
    )?;
    let operation = open_or_create_directory(
        &staging,
        staging_key,
        &storage_root.join(".modelship-staging-v1").join(staging_key),
    )?;
    match fstatat(
        &operation,
        OsStr::new("export"),
        AtFlags::AT_SYMLINK_NOFOLLOW,
    ) {
        Ok(metadata) => {
            let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
            if kind != SFlag::S_IFDIR {
                return Err(ExportPrepareError {
                    code: if kind == SFlag::S_IFLNK {
                        ErrorCode::SymlinkNotAllowed
                    } else {
                        ErrorCode::UnsupportedFileType
                    },
                    message: format!("unsafe export staging path: {}", path.display()),
                    canceled: false,
                });
            }
            remove_directory_at(&operation, OsStr::new("export"), path)?;
        }
        Err(Errno::ENOENT) => {}
        Err(error) => return Err(nix_file_error("inspect export staging", path, error)),
    }
    mkdirat(&operation, OsStr::new("export"), Mode::S_IRWXU)
        .map_err(|error| nix_file_error("create export staging", path, error))?;
    let export = open_directory_at(&operation, OsStr::new("export"), path)?;
    sync_fd(&export, "sync export staging", path)?;
    sync_fd(&operation, "sync export staging parent", path)
}

fn remove_export_staging(path: &Path) -> Result<(), ExportPrepareError> {
    let (storage_root, staging_key) = export_staging_components(path)?;
    let storage = open_absolute_directory(&storage_root, "open export storage root")?;
    let staging_path = storage_root.join(".modelship-staging-v1");
    let Some(staging) =
        open_existing_directory(&storage, OsStr::new(".modelship-staging-v1"), &staging_path)?
    else {
        return Ok(());
    };
    let operation_path = staging_path.join(staging_key);
    match fstatat(&staging, staging_key, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(_) => remove_directory_at(&staging, staging_key, &operation_path),
        Err(Errno::ENOENT) => Ok(()),
        Err(error) => Err(nix_file_error(
            "inspect export staging operation",
            &operation_path,
            error,
        )),
    }
}

fn export_staging_components(path: &Path) -> Result<(PathBuf, &OsStr), ExportPrepareError> {
    let Some(operation) = path.parent() else {
        return Err(invalid_staging_path(path));
    };
    let Some(staging) = operation.parent() else {
        return Err(invalid_staging_path(path));
    };
    let Some(storage_root) = staging.parent() else {
        return Err(invalid_staging_path(path));
    };
    let Some(staging_key) = operation.file_name() else {
        return Err(invalid_staging_path(path));
    };
    if !path.is_absolute()
        || path.file_name() != Some(OsStr::new("export"))
        || staging.file_name() != Some(OsStr::new(".modelship-staging-v1"))
        || staging_key.is_empty()
        || matches!(staging_key.to_str(), Some("." | ".."))
        || !storage_root
            .components()
            .all(|component| matches!(component, Component::RootDir | Component::Normal(_)))
    {
        return Err(invalid_staging_path(path));
    }
    Ok((storage_root.to_path_buf(), staging_key))
}

fn invalid_staging_path(path: &Path) -> ExportPrepareError {
    ExportPrepareError {
        code: ErrorCode::PathOutsideRoot,
        message: format!("invalid export staging path: {}", path.display()),
        canceled: false,
    }
}

fn open_absolute_directory(path: &Path, operation: &str) -> Result<OwnedFd, ExportPrepareError> {
    if !path.is_absolute() {
        return Err(ExportPrepareError {
            code: ErrorCode::PathOutsideRoot,
            message: format!("export directory is not absolute: {}", path.display()),
            canceled: false,
        });
    }
    let flags = directory_flags();
    let mut directory = open(Path::new("/"), flags, Mode::empty())
        .map_err(|error| nix_file_error(operation, Path::new("/"), error))?;
    let mut current = PathBuf::from("/");
    for component in path.components() {
        match component {
            Component::RootDir => {}
            Component::Normal(name) => {
                current.push(name);
                directory = openat(&directory, name, flags, Mode::empty())
                    .map_err(|error| nix_directory_error(operation, &current, error))?;
            }
            _ => {
                return Err(ExportPrepareError {
                    code: ErrorCode::PathOutsideRoot,
                    message: format!("unsafe export directory: {}", path.display()),
                    canceled: false,
                });
            }
        }
    }
    Ok(directory)
}

fn open_or_create_directory(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
) -> Result<OwnedFd, ExportPrepareError> {
    match mkdirat(parent, name, Mode::S_IRWXU) {
        Ok(()) | Err(Errno::EEXIST) => {}
        Err(error) => return Err(nix_file_error("create export directory", path, error)),
    }
    open_directory_at(parent, name, path)
}

fn open_existing_directory(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
) -> Result<Option<OwnedFd>, ExportPrepareError> {
    match openat(parent, name, directory_flags(), Mode::empty()) {
        Ok(directory) => Ok(Some(directory)),
        Err(Errno::ENOENT) => Ok(None),
        Err(error) => Err(nix_directory_error("open export directory", path, error)),
    }
}

fn open_directory_at(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
) -> Result<OwnedFd, ExportPrepareError> {
    openat(parent, name, directory_flags(), Mode::empty())
        .map_err(|error| nix_directory_error("open export directory", path, error))
}

fn directory_flags() -> OFlag {
    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
}

fn remove_directory_at(
    parent: &OwnedFd,
    name: &OsStr,
    path: &Path,
) -> Result<(), ExportPrepareError> {
    let directory = open_directory_at(parent, name, path)?;
    let parent_stat = fstat(parent)
        .map_err(|error| nix_file_error("inspect export staging parent", path, error))?;
    let directory_stat = fstat(&directory)
        .map_err(|error| nix_file_error("inspect export staging directory", path, error))?;
    if parent_stat.st_dev != directory_stat.st_dev {
        return Err(ExportPrepareError {
            code: ErrorCode::PathOutsideRoot,
            message: format!(
                "export staging crosses a filesystem boundary: {}",
                path.display()
            ),
            canceled: false,
        });
    }
    let entries = fs::read_dir(fd_directory_path(&directory))
        .map_err(|error| file_error("read export staging directory", path, error))?;
    for entry in entries {
        let entry =
            entry.map_err(|error| file_error("read export staging directory", path, error))?;
        let entry_name = entry.file_name();
        let entry_path = path.join(&entry_name);
        let metadata = fstatat(
            &directory,
            entry_name.as_os_str(),
            AtFlags::AT_SYMLINK_NOFOLLOW,
        )
        .map_err(|error| nix_file_error("inspect export staging entry", &entry_path, error))?;
        let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
        if kind == SFlag::S_IFDIR {
            remove_directory_at(&directory, entry_name.as_os_str(), &entry_path)?;
        } else {
            unlinkat(
                &directory,
                entry_name.as_os_str(),
                UnlinkatFlags::NoRemoveDir,
            )
            .map_err(|error| nix_file_error("remove export staging entry", &entry_path, error))?;
        }
    }
    let current = fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)
        .map_err(|error| nix_file_error("reinspect export staging directory", path, error))?;
    if current.st_dev != directory_stat.st_dev || current.st_ino != directory_stat.st_ino {
        return Err(ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: format!("export staging changed during cleanup: {}", path.display()),
            canceled: false,
        });
    }
    sync_fd(&directory, "sync export staging cleanup", path)?;
    unlinkat(parent, name, UnlinkatFlags::RemoveDir)
        .map_err(|error| nix_file_error("remove export staging directory", path, error))?;
    sync_fd(parent, "sync export staging parent", path)?;
    Ok(())
}

fn fd_directory_path(directory: &OwnedFd) -> PathBuf {
    #[cfg(target_os = "linux")]
    let root = "/proc/self/fd";
    #[cfg(not(target_os = "linux"))]
    let root = "/dev/fd";
    Path::new(root).join(directory.as_raw_fd().to_string())
}

fn open_export_staging(root: &Path) -> Result<OwnedFd, ExportPrepareError> {
    let (storage_root, staging_key) = export_staging_components(root)?;
    let storage = open_absolute_directory(&storage_root, "open export storage root")?;
    let staging_path = storage_root.join(".modelship-staging-v1");
    let staging = open_directory_at(&storage, OsStr::new(".modelship-staging-v1"), &staging_path)?;
    let operation_path = staging_path.join(staging_key);
    let operation = open_directory_at(&staging, staging_key, &operation_path)?;
    open_directory_at(&operation, OsStr::new("export"), root)
}

fn open_destination(
    root: &Path,
    relative: &Path,
) -> Result<(File, PathBuf, OwnedFd), ExportPrepareError> {
    let mut parent = open_export_staging(root)?;
    let mut parent_path = root.to_path_buf();
    let path = root.join(relative);
    let relative_parent = relative.parent().unwrap_or_else(|| Path::new(""));
    for component in relative_parent.components() {
        let Component::Normal(name) = component else {
            return Err(ExportPrepareError {
                code: ErrorCode::PathOutsideRoot,
                message: format!("unsafe export staging path: {}", path.display()),
                canceled: false,
            });
        };
        parent_path.push(name);
        parent = open_or_create_directory(&parent, name, &parent_path)?;
    }
    let name = relative.file_name().ok_or_else(|| ExportPrepareError {
        code: ErrorCode::PathOutsideRoot,
        message: format!("export staging file has no name: {}", path.display()),
        canceled: false,
    })?;
    let file = openat(
        &parent,
        name,
        OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::S_IRUSR | Mode::S_IWUSR,
    )
    .map_err(|error| nix_file_error("create export staging file", &path, error))?;
    Ok((File::from(file), path, parent))
}

fn open_source_file(root: &Path, relative: &Path) -> Result<File, ExportPrepareError> {
    let mut parent = open_absolute_directory(root, "open export source root")?;
    let mut current = root.to_path_buf();
    let relative_parent = relative.parent().unwrap_or_else(|| Path::new(""));
    for component in relative_parent.components() {
        let Component::Normal(name) = component else {
            return Err(ExportPrepareError {
                code: ErrorCode::PathOutsideRoot,
                message: format!("unsafe export source path: {}", relative.display()),
                canceled: false,
            });
        };
        current.push(name);
        parent = open_directory_at(&parent, name, &current)?;
    }
    let name = relative.file_name().ok_or_else(|| ExportPrepareError {
        code: ErrorCode::PathOutsideRoot,
        message: format!("export source file has no name: {}", relative.display()),
        canceled: false,
    })?;
    let path = root.join(relative);
    let file = openat(
        &parent,
        name,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| nix_directory_error("open export source", &path, error))?;
    Ok(File::from(file))
}

fn safe_relative_path(value: &str) -> Result<&Path, ExportPrepareError> {
    let path = Path::new(value);
    if value.is_empty()
        || value.as_bytes().contains(&0)
        || path.is_absolute()
        || !path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(ExportPrepareError {
            code: ErrorCode::PathOutsideRoot,
            message: format!("unsafe export relative path: {value}"),
            canceled: false,
        });
    }
    Ok(path)
}

fn validate_tree(
    root: &Path,
    expected_files: u64,
    exclude_root_control_directories: bool,
    canceled: &ExportCancellation,
) -> Result<(), ExportPrepareError> {
    let control_root = exclude_root_control_directories.then_some(root);
    let actual = count_tree_files(root, control_root, canceled)?;
    if actual != expected_files {
        return Err(ExportPrepareError {
            code: ErrorCode::SourceChanged,
            message: format!(
                "export source file count changed: expected {expected_files}, found {actual}"
            ),
            canceled: false,
        });
    }
    Ok(())
}

fn count_tree_files(
    path: &Path,
    control_root: Option<&Path>,
    canceled: &ExportCancellation,
) -> Result<u64, ExportPrepareError> {
    let directory = open_absolute_directory(path, "open export tree")?;
    count_tree_files_at(&directory, path, control_root == Some(path), canceled)
}

fn count_tree_files_at(
    directory: &OwnedFd,
    path: &Path,
    exclude_control_directories: bool,
    canceled: &ExportCancellation,
) -> Result<u64, ExportPrepareError> {
    let mut count = 0_u64;
    let entries = fs::read_dir(fd_directory_path(directory))
        .map_err(|error| file_error("read export directory", path, error))?;
    for entry in entries {
        if canceled.requested() {
            return Err(ExportPrepareError::canceled());
        }
        let entry = entry.map_err(|error| file_error("read export directory", path, error))?;
        let entry_path = entry.path();
        let name = entry.file_name();
        let metadata = fstatat(directory, name.as_os_str(), AtFlags::AT_SYMLINK_NOFOLLOW)
            .map_err(|error| nix_file_error("inspect export entry", &entry_path, error))?;
        let kind = SFlag::from_bits_truncate(metadata.st_mode) & SFlag::S_IFMT;
        if kind == SFlag::S_IFLNK {
            return Err(ExportPrepareError {
                code: ErrorCode::SymlinkNotAllowed,
                message: format!(
                    "symbolic links are not allowed in exports: {}",
                    entry_path.display()
                ),
                canceled: false,
            });
        }
        if kind == SFlag::S_IFDIR {
            if exclude_control_directories && modelship_control_directory(&entry_path) {
                continue;
            }
            let child = open_directory_at(directory, name.as_os_str(), &entry_path)?;
            count = count
                .checked_add(count_tree_files_at(&child, &entry_path, false, canceled)?)
                .ok_or_else(|| ExportPrepareError {
                    code: ErrorCode::IntegrityError,
                    message: "export file count overflow".to_owned(),
                    canceled: false,
                })?;
        } else if kind == SFlag::S_IFREG {
            count = count.checked_add(1).ok_or_else(|| ExportPrepareError {
                code: ErrorCode::IntegrityError,
                message: "export file count overflow".to_owned(),
                canceled: false,
            })?;
        } else {
            return Err(ExportPrepareError {
                code: ErrorCode::UnsupportedFileType,
                message: format!("unsupported export entry: {}", entry_path.display()),
                canceled: false,
            });
        }
    }
    Ok(count)
}

fn modelship_control_directory(path: &Path) -> bool {
    matches!(
        path.file_name().and_then(|name| name.to_str()),
        Some(
            ".modelship-staging"
                | ".modelship-journal"
                | ".modelship-staging-v1"
                | ".modelship-journal-v1"
        )
    )
}

fn sync_directory(path: &Path) -> Result<(), ExportPrepareError> {
    let directory = open_absolute_directory(path, "open export directory for sync")?;
    sync_fd(&directory, "sync export directory", path)
}

fn sync_fd(directory: &OwnedFd, operation: &str, path: &Path) -> Result<(), ExportPrepareError> {
    fsync(directory).map_err(|error| nix_file_error(operation, path, error))
}

#[allow(clippy::needless_pass_by_value)]
fn file_error(operation: &str, path: &Path, error: io::Error) -> ExportPrepareError {
    let code = match error.raw_os_error() {
        Some(nix::libc::ENOSPC) => ErrorCode::DiskFull,
        Some(nix::libc::ELOOP) => ErrorCode::SymlinkNotAllowed,
        _ if error.kind() == io::ErrorKind::NotFound => ErrorCode::SourceChanged,
        _ if error.kind() == io::ErrorKind::PermissionDenied => ErrorCode::PathNotWritable,
        _ => ErrorCode::IntegrityError,
    };
    ExportPrepareError {
        code,
        message: format!("{operation} failed for {}: {error}", path.display()),
        canceled: false,
    }
}

fn nix_file_error(operation: &str, path: &Path, error: Errno) -> ExportPrepareError {
    file_error(operation, path, io::Error::from_raw_os_error(error as i32))
}

fn nix_directory_error(operation: &str, path: &Path, error: Errno) -> ExportPrepareError {
    let mut mapped = nix_file_error(operation, path, error);
    if matches!(error, Errno::ELOOP | Errno::ENOTDIR) {
        mapped.code = ErrorCode::SymlinkNotAllowed;
    }
    mapped
}

#[allow(clippy::needless_pass_by_value)]
fn worker_join_error(operation: &str, error: tokio::task::JoinError) -> ExportPrepareError {
    ExportPrepareError {
        code: ErrorCode::WorkerCrashed,
        message: format!("{operation} worker stopped unexpectedly: {error}"),
        canceled: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
    use tempfile::TempDir;

    fn export_staging_path(root: &Path) -> PathBuf {
        root.join(".modelship-staging-v1")
            .join("export-test")
            .join("export")
    }

    #[test]
    fn source_tree_count_excludes_only_root_control_directories() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("model.bin"), b"model").unwrap();
        let staging = root.path().join(".modelship-staging-v1/export/export");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("model.bin"), b"model").unwrap();
        let nested = root.path().join("weights/.modelship-staging-v1");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("visible.bin"), b"visible").unwrap();

        let canceled = ExportCancellation::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        assert_eq!(
            count_tree_files(root.path(), Some(root.path()), &canceled).unwrap(),
            2
        );
        assert_eq!(count_tree_files(root.path(), None, &canceled).unwrap(), 3);
    }

    #[test]
    fn export_staging_reset_rejects_symlinked_control_directory() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        fs::write(outside.path().join("keep"), b"keep").unwrap();
        symlink(outside.path(), root.path().join(".modelship-staging-v1")).unwrap();

        let error = reset_export_staging(&export_staging_path(root.path())).unwrap_err();

        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
        assert_eq!(fs::read(outside.path().join("keep")).unwrap(), b"keep");
    }

    #[test]
    fn export_staging_reset_rejects_symlinked_operation_directory() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let staging = root.path().join(".modelship-staging-v1");
        fs::create_dir(&staging).unwrap();
        fs::write(outside.path().join("keep"), b"keep").unwrap();
        symlink(outside.path(), staging.join("export-test")).unwrap();

        let error = reset_export_staging(&export_staging_path(root.path())).unwrap_err();

        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
        assert_eq!(fs::read(outside.path().join("keep")).unwrap(), b"keep");
    }

    #[test]
    fn export_staging_cleanup_unlinks_nested_symlinks_without_following_them() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let export = export_staging_path(root.path());
        reset_export_staging(&export).unwrap();
        fs::write(outside.path().join("keep"), b"keep").unwrap();
        symlink(outside.path(), export.join("outside")).unwrap();
        fs::write(export.join("payload"), b"payload").unwrap();

        remove_export_staging(&export).unwrap();

        assert!(!export.parent().unwrap().exists());
        assert_eq!(fs::read(outside.path().join("keep")).unwrap(), b"keep");
    }

    #[test]
    fn export_staging_file_creation_rejects_symlinked_parent() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let export = export_staging_path(root.path());
        reset_export_staging(&export).unwrap();
        symlink(outside.path(), export.join("weights")).unwrap();

        let error = open_destination(&export, Path::new("weights/model.bin")).unwrap_err();

        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
        assert!(!outside.path().join("model.bin").exists());
    }

    #[test]
    fn export_source_open_rejects_symlinked_parent() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        fs::write(outside.path().join("model.bin"), b"outside").unwrap();
        symlink(outside.path(), root.path().join("weights")).unwrap();

        let error = open_source_file(root.path(), Path::new("weights/model.bin")).unwrap_err();

        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
    }

    #[test]
    fn export_hashing_promotes_md5_and_missing_checksums_to_sha256() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("payload.bin"), b"payload").unwrap();
        let canceled = ExportCancellation::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let md5_manifest = ManifestFile {
            relative_path: "payload.bin".to_owned(),
            size_bytes: Some(7),
            checksum_kind: ChecksumKind::Md5,
            checksum_value: Some("321c3cf486ed509164edec1e1981fec8".to_owned()),
            source_etag: None,
        };
        let promoted = hash_export_batch(
            root.path(),
            None,
            0,
            std::slice::from_ref(&md5_manifest),
            &canceled,
        )
        .unwrap();
        assert_eq!(
            promoted[0].sha256,
            "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"
        );

        let missing_manifest = ManifestFile {
            checksum_kind: ChecksumKind::None,
            checksum_value: None,
            ..md5_manifest
        };
        assert!(hash_export_batch(root.path(), None, 0, &[missing_manifest], &canceled).is_ok());
    }

    #[test]
    fn export_hashing_rejects_a_changed_md5_source() {
        let root = TempDir::new().unwrap();
        fs::write(root.path().join("payload.bin"), b"payload").unwrap();
        let canceled = ExportCancellation::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let manifest = ManifestFile {
            relative_path: "payload.bin".to_owned(),
            size_bytes: Some(7),
            checksum_kind: ChecksumKind::Md5,
            checksum_value: Some("00000000000000000000000000000000".to_owned()),
            source_etag: None,
        };

        let error = hash_export_batch(root.path(), None, 0, &[manifest], &canceled).unwrap_err();

        assert_eq!(error.code, ErrorCode::SourceChanged);
    }

    #[test]
    fn immutable_export_open_is_fd_relative_and_rejects_symlinked_parents() {
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        fs::write(outside.path().join("model.bin"), b"outside").unwrap();
        symlink(outside.path(), root.path().join("weights")).unwrap();

        let error = open_export_file(root.path(), "weights/model.bin", 7, 0).unwrap_err();

        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
    }
}
