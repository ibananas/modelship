#[path = "v1_sources.rs"]
mod sources;
#[path = "v1_upload_progress.rs"]
mod upload_progress;

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{self, Seek as _, SeekFrom, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use fs2::FileExt;
use modelship_core::v1::config::{Config, ConfigStore, DEFAULT_PULL_CONCURRENCY};
use modelship_core::v1::contract::{
    CandidateState, CliError, False, ImportPlanData, ImportPlanEnvelope, ImportPlanItem,
    ImportPlanKind, ImportSubmittedData, ImportSubmittedEnvelope, ImportSubmittedItem,
    ImportSubmittedKind, ModelAvailability, ModelAvailableData, ModelAvailableEnvelope,
    ModelAvailableKind, ModelDetail, ModelInfoData, ModelInfoEnvelope, ModelInfoKind,
    ModelListData, ModelListEnvelope, ModelListItem, ModelListKind, ModelListSchemaVersion,
    ModelsRemovedData, ModelsRemovedEnvelope, ModelsRemovedKind, OutputDocument, OutputScope,
    RemoteOrigin, RemovedModel, SchemaVersion, TaskAction, TaskActionData, TaskActionEnvelope,
    TaskActionKind, TaskCanceledEnvelope, TaskCanceledKind, TaskCompletedEnvelope,
    TaskCompletedKind, TaskDeletePlanData, TaskDeletePlanEnvelope, TaskDeletePlanKind,
    TaskDeletedData, TaskDeletedEnvelope, TaskDeletedKind, TaskDetail, TaskEventData,
    TaskFailedEnvelope, TaskFailedKind, TaskInfoData, TaskInfoEnvelope, TaskInfoKind, TaskListData,
    TaskListEnvelope, TaskListKind, TaskSnapshotEnvelope, TaskSnapshotKind, TaskSubmittedData,
    TaskSubmittedEnvelope, TaskSubmittedKind, TransferReceiptData, TransferReceiptEnvelope,
    TransferReceiptKind,
};
use modelship_core::v1::control::{
    CursorPosition, TargetResolver, decode_bound_cursor, encode_bound_cursor,
};
use modelship_core::v1::domain::{
    CanonicalPath, ContentDigest, DeleteIntentId, DeleteIntentStatus, DeleteOperation, ErrorCode,
    ExportId, LocalModelName, ModelId, ModelIdentity, ModelRegistrationAction, ModelSource,
    ModelState, OperationId, Ownership, RemoteSource, StagingAction, TaskDeleteBlockingReason,
    TaskId, TaskKind, TaskStatus,
};
use modelship_core::v1::ipc::{
    AuthLogoutParams, EmptyParams, ExactModelParams, ExactRetryParams, ExactTaskParams,
    IPC_PROTOCOL_VERSION, IdListParams, IdPage, IpcMethod, IpcRequest, IpcResponse,
    IpcResponseBody, IpcResult, MAX_CANDIDATES, MAX_PAGE_SIZE, PushSubmitParams,
    RemotePullSubmitParams, RemoveCommitRequest, RemovePlanItem, RemovePlanPage, RemovePlanRequest,
    RequestId, ResolveAction, TaskDeleteParams, WatchParams, encode_json_frame, read_json_frame,
    write_json_frame,
};
use modelship_core::v1::local::content_digest;
use modelship_core::v1::pull::{
    ChecksumKind, FileStatus, ManifestFile, SourceAttempt, SourceAttemptStatus, TaskFileProgress,
    validate_manifest,
};
use modelship_core::v1::registry::{
    CreateExport, ExistingModelGuard, ExportRecord, ExportState, ModelRecord, ModelshipPullInput,
    ModelshipPushInput, NewImportTask, NewModel, NewTask, NewTaskDeleteIntent, Registry,
    RegistryError, RegistryListPosition, RemovalCandidate, TaskDeleteIntent, TaskInput,
    TaskProgressUpdate, TaskRecord, TaskTransition,
};
use modelship_core::v1::remote_manifest::MAX_REMOTE_PAGE_ITEMS;
use modelship_core::v1::request::{
    ImportRequest, ListRequest, ModelListState, PullRequest, TargetQuery, TargetQueryMode,
    TaskListRequest, TaskListState, local_model_name, nfkc_casefold,
};
use modelship_core::v1::view::{
    model_detail, model_list_item, model_summary, task_detail, task_retryable, task_summary,
    task_summary_named, unbound_import_list_item,
};
use nix::errno::Errno;
use nix::fcntl::{OFlag, open, openat};
use nix::sys::signal::{Signal, kill};
use nix::sys::stat::{Mode, mkdirat};
use nix::unistd::{Pid, Uid};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::io::{AsyncBufRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, mpsc, watch};
use tokio::task::{Id as RuntimeTaskId, JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval, interval_at, sleep, timeout};
use url::Url;

use modelship_core::worker_protocol::{
    WORKER_PROTOCOL_VERSION, WorkerEvent, WorkerEventKind, WorkerFile, WorkerOperation,
    WorkerRequest,
};

use crate::v1_commit::{self, CommitError, JournalState};
use crate::v1_export;
use crate::v1_import::{self};
use crate::v1_import::{HashedSnapshot, ImportError, ImportPlan, ImportProgress};
use crate::v1_remote::{
    CreateTransferRequest, RemoteServer, TransferStatusResponse, export_status_failure,
    transfer_status_failure,
};

const SOCKET_NAME: &str = "daemon-v1.sock";
const LOCK_NAME: &str = "daemon-v1.lock";
const DATABASE_NAME: &str = "registry-v2.db";
const LOG_NAME: &str = "modelshipd-v1.log";
const DEFAULT_FAKE_STEP: Duration = Duration::from_millis(75);
const DEFAULT_MODEL_PAGE_SIZE: u16 = 100;
const DAEMON_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const TASK_EXECUTOR_EXIT_TIMEOUT: Duration = Duration::from_secs(5);
const STAGING_GC_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);
const STAGING_GC_TTL: time::Duration = time::Duration::days(7);
const REMOTE_REVOCATION_INTERVAL: Duration = Duration::from_secs(30);
const REMOTE_EXPORT_POLL_INTERVAL: Duration = Duration::from_secs(1);
const REMOTE_DOWNLOAD_FRAME_LIMIT: usize = 256 * 1024;
const REMOTE_TASK_OBSERVATION_FILES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V1DaemonOutcome {
    Stopped,
    AlreadyRunning,
}

#[derive(Debug, Clone)]
pub struct V1DaemonPaths {
    pub home: PathBuf,
    pub socket: PathBuf,
    pub lock: PathBuf,
    pub registry: PathBuf,
    pub log: PathBuf,
}

impl V1DaemonPaths {
    #[must_use]
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        Self {
            socket: home.join(SOCKET_NAME),
            lock: home.join(LOCK_NAME),
            registry: home.join(DATABASE_NAME),
            log: home.join("logs").join(LOG_NAME),
            home,
        }
    }
}

#[derive(Debug, Error)]
pub enum V1DaemonError {
    #[error("{operation} failed for {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error("v1 daemon home is unavailable: set MODELSHIP_HOME or HOME")]
    HomeUnavailable,
    #[error("v1 commit recovery failed: {0}")]
    Commit(String),
    #[error("cannot stop the running v1 daemon: {0}")]
    Shutdown(String),
}

struct State {
    registry: Arc<Mutex<Registry>>,
    remote: RemoteServer,
    live_file_metrics: Mutex<BTreeMap<TaskId, BTreeMap<String, FileTransferMetrics>>>,
    task_stops: Mutex<BTreeMap<TaskId, watch::Sender<Option<TaskStatus>>>>,
    task_commit_locks: Mutex<BTreeMap<TaskId, Weak<Mutex<()>>>>,
    managed_object_locks: Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
    staging_locks: Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
    paths: V1DaemonPaths,
    changed: Arc<Notify>,
    fake_step: Duration,
    fake_pull: bool,
    post_resolve_delay: Duration,
    submission: Mutex<()>,
    source_changes: Mutex<()>,
    accepting_submissions: AtomicBool,
    resolution_flights: Mutex<BTreeMap<String, Arc<ResolutionFlight>>>,
    instance_id: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FileTransferMetrics {
    speed_bytes_per_second: Option<u64>,
    eta_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DownloadAggregateProgress {
    bytes_total: Option<u64>,
    bytes_completed: u64,
    files_total: Option<u64>,
    files_completed: u64,
    current_file: Option<String>,
    speed_bytes_per_second: Option<u64>,
    eta_seconds: Option<u64>,
}

impl From<&TaskRecord> for DownloadAggregateProgress {
    fn from(task: &TaskRecord) -> Self {
        Self {
            bytes_total: task.bytes_total,
            bytes_completed: task.bytes_completed,
            files_total: task.files_total,
            files_completed: task.files_completed,
            current_file: task.current_file.clone(),
            speed_bytes_per_second: task.speed_bytes_per_second,
            eta_seconds: task.eta_seconds,
        }
    }
}

struct DownloadProgressBuffer {
    aggregate: DownloadAggregateProgress,
    file_states: BTreeMap<String, (FileStatus, u64)>,
    file_updates: BTreeMap<String, TaskFileProgress>,
    aggregate_changed: bool,
}

impl DownloadProgressBuffer {
    fn new(task: &TaskRecord, files: &[TaskFileProgress]) -> Self {
        Self {
            aggregate: task.into(),
            file_states: files
                .iter()
                .map(|file| {
                    (
                        file.manifest.relative_path.clone(),
                        (file.status, file.bytes_completed),
                    )
                })
                .collect(),
            file_updates: BTreeMap::new(),
            aggregate_changed: false,
        }
    }

    fn update_aggregate(&mut self, aggregate: DownloadAggregateProgress) {
        let mut aggregate = aggregate;
        if aggregate.bytes_total == self.aggregate.bytes_total {
            aggregate.bytes_completed = aggregate
                .bytes_completed
                .max(self.aggregate.bytes_completed);
            aggregate.files_completed = aggregate
                .files_completed
                .max(self.aggregate.files_completed);
        }
        if self.aggregate != aggregate {
            self.aggregate = aggregate;
            self.aggregate_changed = true;
        }
    }

    fn update_file(&mut self, file: TaskFileProgress) {
        let mut file = file;
        if let Some((_, previous_bytes)) = self.file_states.get(&file.manifest.relative_path) {
            file.bytes_completed = file.bytes_completed.max(*previous_bytes);
        }
        let state = (file.status, file.bytes_completed);
        if self.file_states.get(&file.manifest.relative_path) == Some(&state) {
            return;
        }
        self.file_states
            .insert(file.manifest.relative_path.clone(), state);
        self.file_updates
            .insert(file.manifest.relative_path.clone(), file);
    }

    fn has_changes(&self) -> bool {
        self.aggregate_changed || !self.file_updates.is_empty()
    }

    fn mark_persisted(&mut self) {
        self.aggregate_changed = false;
        self.file_updates.clear();
    }
}

/// Runs the isolated CLI v1 control-plane daemon.
///
/// # Errors
///
/// Returns an error when private control files, the Registry, or the socket
/// cannot be created.
pub async fn run_v1_daemon(home: Option<PathBuf>) -> Result<V1DaemonOutcome, V1DaemonError> {
    let paths = V1DaemonPaths::new(match home {
        Some(home) => home,
        None => default_home()?,
    });
    prepare_private_paths(&paths)?;
    let mut lock = open_private_file(&paths.lock, true)?;
    match lock.try_lock_exclusive() {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            return Ok(V1DaemonOutcome::AlreadyRunning);
        }
        Err(source) => return Err(io_error("lock v1 daemon", &paths.lock, source)),
    }

    let instance_id = ulid::Ulid::new().to_string();
    lock.set_len(0)
        .map_err(|source| io_error("truncate v1 daemon lock", &paths.lock, source))?;
    lock.write_all(instance_id.as_bytes())
        .map_err(|source| io_error("write v1 daemon lock", &paths.lock, source))?;
    lock.sync_all()
        .map_err(|source| io_error("sync v1 daemon lock", &paths.lock, source))?;

    if paths.socket.exists() {
        fs::remove_file(&paths.socket)
            .map_err(|source| io_error("remove stale v1 socket", &paths.socket, source))?;
    }
    let state = initialize_v1_state(&paths, instance_id).await?;
    let remote_credentials_ready = restore_remote_credentials(&state, &paths).await?;
    let listener = UnixListener::bind(&paths.socket)
        .map_err(|source| io_error("bind v1 daemon socket", &paths.socket, source))?;
    set_mode(&paths.socket, 0o600)?;
    append_log(&paths.log, "daemon ready")?;
    let scheduler = tokio::spawn(run_scheduler(Arc::clone(&state)));
    let maintenance = tokio::spawn(run_staging_maintenance(Arc::clone(&state)));
    let revocation_maintenance =
        tokio::spawn(run_remote_revocation_maintenance(Arc::clone(&state)));
    if remote_credentials_ready {
        restore_desired_remote_listener(&state, &paths).await?;
    }

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _address)) => {
                        let connection_state = Arc::clone(&state);
                        let error_log = state.paths.log.clone();
                        tokio::spawn(async move {
                            if let Err(error) = handle_connection(stream, connection_state).await {
                                let _ = append_log(&error_log, &error);
                            }
                        });
                    }
                    Err(source) => {
                        scheduler.abort();
                        maintenance.abort();
                        revocation_maintenance.abort();
                        state.remote.shutdown_for_daemon().await;
                        return Err(io_error("accept v1 IPC connection", &paths.socket, source));
                    }
                }
            }
            signal = tokio::signal::ctrl_c() => {
                if let Err(source) = signal {
                    scheduler.abort();
                    maintenance.abort();
                    revocation_maintenance.abort();
                    state.remote.shutdown_for_daemon().await;
                    return Err(io_error("wait for v1 shutdown signal", &paths.socket, source));
                }
                if prepare_v1_daemon_shutdown(&state).await? {
                    break;
                }
                append_log(
                    &paths.log,
                    "shutdown refused: active tasks are still running",
                )?;
            }
        }
    }

    state.remote.shutdown_for_daemon().await;
    scheduler.abort();
    maintenance.abort();
    revocation_maintenance.abort();
    drop(listener);
    if paths.socket.exists() {
        fs::remove_file(&paths.socket)
            .map_err(|source| io_error("remove v1 daemon socket", &paths.socket, source))?;
    }
    FileExt::unlock(&lock).map_err(|source| io_error("unlock v1 daemon", &paths.lock, source))?;
    Ok(V1DaemonOutcome::Stopped)
}

async fn restore_remote_credentials(
    state: &State,
    paths: &V1DaemonPaths,
) -> Result<bool, V1DaemonError> {
    match state.remote.restore_credentials(&state.registry).await {
        Ok(()) => Ok(true),
        Err(error) => {
            append_log(
                &paths.log,
                &format!(
                    "remote credential recovery failed: {}: {}",
                    error.code, error.message
                ),
            )?;
            Ok(false)
        }
    }
}

async fn restore_desired_remote_listener(
    state: &State,
    paths: &V1DaemonPaths,
) -> Result<(), V1DaemonError> {
    if let Err(error) = state.remote.restore_desired_listener(&state.registry).await {
        append_log(
            &paths.log,
            &format!(
                "remote listener recovery failed: {}: {}",
                error.code, error.message
            ),
        )?;
    }
    Ok(())
}

async fn initialize_v1_state(
    paths: &V1DaemonPaths,
    instance_id: String,
) -> Result<Arc<State>, V1DaemonError> {
    let remote = RemoteServer::new(paths.home.clone());
    let mut registry = Registry::open(&paths.registry)?;
    let (_bootstrap_stop, mut bootstrap_stop) = watch::channel(None);
    let hash = remote
        .acquire_local_hash_permit(&mut bootstrap_stop)
        .await
        .map_err(|error| V1DaemonError::Commit(error.message))?
        .ok_or_else(|| V1DaemonError::Commit("journal recovery was canceled".to_owned()))?;
    let mut registry = hash
        .spawn_bootstrap(move || {
            recover_commit_journals(&mut registry)?;
            Ok::<_, V1DaemonError>(registry)
        })
        .await
        .map_err(|error| {
            V1DaemonError::Commit(format!("journal recovery worker stopped: {error}"))
        })??;
    drop(hash);
    registry.recover_active_tasks(&now_timestamp())?;
    let managed_object_locks = remote.managed_object_locks();
    let staging_locks = remote.staging_locks();
    let changed = remote.changed();
    let state = Arc::new(State {
        registry: Arc::new(Mutex::new(registry)),
        remote,
        live_file_metrics: Mutex::new(BTreeMap::new()),
        task_stops: Mutex::new(BTreeMap::new()),
        task_commit_locks: Mutex::new(BTreeMap::new()),
        managed_object_locks,
        staging_locks,
        paths: paths.clone(),
        changed,
        fake_step: fake_step_duration(),
        fake_pull: false,
        post_resolve_delay: test_post_resolve_delay(),
        submission: Mutex::new(()),
        source_changes: Mutex::new(()),
        accepting_submissions: AtomicBool::new(true),
        resolution_flights: Mutex::new(BTreeMap::new()),
        instance_id,
    });
    recover_delete_intents(&state).await?;
    Ok(state)
}

async fn prepare_v1_daemon_shutdown(state: &State) -> Result<bool, RegistryError> {
    state.accepting_submissions.store(false, Ordering::Release);
    let _submission = state.submission.lock().await;
    let has_active_tasks = state.registry.lock().await.has_active_tasks()?;
    if has_active_tasks {
        state.accepting_submissions.store(true, Ordering::Release);
        return Ok(false);
    }
    Ok(true)
}

/// Stops the v1 daemon associated with `home` without starting a new instance.
///
/// The shutdown client accepts the current IPC protocol and verifies the socket
/// peer before stopping the current installation.
///
/// # Errors
///
/// Returns an error when the daemon identity cannot be verified, active tasks
/// exist, the signal cannot be delivered, or the daemon does not release its lock.
#[cfg(target_os = "linux")]
pub async fn shutdown_v1_daemon(
    home: Option<PathBuf>,
) -> Result<crate::DaemonShutdownOutcome, V1DaemonError> {
    let paths = V1DaemonPaths::new(match home {
        Some(home) => home,
        None => default_home()?,
    });
    let Some((peer_pid, health_response)) =
        request_existing_v1_daemon(&paths, IpcMethod::DaemonHealth(EmptyParams::default())).await?
    else {
        return Ok(crate::DaemonShutdownOutcome::NotRunning);
    };
    let health = match health_response.body {
        IpcResponseBody::Success {
            result: IpcResult::Health(health),
        } => health,
        IpcResponseBody::Error { error } => return Err(shutdown_error(error.message)),
        IpcResponseBody::Success { .. } => {
            return Err(shutdown_error("unexpected v1 health response"));
        }
    };
    if health.protocol_version != IPC_PROTOCOL_VERSION {
        return Err(shutdown_error(format!(
            "v1 health protocol version mismatch: expected {IPC_PROTOCOL_VERSION}, received {}",
            health.protocol_version
        )));
    }
    let daemon_pid = health.daemon_pid;
    if Some(daemon_pid.cast_signed()) != peer_pid {
        return Err(shutdown_error(format!(
            "v1 daemon reported PID {daemon_pid}, but its Unix socket peer PID is {peer_pid:?}"
        )));
    }

    let Some((active_peer_pid, active_response)) = request_existing_v1_daemon(
        &paths,
        IpcMethod::TasksList(TaskListRequest {
            state: TaskListState::Active,
            kind: None,
            query: None,
            limit: Some(1),
            cursor: None,
        }),
    )
    .await?
    else {
        return wait_for_v1_daemon_stop(&paths).await;
    };
    if active_peer_pid != peer_pid {
        return Err(shutdown_error(
            "v1 daemon changed while checking active tasks",
        ));
    }
    let has_active_tasks = match active_response.body {
        IpcResponseBody::Success {
            result: IpcResult::Document(document),
        } => match *document {
            OutputDocument::TaskList(tasks) => !tasks.data.items.is_empty(),
            _ => return Err(shutdown_error("unexpected v1 active-task document")),
        },
        IpcResponseBody::Error { error } => return Err(shutdown_error(error.message)),
        IpcResponseBody::Success { .. } => {
            return Err(shutdown_error("unexpected v1 active-task response"));
        }
    };
    if has_active_tasks {
        return Err(shutdown_error(
            "active tasks are still running; wait for them or cancel them before installing or uninstalling",
        ));
    }

    match kill(Pid::from_raw(daemon_pid.cast_signed()), Signal::SIGINT) {
        Ok(()) | Err(Errno::ESRCH) => wait_for_v1_daemon_stop(&paths).await,
        Err(error) => Err(shutdown_error(format!(
            "cannot signal v1 daemon PID {daemon_pid}: {error}"
        ))),
    }
}

#[cfg(not(target_os = "linux"))]
pub async fn shutdown_v1_daemon(
    _home: Option<PathBuf>,
) -> Result<crate::DaemonShutdownOutcome, V1DaemonError> {
    Err(shutdown_error("v1 daemon shutdown requires Linux"))
}

#[cfg(target_os = "linux")]
async fn request_existing_v1_daemon(
    paths: &V1DaemonPaths,
    method: IpcMethod,
) -> Result<Option<(Option<i32>, IpcResponse)>, V1DaemonError> {
    let mut stream = match UnixStream::connect(&paths.socket).await {
        Ok(stream) => stream,
        Err(source)
            if matches!(
                source.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) && v1_daemon_lock_is_free(&paths.lock)? =>
        {
            return Ok(None);
        }
        Err(source) => {
            return Err(V1DaemonError::Io {
                operation: "connect to v1 daemon for shutdown",
                path: paths.socket.clone(),
                source,
            });
        }
    };
    let credentials = stream.peer_cred().map_err(|source| V1DaemonError::Io {
        operation: "inspect v1 daemon socket peer",
        path: paths.socket.clone(),
        source,
    })?;
    if credentials.uid() != Uid::effective().as_raw() {
        return Err(shutdown_error(
            "v1 daemon socket belongs to another operating-system user",
        ));
    }
    let peer_pid = credentials.pid();
    let request = IpcRequest::new(method);
    let expected_request_id = request.request_id.clone();
    timeout(
        DAEMON_SHUTDOWN_TIMEOUT,
        write_json_frame(&mut stream, &request),
    )
    .await
    .map_err(|_| shutdown_error("timed out writing v1 shutdown probe"))?
    .map_err(|error| shutdown_error(format!("cannot write v1 shutdown probe: {error}")))?;
    let response = timeout(
        DAEMON_SHUTDOWN_TIMEOUT,
        read_json_frame::<_, IpcResponse>(&mut BufReader::new(stream)),
    )
    .await
    .map_err(|_| shutdown_error("timed out reading v1 shutdown probe"))?
    .map_err(|error| shutdown_error(format!("cannot read v1 shutdown probe: {error}")))?
    .ok_or_else(|| shutdown_error("v1 daemon closed the shutdown probe without a response"))?;
    if response.protocol_version != IPC_PROTOCOL_VERSION {
        return Err(shutdown_error(format!(
            "v1 daemon IPC protocol version mismatch: expected {IPC_PROTOCOL_VERSION}, received {}",
            response.protocol_version,
        )));
    }
    if response.request_id != expected_request_id {
        return Err(shutdown_error(
            "v1 daemon shutdown probe response request ID mismatch",
        ));
    }
    Ok(Some((peer_pid, response)))
}

#[cfg(target_os = "linux")]
async fn wait_for_v1_daemon_stop(
    paths: &V1DaemonPaths,
) -> Result<crate::DaemonShutdownOutcome, V1DaemonError> {
    let started = Instant::now();
    while !v1_daemon_lock_is_free(&paths.lock)? {
        if started.elapsed() >= DAEMON_SHUTDOWN_TIMEOUT {
            return Err(shutdown_error(format!(
                "v1 daemon did not release {} within {} seconds",
                paths.lock.display(),
                DAEMON_SHUTDOWN_TIMEOUT.as_secs()
            )));
        }
        sleep(Duration::from_millis(50)).await;
    }
    Ok(crate::DaemonShutdownOutcome::Stopped)
}

#[cfg(target_os = "linux")]
fn v1_daemon_lock_is_free(path: &Path) -> Result<bool, V1DaemonError> {
    let lock = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(lock) => lock,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(source) => return Err(io_error("inspect v1 daemon lock", path, source)),
    };
    match lock.try_lock_exclusive() {
        Ok(()) => {
            FileExt::unlock(&lock)
                .map_err(|source| io_error("unlock v1 daemon shutdown probe", path, source))?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(source) => Err(io_error("inspect v1 daemon lock", path, source)),
    }
}

fn shutdown_error(message: impl Into<String>) -> V1DaemonError {
    V1DaemonError::Shutdown(message.into())
}

async fn handle_connection(stream: UnixStream, state: Arc<State>) -> Result<(), String> {
    let peer = stream.peer_cred().map_err(|error| error.to_string())?;
    if peer.uid() != Uid::effective().as_raw() {
        return Err("rejected v1 IPC connection from another user".to_owned());
    }
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let request = match read_json_frame::<_, IpcRequest>(&mut reader).await {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(error) => {
            let response = IpcResponse::error(
                RequestId::new(),
                cli_error(error.stable_code(), error.to_string()),
            );
            write_json_frame(&mut write_half, &response)
                .await
                .map_err(|write_error| write_error.to_string())?;
            return Ok(());
        }
    };
    if request.protocol_version != IPC_PROTOCOL_VERSION {
        let response = IpcResponse::error(
            request.request_id,
            cli_error(
                ErrorCode::ProtocolVersionMismatch,
                format!(
                    "unsupported IPC protocol version {}; expected {IPC_PROTOCOL_VERSION}",
                    request.protocol_version
                ),
            ),
        );
        write_json_frame(&mut write_half, &response)
            .await
            .map_err(|error| error.to_string())?;
        return Ok(());
    }

    let request_id = request.request_id;
    let method = match request.method {
        IpcMethod::TaskWatch(params) => {
            return stream_watch(&state, request_id, params, &mut reader, &mut write_half).await;
        }
        IpcMethod::ServerStart(params) if params.foreground => {
            let result = state
                .remote
                .start(&state.registry, params, Some(request_id.clone()))
                .await;
            let succeeded = result.is_ok();
            let response = match result {
                Ok(result) => bounded_success_response(request_id.clone(), result),
                Err(error) => bounded_error_response(request_id.clone(), error),
            };
            write_json_frame(&mut write_half, &response)
                .await
                .map_err(|error| error.to_string())?;
            if succeeded {
                state
                    .remote
                    .hold_foreground_lease(&state.registry, &request_id, &mut reader)
                    .await?;
            }
            return Ok(());
        }
        method => method,
    };
    let result = dispatch(&state, &request_id, method).await;
    let response = match result {
        Ok(result) => bounded_success_response(request_id, result),
        Err(error) => bounded_error_response(request_id, error),
    };
    write_json_frame(&mut write_half, &response)
        .await
        .map_err(|error| error.to_string())
}

type DispatchFuture<'a> = Pin<Box<dyn Future<Output = Result<IpcResult, CliError>> + Send + 'a>>;

fn dispatch<'a>(
    state: &'a Arc<State>,
    request_id: &'a RequestId,
    method: IpcMethod,
) -> DispatchFuture<'a> {
    match method {
        IpcMethod::ConfigApply(update) => Box::pin(sources::config_apply(state, update)),
        IpcMethod::DaemonHealth(EmptyParams {}) => Box::pin(std::future::ready(Ok(
            IpcResult::Health(modelship_core::v1::ipc::HealthResult {
                daemon_version: env!("CARGO_PKG_VERSION").to_owned(),
                daemon_pid: std::process::id(),
                protocol_version: IPC_PROTOCOL_VERSION,
            }),
        ))),
        IpcMethod::PullSubmit(request) => Box::pin(submit_pull(state, request)),
        IpcMethod::ImportSubmit(request) => Box::pin(submit_import(state, request_id, request)),
        IpcMethod::ModelsList(request) => Box::pin(list_models(state, request)),
        IpcMethod::TasksList(request) => Box::pin(list_tasks(state, request)),
        IpcMethod::IdsList(request) => Box::pin(list_ids(state, request)),
        IpcMethod::TargetsResolve(params) => Box::pin(async move {
            let registry = state.registry.lock().await;
            if params.action == ResolveAction::RemoveGroup {
                remove_group_resolver(&registry, &params.query)?
                    .remove_group_page(
                        &params.query,
                        params.cursor.as_deref(),
                        params.limit,
                        params.expected_set_digest.as_deref(),
                    )
                    .map(IpcResult::RemoveGroups)
            } else {
                query_resolver(&registry, &params.query)?
                    .candidate_page_query(
                        &params.query,
                        params.action,
                        params.cursor.as_deref(),
                        params.limit,
                        params.expected_set_digest.as_deref(),
                    )
                    .map(IpcResult::Candidates)
            }
        }),
        IpcMethod::ModelShow(request) => Box::pin(show_model(state, request)),
        IpcMethod::TaskShow(request) => Box::pin(show_task(state, request)),
        IpcMethod::ModelRemovePlan(request) => Box::pin(remove_plan(state, request_id, request)),
        IpcMethod::ModelRemove(request) => Box::pin(remove_models(state, request_id, request)),
        IpcMethod::TaskCancel(request) => Box::pin(cancel_task(state, request_id, request)),
        IpcMethod::TaskRetry(request) => Box::pin(retry_task(state, request)),
        IpcMethod::TaskDelete(request) => Box::pin(delete_task(state, request)),
        IpcMethod::TaskWatch(_) => unreachable!("watch is handled as a streaming request"),
        IpcMethod::ServerStart(request) => {
            Box::pin(state.remote.start(&state.registry, request, None))
        }
        IpcMethod::ServerStop(EmptyParams {}) => Box::pin(state.remote.stop(&state.registry)),
        IpcMethod::ServerStatus(EmptyParams {}) => Box::pin(state.remote.status(&state.registry)),
        IpcMethod::ServerKeyShow(EmptyParams {}) => {
            Box::pin(state.remote.key_show(&state.registry))
        }
        IpcMethod::ServerKeyRotate(request) => {
            Box::pin(state.remote.key_rotate(&state.registry, request))
        }
        IpcMethod::AuthLogin(request) => Box::pin(sources::login(state, request)),
        IpcMethod::AuthLogout(request) => Box::pin(logout(state, request)),
        IpcMethod::PeersList(request) => {
            Box::pin(state.remote.peers_list(&state.registry, request))
        }
        IpcMethod::PeerShow(request) => Box::pin(state.remote.peer_show(&state.registry, request)),
        IpcMethod::PeerAlias(request) => {
            Box::pin(state.remote.peer_alias(&state.registry, request))
        }
        IpcMethod::PeerSetUrl(request) => {
            Box::pin(state.remote.peer_set_url(&state.registry, request))
        }
        IpcMethod::RemoteModelsList(request) => {
            Box::pin(state.remote.remote_models_list(&state.registry, request))
        }
        IpcMethod::RemoteModelsResolve(request) => {
            Box::pin(state.remote.remote_models_resolve(&state.registry, request))
        }
        IpcMethod::RemotePullSubmit(request) => {
            Box::pin(remote_submit::submit_remote_pull(state, request))
        }
        IpcMethod::PushSubmit(request) => {
            Box::pin(remote_submit::submit_remote_push(state, request))
        }
    }
}

fn bounded_success_response(request_id: RequestId, result: IpcResult) -> IpcResponse {
    let response = IpcResponse::success(request_id.clone(), result);
    match encode_json_frame(&response) {
        Ok(_) => response,
        Err(error) => IpcResponse::error(
            request_id,
            cli_error(
                error.stable_code(),
                format!("cannot return IPC success response: {error}"),
            ),
        ),
    }
}

fn bounded_error_response(request_id: RequestId, mut error: CliError) -> IpcResponse {
    let response = IpcResponse::error(request_id.clone(), error.clone());
    if encode_json_frame(&response).is_ok() {
        return response;
    }
    error.details.retain(|key, value| {
        matches!(
            (key.as_str(), value),
            ("selector" | "action", Value::String(_))
                | ("candidate_count" | "candidate_limit", Value::Number(_))
        )
    });
    error
        .details
        .insert("response_truncated".to_owned(), Value::Bool(true));
    IpcResponse::error(request_id, error)
}

fn ensure_success_response_fits(
    request_id: &RequestId,
    result: &IpcResult,
) -> Result<(), CliError> {
    encode_json_frame(&IpcResponse::success(request_id.clone(), result.clone()))
        .map(|_| ())
        .map_err(|error| {
            cli_error(
                error.stable_code(),
                format!("cannot return IPC success response: {error}"),
            )
        })
}

async fn list_ids(state: &Arc<State>, request: IdListParams) -> Result<IpcResult, CliError> {
    if request.limit == 0 || request.limit > MAX_PAGE_SIZE {
        return Err(cli_error(
            ErrorCode::InvalidArgument,
            format!("ids.list limit must be between 1 and {MAX_PAGE_SIZE}"),
        ));
    }
    let position = request
        .cursor
        .as_deref()
        .map(|cursor| decode_bound_cursor(cursor, "ids.list", "{}"))
        .transpose()?;
    if position
        .as_ref()
        .is_some_and(|position| position.group != "id" || position.updated_at != "id")
    {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "invalid ids.list cursor",
        ));
    }
    let limit = usize::from(request.limit);
    let registry = state.registry.lock().await;
    let mut items = registry
        .ids_after(
            position
                .as_ref()
                .map(|position| position.identifier.as_str()),
            limit + 1,
        )
        .map_err(registry_error)?;
    if items.is_empty() && position.is_some() {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "cursor does not advance",
        ));
    }
    let has_more = items.len() > limit;
    items.truncate(limit);
    let next_cursor = if has_more {
        let identifier = items.last().ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                "ids.list produced an empty non-final page",
            )
        })?;
        Some(encode_bound_cursor(
            "ids.list",
            "{}",
            &CursorPosition {
                group: "id".to_owned(),
                updated_at: "id".to_owned(),
                identifier: identifier.clone(),
            },
        )?)
    } else {
        None
    };
    Ok(IpcResult::Ids(IdPage { items, next_cursor }))
}

fn load_effective_config(state: &State) -> Result<Config, CliError> {
    ConfigStore::from_home(state.paths.home.clone())
        .load()
        .map_err(|error| cli_error(error.code(), error.to_string()))
}

fn ensure_accepting_submissions(state: &State) -> Result<(), CliError> {
    if state.accepting_submissions.load(Ordering::Acquire) {
        return Ok(());
    }
    Err(cli_error(
        ErrorCode::DaemonUnavailable,
        "daemon is draining for installation or uninstallation",
    ))
}

#[allow(clippy::too_many_lines)]
async fn submit_pull(state: &Arc<State>, request: PullRequest) -> Result<IpcResult, CliError> {
    ensure_accepting_submissions(state)?;
    let config = if request.storage_root.is_none() || request.model.source.is_none() {
        Some(if request.model.source.is_none() {
            sources::default_config(state).await?
        } else {
            load_effective_config(state)?
        })
    } else {
        None
    };
    let storage_path = request
        .storage_root
        .as_ref()
        .map(CanonicalPath::as_path)
        .or_else(|| config.as_ref().map(|config| config.storage.as_path()))
        .ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                "pull storage default was not resolved",
            )
        })?;
    let storage_root = prepare_storage_root(storage_path)?;
    let sources = match request.model.source {
        Some(source) => vec![source.to_string()],
        None => config
            .as_ref()
            .map(|config| config.sources.clone())
            .ok_or_else(|| {
                cli_error(
                    ErrorCode::InternalError,
                    "pull source defaults were not resolved",
                )
            })?,
    };
    if sources.is_empty() {
        return Err(cli_error(
            ErrorCode::InvalidSource,
            "no default pull sources; use config --sources or an explicit --remote",
        ));
    }
    let hubs = sources
        .iter()
        .map(|source| source.parse::<RemoteSource>())
        .collect::<Result<Vec<_>, _>>();
    let (resolved, resolution_lease) = if hubs.is_err() {
        match sources::resolve_mixed_pull(state, &request.model, &sources).await? {
            sources::DefaultPullTarget::Hub(resolved, lease) => (resolved, lease),
            sources::DefaultPullTarget::Peer(target) => {
                return remote_submit::submit_resolved_remote_pull(
                    state,
                    storage_root,
                    request.replace,
                    request.background,
                    target,
                )
                .await;
            }
        }
    } else if state.fake_pull {
        let source = request
            .model
            .source
            .or_else(|| {
                hubs.as_ref()
                    .ok()
                    .and_then(|sources| sources.first().copied())
            })
            .ok_or_else(|| {
                cli_error(
                    ErrorCode::InternalError,
                    "pull source defaults are empty after validation",
                )
            })?;
        (
            ResolvedPull {
                source,
                revision: request
                    .model
                    .revision
                    .clone()
                    .unwrap_or_else(|| "p3-fixture-main".to_owned()),
                files: vec![fixture_manifest()],
                source_attempts: vec![SourceAttempt::pending(1, source, false)],
            },
            None,
        )
    } else {
        resolve_pull(state, &request.model, &hubs.map_err(domain_error)?).await?
    };
    if !state.post_resolve_delay.is_zero() {
        let _ = append_log(
            &state.paths.log,
            "test hook: pull resolved before submission",
        );
        sleep(state.post_resolve_delay).await;
    }
    let result = async {
        let _submission = state.submission.lock().await;
        ensure_accepting_submissions(state)?;
        let source = resolved.source;
        let resolved_revision = resolved.revision;
        let files = resolved.files;
        let source_attempts = resolved.source_attempts;
        let final_path =
            remote_final_path(&storage_root, source, &request.model, &resolved_revision)?;
        let identity = ModelIdentity::remote(
            source,
            request.model.namespace.clone(),
            request.model.repository.clone(),
            resolved_revision.clone(),
            storage_root.clone(),
        )
        .map_err(domain_error)?;
        let created_at = now_timestamp();
        let mut registry = state.registry.lock().await;
        if let Some(mut existing) = registry
            .model_by_identity(&identity)
            .map_err(registry_error)?
        {
            if let Some(active) =
                registry
                    .tasks()
                    .map_err(registry_error)?
                    .into_iter()
                    .find(|task| {
                        task.model_id.as_ref() == Some(&existing.model_id)
                            && task.status.is_active()
                    })
            {
                let input = registry
                    .task_input(&active.task_id)
                    .map_err(registry_error)?;
                return Ok(IpcResult::Document(Box::new(task_submitted_document(
                    &active,
                    &input,
                    request.background,
                ))));
            }
            if !request.replace && existing.state == ModelState::Ready {
                if existing.removed_at.is_some() {
                    let expected_model_id = existing.model_id.clone();
                    let expected_version = existing.state_version;
                    let path = existing.final_path.as_path().to_path_buf();
                    let verification_files = files.clone();
                    drop(registry);
                    let valid = snapshot_valid_blocking(path, verification_files).await;
                    registry = state.registry.lock().await;
                    let refreshed = registry
                        .model_by_identity(&identity)
                        .map_err(registry_error)?
                        .ok_or_else(|| {
                            cli_error(
                                ErrorCode::StateConflict,
                                "model identity changed during snapshot verification",
                            )
                        })?;
                    if refreshed.model_id != expected_model_id
                        || refreshed.state_version != expected_version
                        || refreshed.state != ModelState::Ready
                        || refreshed.removed_at.is_none()
                    {
                        return Err(cli_error(
                            ErrorCode::StateConflict,
                            "model state changed during snapshot verification",
                        ));
                    }
                    existing = refreshed;
                    if valid {
                        registry
                            .restore_removed(
                                &existing.model_id,
                                existing.state_version,
                                &created_at,
                            )
                            .map_err(registry_error)?;
                    }
                }
                if existing.removed_at.is_none()
                    || registry
                        .model(&existing.model_id)
                        .map_err(registry_error)?
                        .removed_at
                        .is_none()
                {
                    let model = registry.model(&existing.model_id).map_err(registry_error)?;
                    let latest = latest_ready_task_for_model(&registry, &model)?;
                    let latest_input = registry
                        .task_input(&latest.task_id)
                        .map_err(registry_error)?;
                    return Ok(IpcResult::Document(Box::new(
                        OutputDocument::ModelAvailable(ModelAvailableEnvelope {
                            schema_version: SchemaVersion::V2,
                            kind: ModelAvailableKind::Value,
                            data: ModelAvailableData {
                                model: model_summary(&model, &latest, &latest_input),
                                already_available: true,
                                restored: existing.removed_at.is_some(),
                            },
                        }),
                    )));
                }
            }
            let task_id = TaskId::new();
            let task = NewTask {
                task_id: task_id.clone(),
                kind: TaskKind::Pull,
                model_id: Some(existing.model_id.clone()),
                parent_task_id: None,
                import_ownership: None,
                created_at,
            };
            let input = TaskInput::Pull {
                model: request.model,
                source,
                resolved_revision,
                storage_root,
                staging_key: new_staging_key(&task_id),
                replace: request.replace || existing.state == ModelState::Ready,
            };
            registry
                .create_pull_task_with_manifest(&task, &input, &files, &source_attempts)
                .map_err(registry_error)?;
            let record = registry.task(&task_id).map_err(registry_error)?;
            drop(registry);
            state.changed.notify_waiters();
            return Ok(IpcResult::Document(Box::new(task_submitted_document(
                &record,
                &input,
                request.background,
            ))));
        }

        let model_id = ModelId::new();
        let task_id = TaskId::new();
        let model = NewModel {
            model_id: model_id.clone(),
            identity,
            final_path,
            label: None,
            state: ModelState::Pending,
            created_at: created_at.clone(),
        };
        let task = NewTask {
            task_id: task_id.clone(),
            kind: TaskKind::Pull,
            model_id: Some(model_id),
            parent_task_id: None,
            import_ownership: None,
            created_at,
        };
        let input = TaskInput::Pull {
            model: request.model,
            source,
            resolved_revision,
            storage_root,
            staging_key: new_staging_key(&task_id),
            replace: request.replace,
        };
        registry
            .create_remote_pull_with_manifest(&model, &task, &input, &files, &source_attempts)
            .map_err(registry_error)?;
        let record = registry.task(&task_id).map_err(registry_error)?;
        drop(registry);
        state.changed.notify_waiters();
        Ok(IpcResult::Document(Box::new(task_submitted_document(
            &record,
            &input,
            request.background,
        ))))
    }
    .await;
    release_resolution_flight(state, resolution_lease).await;
    result
}

mod remote_submit {
    use super::{
        Arc, CliError, IpcResult, ModelState, ModelshipPullInput, ModelshipPushInput, NewTask,
        OperationId, Ownership, PushSubmitParams, RemotePullSubmitParams, State, TaskId, TaskInput,
        TaskKind, ensure_accepting_submissions, load_effective_config, new_staging_key,
        now_timestamp, prepare_storage_root, registry_error, task_submitted_document,
    };

    pub(super) async fn submit_remote_pull(
        state: &Arc<State>,
        request: RemotePullSubmitParams,
    ) -> Result<IpcResult, CliError> {
        ensure_accepting_submissions(state)?;
        let storage_root = prepare_storage_root(request.storage_root.as_path())?;
        let target = state
            .remote
            .resolve_modelship_pull_target(
                &state.registry,
                &request.remote,
                &request.remote_model_id,
                request.content_digest.as_ref(),
            )
            .await?;
        submit_resolved_remote_pull(
            state,
            storage_root,
            request.replace,
            request.background,
            target,
        )
        .await
    }

    pub(super) async fn submit_resolved_remote_pull(
        state: &Arc<State>,
        storage_root: modelship_core::v1::domain::CanonicalPath,
        replace: bool,
        background: bool,
        target: crate::v1_remote::ModelshipPullTarget,
    ) -> Result<IpcResult, CliError> {
        let _submission = state.submission.lock().await;
        ensure_accepting_submissions(state)?;
        let created_at = now_timestamp();
        let mut registry = state.registry.lock().await;
        if let Some((task, input)) = registry
            .active_modelship_pull_task(
                &target.remote_peer_id,
                &target.remote_model_id,
                &storage_root,
            )
            .map_err(registry_error)?
        {
            return Ok(IpcResult::Document(Box::new(task_submitted_document(
                &task, &input, background,
            ))));
        }
        let task_id = TaskId::new();
        let task = NewTask {
            task_id: task_id.clone(),
            kind: TaskKind::Pull,
            model_id: None,
            parent_task_id: None,
            import_ownership: None,
            created_at,
        };
        let input = TaskInput::ModelshipPull(Box::new(ModelshipPullInput {
            remote_peer_id: target.remote_peer_id,
            remote_model_id: target.remote_model_id,
            name: target.name,
            expected_content_digest: Some(target.content_digest),
            storage_root,
            staging_key: new_staging_key(&task_id),
            operation_id: OperationId::new(),
            source_endpoint: target.source_endpoint,
            source_ip: target.source_ip,
            remote_origin: target.remote_origin,
            replace,
            preparation_generation: 1,
        }));
        registry
            .create_modelship_pull_task(&task, &input)
            .map_err(registry_error)?;
        let record = registry.task(&task_id).map_err(registry_error)?;
        drop(registry);
        state.changed.notify_waiters();
        Ok(IpcResult::Document(Box::new(task_submitted_document(
            &record, &input, background,
        ))))
    }

    pub(super) async fn submit_remote_push(
        state: &Arc<State>,
        request: PushSubmitParams,
    ) -> Result<IpcResult, CliError> {
        ensure_accepting_submissions(state)?;
        let remote_peer_id = state
            .remote
            .resolve_modelship_push_peer(&state.registry, &request.remote)
            .await?;
        let model = state
            .registry
            .lock()
            .await
            .model(&request.model_id)
            .map_err(registry_error)?;
        if model.state != ModelState::Ready
            || model.removed_at.is_some()
            || model.superseded_at.is_some()
            || model
                .file_count
                .is_none_or(|count| count == 0 || count > 100_000)
            || model.size_bytes.is_none()
        {
            return Err(super::cli_error(
                super::ErrorCode::ModelNotFound,
                "push requires an exact ready local model",
            ));
        }
        let storage_root = if model.ownership == Ownership::External {
            let config = load_effective_config(state)?;
            prepare_storage_root(config.storage.as_path())?
        } else {
            model.canonical_storage_root.clone().ok_or_else(|| {
                super::cli_error(
                    super::ErrorCode::InternalError,
                    "managed push source has no canonical storage root",
                )
            })?
        };
        let _submission = state.submission.lock().await;
        ensure_accepting_submissions(state)?;
        let mut registry = state.registry.lock().await;
        if let Some((task, input)) = registry
            .active_modelship_push_task(&request.model_id, &remote_peer_id)
            .map_err(registry_error)?
        {
            return Ok(IpcResult::Document(Box::new(task_submitted_document(
                &task,
                &input,
                request.background,
            ))));
        }
        let task_id = TaskId::new();
        let operation_id = OperationId::new();
        let task = NewTask {
            task_id: task_id.clone(),
            kind: TaskKind::Push,
            model_id: Some(request.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: now_timestamp(),
        };
        let input = TaskInput::ModelshipPush(Box::new(ModelshipPushInput {
            remote_peer_id,
            source_model_id: request.model_id,
            storage_root,
            staging_key: new_staging_key(&task_id),
            idempotency_key: operation_id.to_string(),
            operation_id,
            preparation_generation: 1,
        }));
        registry
            .create_modelship_push_task(&task, &input)
            .map_err(registry_error)?;
        let record = registry.task(&task_id).map_err(registry_error)?;
        drop(registry);
        state.changed.notify_waiters();
        Ok(IpcResult::Document(Box::new(task_submitted_document(
            &record,
            &input,
            request.background,
        ))))
    }
}

#[allow(clippy::too_many_lines)]
async fn submit_import(
    state: &Arc<State>,
    request_id: &RequestId,
    request: ImportRequest,
) -> Result<IpcResult, CliError> {
    ensure_accepting_submissions(state)?;
    if let Some(name) = &request.name {
        let validated = local_model_name(name.display()).map_err(|error| {
            cli_error(
                ErrorCode::IpcProtocolError,
                format!("invalid import name in IPC request: {error}"),
            )
        })?;
        if &validated != name {
            return Err(cli_error(
                ErrorCode::IpcProtocolError,
                "import name normalization does not match its display value",
            ));
        }
    }
    if request.recursive && (request.name.is_some() || request.label.is_some()) {
        return Err(cli_error(
            ErrorCode::InvalidArgument,
            "recursive import cannot use --name or --label",
        ));
    }
    let ownership = if request.copy || request.storage_root.is_some() {
        Ownership::Managed
    } else {
        Ownership::External
    };
    let managed_root = match (&request.storage_root, ownership) {
        (Some(storage_root), Ownership::Managed) => {
            Some(prepare_storage_root(storage_root.as_path())?)
        }
        (None, Ownership::Managed) => Some(prepare_storage_root(
            load_effective_config(state)?.storage.as_path(),
        )?),
        _ => None,
    };
    let source = request.source_path.as_path().to_path_buf();
    let recursive = request.recursive;
    let sources = tokio::task::spawn_blocking(move || v1_import::discover(&source, recursive))
        .await
        .map_err(|error| {
            cli_error(
                ErrorCode::InternalError,
                format!("import discovery stopped unexpectedly: {error}"),
            )
        })?
        .map_err(|error| import_cli_error(&error, recursive))?;
    let mut batch = Vec::with_capacity(sources.len());
    let mut plan = Vec::with_capacity(sources.len());
    let mut submitted = Vec::with_capacity(sources.len());
    let created_at = now_timestamp();
    for source in sources {
        let source_path = canonical_or_internal(source)?;
        let name = if request.recursive {
            infer_import_name(&source_path)
                .map_err(|error| import_batch_cli_error(error, request.recursive))?
        } else {
            match &request.name {
                Some(name) => name.clone(),
                None => infer_import_name(&source_path)?,
            }
        };
        let storage_root = managed_root.clone().unwrap_or_else(|| source_path.clone());
        if ownership == Ownership::Managed {
            validate_import_storage_separation(&source_path, &storage_root)
                .map_err(|error| import_batch_cli_error(error, request.recursive))?;
        }
        let task = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Import,
            model_id: None,
            parent_task_id: None,
            import_ownership: Some(ownership),
            created_at: created_at.clone(),
        };
        let input = TaskInput::Import {
            source_path: source_path.clone(),
            name: name.clone(),
            label: request
                .label
                .as_ref()
                .map(|label| label.as_str().to_owned()),
            ownership,
            storage_root: storage_root.clone(),
            replace: request.replace,
        };
        plan.push(ImportPlanItem {
            source_path: source_path.clone(),
            name: name.display().to_owned(),
            label: request
                .label
                .as_ref()
                .map(|label| label.as_str().to_owned()),
            ownership,
            copy: ownership == Ownership::Managed,
            storage_root: storage_root.clone(),
        });
        submitted.push(ImportSubmittedItem {
            task_id: task.task_id.clone(),
            model_id: (),
            name: name.display().to_owned(),
            source_path,
            ownership,
            storage_root,
        });
        batch.push(NewImportTask { task, input });
    }

    let result = IpcResult::Documents(vec![
        OutputDocument::ImportPlan(ImportPlanEnvelope {
            schema_version: SchemaVersion::V2,
            kind: ImportPlanKind::Value,
            data: ImportPlanData { items: plan },
        }),
        OutputDocument::ImportSubmitted(ImportSubmittedEnvelope {
            schema_version: SchemaVersion::V2,
            kind: ImportSubmittedKind::Value,
            data: ImportSubmittedData {
                items: submitted,
                background: request.background,
            },
        }),
    ]);
    ensure_success_response_fits(request_id, &result)?;

    let _submission = state.submission.lock().await;
    ensure_accepting_submissions(state)?;
    let mut registry = state.registry.lock().await;
    registry
        .create_import_batch(&batch)
        .map_err(registry_error)?;
    drop(registry);
    state.changed.notify_waiters();
    Ok(result)
}

async fn show_model(state: &Arc<State>, request: ExactModelParams) -> Result<IpcResult, CliError> {
    let registry = state.registry.lock().await;
    let model = registry.model(&request.model_id).map_err(registry_error)?;
    let latest = latest_task_for_model(&registry, &model)?;
    let input = registry
        .task_input(&latest.task_id)
        .map_err(registry_error)?;
    let mut detail = model_detail(&model, &latest, &input);
    enrich_model_detail_source(&registry, &mut detail)?;
    Ok(IpcResult::Document(Box::new(OutputDocument::ModelInfo(
        ModelInfoEnvelope {
            schema_version: SchemaVersion::V2,
            kind: ModelInfoKind::Value,
            data: ModelInfoData {
                scope: OutputScope::Local,
                remote_peer_id: None,
                model: detail,
            },
        },
    ))))
}

async fn show_task(state: &Arc<State>, request: ExactTaskParams) -> Result<IpcResult, CliError> {
    let (mut document, task_id, files_page_complete, files_next_cursor) = {
        let registry = state.registry.lock().await;
        let task = registry.task(&request.task_id).map_err(registry_error)?;
        let input = registry.task_input(&task.task_id).map_err(registry_error)?;
        let (files, files_page_complete, files_next_cursor) =
            task_files_for_document(&registry, &task)?;
        let model = task
            .model_id
            .as_ref()
            .map(|model_id| registry.model(model_id))
            .transpose()
            .map_err(registry_error)?;
        let task_id = task.task_id.clone();
        (
            task_info_document(&task, &input, model.as_ref(), &files),
            task_id,
            files_page_complete,
            files_next_cursor,
        )
    };
    set_task_files_page(&mut document, files_page_complete, files_next_cursor);
    apply_live_file_metrics(state, &task_id, &mut document).await;
    Ok(IpcResult::Document(Box::new(document)))
}

async fn logout(state: &Arc<State>, request: AuthLogoutParams) -> Result<IpcResult, CliError> {
    let _changes = state.source_changes.lock().await;
    let result = state.remote.logout(&state.registry, request).await;
    let cleanup = sources::prune_logged_out(state).await;
    let result = result?;
    let peer_ids = match &result {
        IpcResult::Document(document) => match document.as_ref() {
            OutputDocument::LogoutResult(envelope) => envelope
                .data
                .items
                .iter()
                .map(|item| item.node_id.clone())
                .collect::<BTreeSet<_>>(),
            _ => {
                return Err(cli_error(
                    ErrorCode::InternalError,
                    "logout returned an incompatible output document",
                ));
            }
        },
        _ => {
            return Err(cli_error(
                ErrorCode::InternalError,
                "logout returned an incompatible IPC result",
            ));
        }
    };
    stop_logged_out_peer_tasks(state, &peer_ids).await?;
    cleanup?;
    Ok(result)
}

async fn stop_logged_out_peer_tasks(
    state: &Arc<State>,
    peer_ids: &BTreeSet<modelship_core::v1::domain::NodeId>,
) -> Result<(), CliError> {
    let candidates = state
        .registry
        .lock()
        .await
        .tasks()
        .map_err(registry_error)?
        .into_iter()
        .filter(|task| {
            task.status.is_active()
                && matches!(task.kind, TaskKind::Pull | TaskKind::Push)
                && task
                    .remote_peer_id
                    .as_ref()
                    .is_some_and(|peer_id| peer_ids.contains(peer_id))
        })
        .map(|task| task.task_id)
        .collect::<Vec<_>>();

    for task_id in candidates {
        let final_task = {
            let mut registry = state.registry.lock().await;
            let task = registry.task(&task_id).map_err(registry_error)?;
            if !task.status.is_active()
                || !task
                    .remote_peer_id
                    .as_ref()
                    .is_some_and(|peer_id| peer_ids.contains(peer_id))
            {
                continue;
            }
            if task.kind == TaskKind::Push {
                if task.remote_commit_status.as_deref() == Some("pending")
                    || task.status == TaskStatus::Committing
                {
                    registry
                        .fail_modelship_push_remote(
                            &task.task_id,
                            task.state_version,
                            "unknown",
                            task.remote_cancel_pending,
                            ErrorCode::RemoteCommitUnknown,
                            "logout interrupted receipt reconciliation after commit was sent",
                            true,
                            Some(
                                "Log in again and retry the task to reconcile the original operation.",
                            ),
                            &now_timestamp(),
                        )
                        .map_err(registry_error)?
                } else {
                    let pending = registry
                        .mark_modelship_push_cancel_pending(
                            &task.task_id,
                            task.state_version,
                            &now_timestamp(),
                        )
                        .map_err(registry_error)?;
                    registry
                        .confirm_modelship_push_canceled(
                            &pending.task_id,
                            pending.state_version,
                            true,
                            &now_timestamp(),
                        )
                        .map_err(registry_error)?
                }
            } else {
                registry
                    .transition_task(
                        &task.task_id,
                        &TaskTransition {
                            expected_status: task.status,
                            expected_version: task.state_version,
                            next_status: TaskStatus::Canceled,
                            changed_at: now_timestamp(),
                            error_code: None,
                            error_message: None,
                            error_retryable: None,
                            error_action: None,
                        },
                    )
                    .map_err(registry_error)?
            }
        };
        signal_task_stop(state, &task_id, final_task.status).await;
        if final_task.kind == TaskKind::Push {
            remote_push::release_local_export(state, &task_id).await;
        }
    }
    state.changed.notify_waiters();
    Ok(())
}

async fn cancel_task(
    state: &Arc<State>,
    request_id: &RequestId,
    request: ExactTaskParams,
) -> Result<IpcResult, CliError> {
    let _decision = lock_task_commit(state, &request.task_id).await;
    let mut registry = state.registry.lock().await;
    let task = registry.task(&request.task_id).map_err(registry_error)?;
    if task.status == TaskStatus::Failed {
        return Err(cli_error(
            ErrorCode::TaskNotCancelable,
            "selected task is failed and cannot be canceled",
        ));
    }
    let changed = task.status.is_active();
    let changed_at = now_timestamp();
    let input = registry.task_input(&task.task_id).map_err(registry_error)?;
    if changed && task.kind == TaskKind::Push {
        drop(registry);
        return cancel_modelship_push_task(state, request_id, task, input).await;
    }
    let mut preview = task.clone();
    if changed {
        preview.status = TaskStatus::Canceled;
        preview.state_version += 1;
        preview.updated_at.clone_from(&changed_at);
        preview.finished_at = Some(changed_at.clone());
        preview.heartbeat_at = None;
        preview.error_code = None;
        preview.error_message = None;
        preview.error_retryable = None;
        preview.error_action = None;
    }
    let preview_result = task_action_result(&preview, &input, changed);
    ensure_success_response_fits(request_id, &preview_result)?;
    let task = if changed {
        registry
            .transition_task(
                &task.task_id,
                &TaskTransition {
                    expected_status: task.status,
                    expected_version: task.state_version,
                    next_status: TaskStatus::Canceled,
                    changed_at: changed_at.clone(),
                    error_code: None,
                    error_message: None,
                    error_retryable: None,
                    error_action: None,
                },
            )
            .map_err(registry_error)?
    } else {
        task
    };
    if changed && task.kind == TaskKind::Pull && task.remote_peer_id.is_none() {
        let _ = registry.update_current_source_attempt(
            &task.task_id,
            SourceAttemptStatus::Failed,
            &now_timestamp(),
            Some((ErrorCode::StateConflict, "pull task was canceled")),
        );
    }
    drop(registry);
    if changed {
        signal_task_stop(state, &task.task_id, task.status).await;
    }
    state.changed.notify_waiters();
    let result = task_action_result(&task, &input, changed);
    Ok(result)
}

async fn lock_task_commit(state: &State, task_id: &TaskId) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = {
        let mut locks = state.task_commit_locks.lock().await;
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(task_id).and_then(Weak::upgrade) {
            lock
        } else {
            let lock = Arc::new(Mutex::new(()));
            locks.insert(task_id.clone(), Arc::downgrade(&lock));
            lock
        }
    };
    lock.lock_owned().await
}

#[allow(clippy::too_many_lines)]
async fn cancel_modelship_push_task(
    state: &Arc<State>,
    request_id: &RequestId,
    task: TaskRecord,
    input: TaskInput,
) -> Result<IpcResult, CliError> {
    let TaskInput::ModelshipPush(details) = &input else {
        return Err(cli_error(
            ErrorCode::InternalError,
            "push task lost its immutable input",
        ));
    };
    let mut preview = task.clone();
    preview.status = TaskStatus::Canceled;
    preview.state_version += 2;
    preview.remote_commit_status = Some("not_committed".to_owned());
    preview.remote_cancel_pending = true;
    preview.updated_at = now_timestamp();
    preview.finished_at = Some(preview.updated_at.clone());
    preview.heartbeat_at = None;
    ensure_success_response_fits(request_id, &task_action_result(&preview, &input, true))?;

    let (current, transfer) = {
        let mut registry = state.registry.lock().await;
        let current = registry.task(&task.task_id).map_err(registry_error)?;
        if current.kind != TaskKind::Push || !current.status.is_active() {
            let changed = current.status != task.status;
            return Ok(task_action_result(&current, &input, changed));
        }
        let transfer = registry
            .modelship_push_reconciliation_context(&current.task_id)
            .map_err(registry_error)?;
        let current = registry
            .mark_modelship_push_cancel_pending(
                &current.task_id,
                current.state_version,
                &now_timestamp(),
            )
            .map_err(registry_error)?;
        (current, transfer)
    };
    state.changed.notify_waiters();
    signal_task_stop(state, &current.task_id, TaskStatus::Canceled).await;

    let commit_was_sent = current.remote_commit_status.as_deref() == Some("pending")
        || current.status == TaskStatus::Committing
        || transfer
            .as_ref()
            .is_some_and(|context| context.commit_may_have_been_sent);
    let Some(context) = transfer else {
        let canceled = state
            .registry
            .lock()
            .await
            .confirm_modelship_push_canceled(
                &current.task_id,
                current.state_version,
                true,
                &now_timestamp(),
            )
            .map_err(registry_error)?;
        state.changed.notify_waiters();
        remote_push::release_local_export(state, &current.task_id).await;
        return Ok(task_action_result(&canceled, &input, true));
    };

    let remote = details.remote_peer_id.to_string();
    let response = state
        .remote
        .cancel_modelship_transfer(
            &state.registry,
            &remote,
            &context.transfer_id,
            &details.operation_id,
            &context.content_digest,
            context.total_files,
        )
        .await;
    let final_task = match response {
        Ok(status) if matches!(status.state.as_str(), "canceled" | "expired") => state
            .registry
            .lock()
            .await
            .confirm_modelship_push_canceled(
                &current.task_id,
                current.state_version,
                false,
                &now_timestamp(),
            )
            .map_err(registry_error)?,
        Ok(status) if status.state == "completed" => {
            let receipt = status
                .receipt
                .ok_or_else(|| {
                    cli_error(
                        ErrorCode::RemoteProtocolMismatch,
                        "completed transfer omitted its immutable receipt",
                    )
                })?
                .into_receipt();
            state
                .registry
                .lock()
                .await
                .reconcile_modelship_push_receipt(&current.task_id, current.state_version, &receipt)
                .map_err(registry_error)?
        }
        Ok(status) if matches!(status.state.as_str(), "verifying" | "committing" | "failed") => {
            fail_push_commit_unknown(
                state,
                &current,
                format!(
                    "destination commit could not be canceled and is in {} state",
                    status.state
                ),
                true,
            )
            .await?
        }
        Ok(status) => {
            if commit_was_sent {
                fail_push_commit_unknown(
                    state,
                    &current,
                    format!(
                        "destination returned {} while canceling a pending commit",
                        status.state
                    ),
                    true,
                )
                .await?
            } else {
                state
                    .registry
                    .lock()
                    .await
                    .confirm_modelship_push_canceled(
                        &current.task_id,
                        current.state_version,
                        true,
                        &now_timestamp(),
                    )
                    .map_err(registry_error)?
            }
        }
        Err(error) => {
            if commit_was_sent {
                fail_push_commit_unknown(
                    state,
                    &current,
                    format!(
                        "destination commit result is unknown after cancel failed: {}",
                        error.message
                    ),
                    true,
                )
                .await?
            } else {
                state
                    .registry
                    .lock()
                    .await
                    .confirm_modelship_push_canceled(
                        &current.task_id,
                        current.state_version,
                        true,
                        &now_timestamp(),
                    )
                    .map_err(registry_error)?
            }
        }
    };
    state.changed.notify_waiters();
    remote_push::release_local_export(state, &current.task_id).await;
    Ok(task_action_result(&final_task, &input, true))
}

async fn fail_push_commit_unknown(
    state: &Arc<State>,
    task: &TaskRecord,
    message: String,
    remote_cancel_pending: bool,
) -> Result<TaskRecord, CliError> {
    state
        .registry
        .lock()
        .await
        .fail_modelship_push_remote(
            &task.task_id,
            task.state_version,
            "unknown",
            remote_cancel_pending,
            ErrorCode::RemoteCommitUnknown,
            &message,
            true,
            Some("Retry the task to reconcile the original operation."),
            &now_timestamp(),
        )
        .map_err(registry_error)
}

#[allow(clippy::too_many_lines)]
async fn retry_task(state: &Arc<State>, request: ExactRetryParams) -> Result<IpcResult, CliError> {
    let _submission = state.submission.lock().await;
    ensure_accepting_submissions(state)?;
    {
        let registry = state.registry.lock().await;
        if !task_retryable(&registry.task(&request.task_id).map_err(registry_error)?) {
            return Err(cli_error(
                ErrorCode::TaskNotRetryable,
                "selected task is not retryable",
            ));
        }
    }
    wait_for_task_executor_exit(state, &request.task_id).await?;
    // Cancellation may still be finishing its own cleanup after the executor exits.
    let _decision = lock_task_commit(state, &request.task_id).await;
    let mut registry = state.registry.lock().await;
    let parent = registry.task(&request.task_id).map_err(registry_error)?;
    if !task_retryable(&parent) {
        return Err(cli_error(
            ErrorCode::TaskNotRetryable,
            "selected task is not retryable",
        ));
    }
    let children = registry
        .task_children(&parent.task_id)
        .map_err(registry_error)?;
    if !children.is_empty() {
        let tasks = registry.tasks().map_err(registry_error)?;
        let alternative = newest_descendant_leaf(&parent.task_id, &tasks)
            .unwrap_or_else(|| children.last().expect("children are not empty"));
        let mut error = cli_error(
            ErrorCode::StateConflict,
            "selected task already has a retry child",
        );
        error.action = Some(format!(
            "modelship task --task-id {} --watch",
            alternative.task_id
        ));
        error.details.insert(
            "alternative_actions".to_owned(),
            json!([
                format!("modelship show {}", alternative.task_id),
                format!("modelship task --task-id {} --watch", alternative.task_id),
                format!("modelship task --task-id {} --retry", alternative.task_id)
            ]),
        );
        return Err(error);
    }
    let mut input = registry
        .task_input(&parent.task_id)
        .map_err(registry_error)?;
    let remote_peer_id = match &input {
        TaskInput::ModelshipPull(details) => Some(&details.remote_peer_id),
        TaskInput::ModelshipPush(details) => Some(&details.remote_peer_id),
        _ => None,
    };
    if let Some(remote_peer_id) = remote_peer_id
        && registry
            .active_client_session(remote_peer_id, &now_timestamp())
            .map_err(registry_error)?
            .is_none()
    {
        return Err(cli_error(
            ErrorCode::AuthRequired,
            "the remote peer has no active local session; run `modelship login`",
        ));
    }
    let manifest = matches!(&input, TaskInput::Pull { .. })
        .then(|| registry.task_files(&parent.task_id))
        .transpose()
        .map_err(registry_error)?
        .map(|files| {
            files
                .into_iter()
                .map(|file| file.manifest)
                .collect::<Vec<_>>()
        });
    let task = NewTask {
        task_id: TaskId::new(),
        kind: parent.kind,
        model_id: if matches!(&input, TaskInput::ModelshipPull(..)) {
            None
        } else {
            parent.model_id
        },
        parent_task_id: Some(parent.task_id),
        import_ownership: parent.import_ownership,
        created_at: now_timestamp(),
    };
    if let TaskInput::Pull {
        source,
        staging_key,
        storage_root,
        ..
    } = &mut input
        && request.fresh
    {
        let old = storage_root
            .as_path()
            .join(".modelship-staging-v1")
            .join(staging_key.as_str())
            .join(source.as_str());
        if old.exists() {
            fs::remove_dir_all(&old).map_err(|source_error| {
                cli_error(
                    ErrorCode::PathNotWritable,
                    format!("cannot discard staging {}: {source_error}", old.display()),
                )
            })?;
        }
        *staging_key = new_staging_key(&task.task_id);
    }
    if let TaskInput::ModelshipPull(details) = &mut input {
        details.preparation_generation =
            details
                .preparation_generation
                .checked_add(1)
                .ok_or_else(|| {
                    cli_error(
                        ErrorCode::StateConflict,
                        "remote pull preparation generation overflowed",
                    )
                })?;
        if request.fresh {
            let old =
                remote_pull::modelship_staging_path(&details.storage_root, &details.staging_key);
            match fs::remove_dir_all(&old) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(cli_error(
                        ErrorCode::PathNotWritable,
                        format!("cannot discard staging {}: {error}", old.display()),
                    ));
                }
            }
            details.staging_key = new_staging_key(&task.task_id);
        }
    }
    if let TaskInput::ModelshipPush(details) = &mut input {
        details.preparation_generation =
            details
                .preparation_generation
                .checked_add(1)
                .ok_or_else(|| {
                    cli_error(
                        ErrorCode::StateConflict,
                        "push preparation generation overflowed",
                    )
                })?;
        if request.fresh {
            details.staging_key = new_staging_key(&task.task_id);
        }
    }
    match (&input, manifest) {
        (TaskInput::Pull { source, .. }, Some(manifest)) => {
            let attempts = [SourceAttempt::pending(1, *source, false)];
            registry
                .create_pull_task_with_manifest(&task, &input, &manifest, &attempts)
                .map_err(registry_error)?;
        }
        (TaskInput::ModelshipPull(..), None) => registry
            .create_modelship_pull_task(&task, &input)
            .map_err(registry_error)?,
        (TaskInput::ModelshipPush(..), None) => registry
            .create_modelship_push_task(&task, &input)
            .map_err(registry_error)?,
        (TaskInput::Import { .. }, None) => registry
            .create_task_with_input(&task, &input)
            .map_err(registry_error)?,
        _ => {
            return Err(cli_error(
                ErrorCode::InternalError,
                "retry input and persisted manifest are inconsistent",
            ));
        }
    }
    let record = registry.task(&task.task_id).map_err(registry_error)?;
    drop(registry);
    state.changed.notify_waiters();
    Ok(IpcResult::Document(Box::new(task_submitted_document(
        &record,
        &input,
        request.background,
    ))))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StagingIdentity {
    storage_root: CanonicalPath,
    staging_key: String,
    staging_path: CanonicalPath,
}

#[derive(Debug, Clone)]
struct TaskDeletionPlan {
    task: TaskRecord,
    staging: Option<StagingIdentity>,
    staging_existed: bool,
    staging_action: StagingAction,
    staging_bytes_estimate: u64,
    model_registration: ModelRegistrationAction,
    model_latest_task_id: Option<TaskId>,
    blocking_reasons: Vec<TaskDeleteBlockingReason>,
    plan_digest: String,
}

async fn delete_task(state: &Arc<State>, request: TaskDeleteParams) -> Result<IpcResult, CliError> {
    if request.dry_run != request.expected_state_version.is_none() {
        return Err(cli_error(
            ErrorCode::InvalidArgument,
            "task.delete preview must omit expected_state_version and commit must provide it",
        ));
    }
    let _submission = state.submission.lock().await;
    ensure_accepting_submissions(state)?;

    if let Some(intent) = state
        .registry
        .lock()
        .await
        .committed_task_delete_intent(&request.task_id)
        .map_err(registry_error)?
    {
        return Ok(task_deleted_result(&intent, false));
    }

    let initial = build_task_deletion_plan(state, &request.task_id, None).await?;
    if request.dry_run {
        return Ok(task_delete_plan_result(&initial));
    }
    if request.expected_state_version != Some(initial.task.state_version) {
        return Err(task_delete_state_conflict(&initial.task.task_id));
    }
    ensure_task_delete_unblocked(&initial)?;

    let _staging = match initial.staging.as_ref() {
        Some(identity) => Some(lock_staging(state, identity).await),
        None => None,
    };
    let plan = build_task_deletion_plan(state, &request.task_id, initial.staging.as_ref()).await?;
    if request.expected_state_version != Some(plan.task.state_version)
        || plan.plan_digest != initial.plan_digest
    {
        return Err(task_delete_state_conflict(&plan.task.task_id));
    }
    ensure_task_delete_unblocked(&plan)?;

    let existing = state
        .registry
        .lock()
        .await
        .unfinished_task_delete_intent(&plan.task.task_id)
        .map_err(registry_error)?;
    let intent = if let Some(intent) = existing {
        if intent.plan_digest != plan.plan_digest {
            return Err(task_delete_state_conflict(&plan.task.task_id));
        }
        intent
    } else {
        let created_at = now_timestamp();
        state
            .registry
            .lock()
            .await
            .prepare_delete_intent(&NewTaskDeleteIntent {
                intent_id: DeleteIntentId::new(),
                operation: DeleteOperation::TaskDelete,
                task_id: Some(plan.task.task_id.clone()),
                storage_root: plan.staging.as_ref().map(|item| item.storage_root.clone()),
                staging_key: plan.staging.as_ref().map(|item| item.staging_key.clone()),
                staging_path: plan.staging.as_ref().map(|item| item.staging_path.clone()),
                task_state: Some(plan.task.status),
                task_state_version: Some(plan.task.state_version),
                staging_existed: plan.staging_existed,
                staging_action: plan.staging_action,
                model_registration: Some(plan.model_registration),
                plan_digest: plan.plan_digest.clone(),
                created_at,
            })
            .map_err(registry_error)?
    };
    log_delete_event(state, "task_delete_prepared", &intent, None);

    let committed = execute_task_delete_intent(state, intent, Some(&plan)).await?;
    state.changed.notify_waiters();
    Ok(task_deleted_result(&committed, true))
}

#[allow(clippy::too_many_lines)]
async fn build_task_deletion_plan(
    state: &Arc<State>,
    task_id: &TaskId,
    owned_staging: Option<&StagingIdentity>,
) -> Result<TaskDeletionPlan, CliError> {
    let worker_running = state.task_stops.lock().await.contains_key(task_id);
    let (
        task,
        input,
        tasks,
        inputs,
        model_registration,
        model_latest_task_id,
        unfinished,
        transfer_blocked,
    ) = {
        let registry = state.registry.lock().await;
        let task = registry.task(task_id).map_err(registry_error)?;
        let input = registry.task_input(task_id).map_err(registry_error)?;
        let task_rows = registry.tasks_with_inputs().map_err(registry_error)?;
        let tasks = task_rows
            .iter()
            .map(|(task, _)| task.clone())
            .collect::<Vec<_>>();
        let inputs = task_rows
            .into_iter()
            .map(|(task, input)| (task.task_id, input))
            .collect::<BTreeMap<_, _>>();
        let model_registration = registry
            .task_delete_model_registration(task_id)
            .map_err(registry_error)?;
        let model_latest_task_id = registry
            .task_delete_model_latest_task_id(task_id)
            .map_err(registry_error)?;
        let unfinished = registry
            .unfinished_delete_intents()
            .map_err(registry_error)?;
        let transfer_blocked = registry
            .task_delete_transfer_blocked(task_id)
            .map_err(registry_error)?;
        (
            task,
            input,
            tasks,
            inputs,
            model_registration,
            model_latest_task_id,
            unfinished,
            transfer_blocked,
        )
    };
    let staging = task_staging_identity(&task, &input)?;
    let mut blocking = Vec::new();
    if !matches!(task.status, TaskStatus::Failed | TaskStatus::Canceled) {
        push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::StateNotTerminal);
    }

    let descendants = task_descendants(&task.task_id, &tasks);
    if !descendants.is_empty() {
        push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::HasChildren);
    }
    if descendants.iter().any(|item| item.status.is_active()) {
        push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::ActiveDescendant);
    }
    if worker_running {
        push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::WorkerRunning);
    }
    if transfer_blocked {
        push_blocking_reason(
            &mut blocking,
            TaskDeleteBlockingReason::ModelReferenceConflict,
        );
    }
    if task_has_commit_journal(staging.as_ref(), &task.task_id)? {
        push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::JournalPending);
    }

    let mut staging_references = Vec::new();
    if let Some(identity) = &staging {
        for other in &tasks {
            if other.task_id == task.task_id {
                continue;
            }
            let other_input = inputs.get(&other.task_id).ok_or_else(|| {
                cli_error(
                    ErrorCode::InternalError,
                    format!("task {} has no decoded input", other.task_id),
                )
            })?;
            if task_staging_identity(other, other_input)?.as_ref() == Some(identity) {
                staging_references.push(other.clone());
            }
        }
        if staging_references
            .iter()
            .any(|item| item.status.is_active() || item.error_retryable == Some(true))
        {
            push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::SharedStagingInUse);
        }
        if unfinished.iter().any(|intent| {
            intent.task_id.as_ref() != Some(&task.task_id)
                && intent.storage_root.as_ref() == Some(&identity.storage_root)
                && intent.staging_key.as_deref() == Some(identity.staging_key.as_str())
        }) {
            push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::ActiveIntent);
        }
        if owned_staging != Some(identity) && staging_lock_is_held(state, identity).await {
            push_blocking_reason(&mut blocking, TaskDeleteBlockingReason::ActiveIntent);
        }
    }

    let (staging_existed, staging_bytes_estimate) = match &staging {
        Some(identity) => inspect_staging(identity)?,
        None => (false, 0),
    };
    let staging_action = match (&staging, staging_references.is_empty(), staging_existed) {
        (None, _, _) => StagingAction::NotApplicable,
        (Some(_), false, _) => StagingAction::PreservedShared,
        (Some(_), true, true) => StagingAction::Deleted,
        (Some(_), true, false) => StagingAction::AlreadyAbsent,
    };
    let staging_bytes_estimate = if staging_action == StagingAction::Deleted {
        staging_bytes_estimate
    } else {
        0
    };
    let plan_digest = task_delete_plan_digest(
        &task,
        &descendants,
        &staging_references,
        staging.as_ref(),
        model_registration,
        model_latest_task_id.as_ref(),
    );
    Ok(TaskDeletionPlan {
        task,
        staging,
        staging_existed,
        staging_action,
        staging_bytes_estimate,
        model_registration,
        model_latest_task_id,
        blocking_reasons: blocking,
        plan_digest,
    })
}

fn push_blocking_reason(
    reasons: &mut Vec<TaskDeleteBlockingReason>,
    reason: TaskDeleteBlockingReason,
) {
    if !reasons.contains(&reason) {
        reasons.push(reason);
    }
}

fn task_staging_identity(
    task: &TaskRecord,
    input: &TaskInput,
) -> Result<Option<StagingIdentity>, CliError> {
    let (storage_root, staging_key) = match input {
        TaskInput::Pull {
            storage_root,
            staging_key,
            ..
        } => (storage_root.clone(), staging_key.clone()),
        TaskInput::ModelshipPull(details) => {
            (details.storage_root.clone(), details.staging_key.clone())
        }
        TaskInput::ModelshipPush(details) => {
            (details.storage_root.clone(), details.staging_key.clone())
        }
        TaskInput::ModelshipReceive(details) => {
            (details.storage_root.clone(), details.staging_key.clone())
        }
        TaskInput::Import {
            ownership: Ownership::Managed,
            storage_root,
            ..
        } => (storage_root.clone(), task.task_id.to_string()),
        TaskInput::Import {
            ownership: Ownership::External,
            ..
        } => return Ok(None),
    };
    if staging_key.is_empty()
        || matches!(staging_key.as_str(), "." | "..")
        || Path::new(&staging_key).components().count() != 1
        || staging_key.contains('/')
    {
        return Err(cli_error(
            ErrorCode::PathOutsideRoot,
            format!("task {} has an unsafe staging key", task.task_id),
        ));
    }
    let staging_path = CanonicalPath::new(
        storage_root
            .as_path()
            .join(".modelship-staging-v1")
            .join(&staging_key),
    )
    .map_err(|error| cli_error(ErrorCode::PathOutsideRoot, error.to_string()))?;
    let identity = StagingIdentity {
        storage_root,
        staging_key,
        staging_path,
    };
    validate_staging_identity(&identity)?;
    Ok(Some(identity))
}

fn task_descendants<'a>(task_id: &TaskId, tasks: &'a [TaskRecord]) -> Vec<&'a TaskRecord> {
    let mut parents = BTreeSet::from([task_id.clone()]);
    let mut descendants = Vec::new();
    loop {
        let next = tasks
            .iter()
            .filter(|task| {
                !parents.contains(&task.task_id)
                    && task
                        .parent_task_id
                        .as_ref()
                        .is_some_and(|parent| parents.contains(parent))
            })
            .collect::<Vec<_>>();
        if next.is_empty() {
            break;
        }
        for task in &next {
            parents.insert(task.task_id.clone());
        }
        descendants.extend(next);
    }
    descendants.sort_by(|left, right| left.task_id.cmp(&right.task_id));
    descendants
}

fn task_delete_plan_digest(
    task: &TaskRecord,
    descendants: &[&TaskRecord],
    staging_references: &[TaskRecord],
    staging: Option<&StagingIdentity>,
    model_registration: ModelRegistrationAction,
    model_latest_task_id: Option<&TaskId>,
) -> String {
    let mut digest = Sha256::new();
    digest_frame(&mut digest, "task", task.task_id.as_str());
    digest_frame(&mut digest, "state", task.status.as_str());
    digest_frame(&mut digest, "version", &task.state_version.to_string());
    digest_frame(
        &mut digest,
        "model",
        task.model_id.as_ref().map_or("", ModelId::as_str),
    );
    digest_frame(&mut digest, "registration", model_registration.as_str());
    digest_frame(
        &mut digest,
        "model_latest",
        model_latest_task_id.map_or("", TaskId::as_str),
    );
    if let Some(staging) = staging {
        digest_frame(&mut digest, "root", staging.storage_root.as_str());
        digest_frame(&mut digest, "key", &staging.staging_key);
        digest_frame(&mut digest, "path", staging.staging_path.as_str());
    } else {
        digest_frame(&mut digest, "staging", "none");
    }
    for child in descendants {
        digest_frame(&mut digest, "child", child.task_id.as_str());
        digest_frame(&mut digest, "child_state", child.status.as_str());
        digest_frame(
            &mut digest,
            "child_version",
            &child.state_version.to_string(),
        );
    }
    let mut references = staging_references.iter().collect::<Vec<_>>();
    references.sort_by(|left, right| left.task_id.cmp(&right.task_id));
    for reference in references {
        digest_frame(&mut digest, "reference", reference.task_id.as_str());
        digest_frame(&mut digest, "reference_state", reference.status.as_str());
        digest_frame(
            &mut digest,
            "reference_retryable",
            match reference.error_retryable {
                Some(true) => "true",
                Some(false) => "false",
                None => "none",
            },
        );
    }
    format!("{:x}", digest.finalize())
}

fn digest_frame(digest: &mut Sha256, label: &str, value: &str) {
    digest.update(label.len().to_be_bytes());
    digest.update(label.as_bytes());
    digest.update(value.len().to_be_bytes());
    digest.update(value.as_bytes());
}

fn task_has_commit_journal(
    staging: Option<&StagingIdentity>,
    task_id: &TaskId,
) -> Result<bool, CliError> {
    let Some(staging) = staging else {
        return Ok(false);
    };
    v1_commit::load_journals(staging.storage_root.as_path())
        .map(|journals| {
            journals
                .iter()
                .any(|(_, journal)| &journal.task_id == task_id)
        })
        .map_err(|error| {
            cli_error(
                ErrorCode::CommitRecoveryRequired,
                format!("cannot inspect commit journals for task {task_id}: {error}"),
            )
        })
}

fn validate_staging_identity(identity: &StagingIdentity) -> Result<(), CliError> {
    let expected_root = identity
        .storage_root
        .as_path()
        .join(".modelship-staging-v1");
    let expected_path = expected_root.join(&identity.staging_key);
    if identity.staging_path.as_path() != expected_path
        || !identity
            .storage_root
            .is_strict_ancestor_of(&identity.staging_path)
        || identity.staging_path.as_path() == expected_root
    {
        return Err(cli_error(
            ErrorCode::PathOutsideRoot,
            format!("unsafe staging path {}", identity.staging_path),
        ));
    }
    reject_delete_symlink_components(identity.storage_root.as_path(), &expected_path)?;
    match identity.storage_root.as_path().canonicalize() {
        Ok(canonical) if canonical != identity.storage_root.as_path() => {
            return Err(cli_error(
                ErrorCode::PathOutsideRoot,
                format!("storage root changed identity: {}", identity.storage_root),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(cli_error(
                ErrorCode::PathOutsideRoot,
                format!(
                    "cannot resolve storage root {}: {error}",
                    identity.storage_root
                ),
            ));
        }
    }
    Ok(())
}

fn reject_delete_symlink_components(root: &Path, path: &Path) -> Result<(), CliError> {
    if !root.is_absolute() || !path.starts_with(root) {
        return Err(cli_error(
            ErrorCode::PathOutsideRoot,
            format!("staging path is outside storage root: {}", path.display()),
        ));
    }
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component.as_os_str());
        match current.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(cli_error(
                    ErrorCode::SymlinkNotAllowed,
                    format!(
                        "staging path contains a symbolic link: {}",
                        current.display()
                    ),
                ));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(cli_error(
                    ErrorCode::PathOutsideRoot,
                    format!("staging ancestor is not a directory: {}", current.display()),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(error) => {
                return Err(cli_error(
                    ErrorCode::PathOutsideRoot,
                    format!("cannot inspect staging path {}: {error}", current.display()),
                ));
            }
        }
    }
    Ok(())
}

fn inspect_staging(identity: &StagingIdentity) -> Result<(bool, u64), CliError> {
    validate_staging_identity(identity)?;
    match identity.staging_path.as_path().symlink_metadata() {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(cli_error(
            ErrorCode::SymlinkNotAllowed,
            format!("staging path is a symbolic link: {}", identity.staging_path),
        )),
        Ok(metadata) if !metadata.is_dir() => Err(cli_error(
            ErrorCode::PathOutsideRoot,
            format!("staging path is not a directory: {}", identity.staging_path),
        )),
        Ok(_) => directory_size(identity.staging_path.as_path())
            .map(|bytes| (true, bytes))
            .map_err(|error| {
                cli_error(
                    ErrorCode::TaskDeleteFailed,
                    format!("cannot inspect staging {}: {error}", identity.staging_path),
                )
            }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok((false, 0)),
        Err(error) => Err(cli_error(
            ErrorCode::TaskDeleteFailed,
            format!("cannot inspect staging {}: {error}", identity.staging_path),
        )),
    }
}

fn directory_size(path: &Path) -> io::Result<u64> {
    let mut total = 0_u64;
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let metadata = entry.path().symlink_metadata()?;
            if metadata.is_dir() && !metadata.file_type().is_symlink() {
                pending.push(entry.path());
            } else {
                total = total.saturating_add(metadata.len());
            }
        }
    }
    Ok(total)
}

async fn lock_staging(
    state: &State,
    identity: &StagingIdentity,
) -> tokio::sync::OwnedMutexGuard<()> {
    let key = staging_lock_key(identity);
    let lock = {
        let mut locks = state.staging_locks.lock().await;
        Arc::clone(locks.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
    };
    lock.lock_owned().await
}

async fn staging_lock_is_held(state: &State, identity: &StagingIdentity) -> bool {
    let lock = state
        .staging_locks
        .lock()
        .await
        .get(&staging_lock_key(identity))
        .cloned();
    lock.is_some_and(|lock| lock.try_lock().is_err())
}

fn staging_lock_key(identity: &StagingIdentity) -> String {
    format!("{}\0{}", identity.storage_root, identity.staging_key)
}

async fn execute_task_delete_intent(
    state: &Arc<State>,
    mut intent: TaskDeleteIntent,
    expected_plan: Option<&TaskDeletionPlan>,
) -> Result<TaskDeleteIntent, CliError> {
    let task_id = intent.task_id.clone().ok_or_else(|| {
        cli_error(
            ErrorCode::InternalError,
            format!("task delete intent {} has no task", intent.intent_id),
        )
    })?;
    if intent.status != DeleteIntentStatus::FilesDeleted {
        validate_task_delete_intent(state, &intent, expected_plan).await?;
        intent = state
            .registry
            .lock()
            .await
            .mark_delete_intent_deleting(&intent.intent_id, &now_timestamp())
            .map_err(registry_error)?;
        let physical = execute_intent_physical_phase(&intent);
        let (action, existed, bytes) = match physical {
            Ok(result) => result,
            Err(error) => {
                let message = error.message.clone();
                let _ = state.registry.lock().await.fail_delete_intent(
                    &intent.intent_id,
                    ErrorCode::TaskDeleteFailed,
                    &message,
                    &now_timestamp(),
                );
                log_delete_event(state, "task_delete_failed", &intent, Some(&message));
                return Err(task_delete_failed(&task_id, message));
            }
        };
        intent = state
            .registry
            .lock()
            .await
            .mark_delete_intent_files_deleted(
                &intent.intent_id,
                action,
                existed,
                bytes,
                &now_timestamp(),
            )
            .map_err(registry_error)?;
    }

    let plan = validate_task_delete_intent(state, &intent, expected_plan).await?;
    let committed = state
        .registry
        .lock()
        .await
        .commit_task_delete(
            &intent.intent_id,
            &intent.plan_digest,
            plan.model_latest_task_id.as_ref(),
            &now_timestamp(),
        )
        .map_err(registry_error)?;
    log_delete_event(state, "task_delete_committed", &committed, None);
    Ok(committed)
}

async fn validate_task_delete_intent(
    state: &Arc<State>,
    intent: &TaskDeleteIntent,
    expected_plan: Option<&TaskDeletionPlan>,
) -> Result<TaskDeletionPlan, CliError> {
    let task_id = intent.task_id.as_ref().ok_or_else(|| {
        cli_error(
            ErrorCode::InternalError,
            "task deletion intent has no task ID",
        )
    })?;
    let plan = build_task_deletion_plan(
        state,
        task_id,
        expected_plan.and_then(|plan| plan.staging.as_ref()),
    )
    .await?;
    // Old digests omit model_latest. They cannot prove this plan is still valid;
    // retain the intent and its original digest instead of upgrading it in place.
    if plan.plan_digest != intent.plan_digest || !plan.blocking_reasons.is_empty() {
        let message = format!("task {task_id} changed after its deletion intent was prepared");
        let _ = state.registry.lock().await.fail_delete_intent(
            &intent.intent_id,
            ErrorCode::StateConflict,
            &message,
            &now_timestamp(),
        );
        return Err(task_delete_state_conflict(task_id));
    }
    Ok(plan)
}

fn execute_intent_physical_phase(
    intent: &TaskDeleteIntent,
) -> Result<(StagingAction, bool, u64), CliError> {
    match intent.staging_action {
        StagingAction::NotApplicable => Ok((StagingAction::NotApplicable, false, 0)),
        StagingAction::PreservedShared => {
            Ok((StagingAction::PreservedShared, intent.staging_existed, 0))
        }
        StagingAction::Deleted | StagingAction::AlreadyAbsent => {
            let identity = intent_staging_identity(intent)?;
            let (existed, bytes) = inspect_staging(&identity)?;
            if !existed {
                return Ok((StagingAction::AlreadyAbsent, false, 0));
            }
            fs::remove_dir_all(identity.staging_path.as_path()).map_err(|error| {
                delete_physical_failed(
                    intent,
                    format!("cannot delete staging {}: {error}", identity.staging_path),
                )
            })?;
            match identity.staging_path.as_path().symlink_metadata() {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    Ok((StagingAction::Deleted, true, bytes))
                }
                Ok(_) => Err(delete_physical_failed(
                    intent,
                    format!(
                        "staging {} was recreated during deletion",
                        identity.staging_path
                    ),
                )),
                Err(error) => Err(delete_physical_failed(
                    intent,
                    format!(
                        "cannot verify staging deletion {}: {error}",
                        identity.staging_path
                    ),
                )),
            }
        }
    }
}

fn intent_staging_identity(intent: &TaskDeleteIntent) -> Result<StagingIdentity, CliError> {
    let identity = StagingIdentity {
        storage_root: intent.storage_root.clone().ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                format!("delete intent {} has no storage root", intent.intent_id),
            )
        })?,
        staging_key: intent.staging_key.clone().ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                format!("delete intent {} has no staging key", intent.intent_id),
            )
        })?,
        staging_path: intent.staging_path.clone().ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                format!("delete intent {} has no staging path", intent.intent_id),
            )
        })?,
    };
    validate_staging_identity(&identity)?;
    Ok(identity)
}

fn task_delete_plan_result(plan: &TaskDeletionPlan) -> IpcResult {
    IpcResult::Document(Box::new(OutputDocument::TaskDeletePlan(
        TaskDeletePlanEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TaskDeletePlanKind::Value,
            data: TaskDeletePlanData {
                task_id: plan.task.task_id.clone(),
                current_state: plan.task.status,
                state_version: u64::try_from(plan.task.state_version)
                    .expect("validated task state version fits u64"),
                generated_at: now_timestamp(),
                staging_path: plan.staging.as_ref().map(|item| item.staging_path.clone()),
                staging_existed: plan.staging_existed,
                staging_action: plan.staging_action,
                staging_bytes_estimate: plan.staging_bytes_estimate,
                model_registration: plan.model_registration,
                blocking_reasons: plan.blocking_reasons.clone(),
                changed: False,
            },
        },
    )))
}

fn task_deleted_result(intent: &TaskDeleteIntent, changed: bool) -> IpcResult {
    IpcResult::Document(Box::new(OutputDocument::TaskDeleted(TaskDeletedEnvelope {
        schema_version: SchemaVersion::V2,
        kind: TaskDeletedKind::Value,
        data: TaskDeletedData {
            task_id: intent
                .task_id
                .clone()
                .expect("committed task delete intent has a task ID"),
            previous_state: intent
                .task_state
                .expect("committed task delete intent has a task state"),
            deleted_at: intent
                .completed_at
                .clone()
                .expect("committed task delete intent has a completion time"),
            staging_path: intent.staging_path.clone(),
            staging_existed: intent.staging_existed,
            staging_action: intent.staging_action,
            staging_bytes_deleted: intent.staging_bytes_deleted,
            model_registration: intent
                .model_registration
                .expect("committed task delete intent has a model action"),
            changed,
        },
    })))
}

fn ensure_task_delete_unblocked(plan: &TaskDeletionPlan) -> Result<(), CliError> {
    let Some(reason) = plan.blocking_reasons.first() else {
        return Ok(());
    };
    let mut error = cli_error(
        ErrorCode::TaskNotDeletable,
        format!("task {} cannot be deleted", plan.task.task_id),
    );
    error
        .details
        .insert("reason".to_owned(), json!(reason.as_str()));
    error
        .details
        .insert("blocking_reasons".to_owned(), json!(&plan.blocking_reasons));
    Err(error)
}

fn task_delete_state_conflict(task_id: &TaskId) -> CliError {
    let mut error = cli_error(
        ErrorCode::StateConflict,
        format!("task {task_id} changed after deletion preview"),
    );
    error.details.insert("task_id".to_owned(), json!(task_id));
    error
}

fn task_delete_failed(task_id: &TaskId, message: impl Into<String>) -> CliError {
    let mut error = cli_error(ErrorCode::TaskDeleteFailed, message);
    error.details.insert("task_id".to_owned(), json!(task_id));
    error
}

fn delete_physical_failed(intent: &TaskDeleteIntent, message: impl Into<String>) -> CliError {
    let mut error = cli_error(ErrorCode::TaskDeleteFailed, message);
    error
        .details
        .insert("intent_id".to_owned(), json!(&intent.intent_id));
    if let Some(task_id) = &intent.task_id {
        error.details.insert("task_id".to_owned(), json!(task_id));
    }
    error
}

fn log_delete_event(state: &State, event: &str, intent: &TaskDeleteIntent, message: Option<&str>) {
    let record = json!({
        "event": event,
        "intent_id": intent.intent_id,
        "operation": intent.operation,
        "task_id": intent.task_id,
        "storage_root": intent.storage_root,
        "staging_key": intent.staging_key,
        "status": intent.status,
        "attempts": intent.attempts,
        "staging_action": intent.staging_action,
        "staging_bytes_deleted": intent.staging_bytes_deleted,
        "message": message,
    });
    let _ = append_log(&state.paths.log, &record.to_string());
}

async fn remove_plan(
    state: &Arc<State>,
    request_id: &RequestId,
    request: RemovePlanRequest,
) -> Result<IpcResult, CliError> {
    if request.limit == 0 || request.limit > MAX_PAGE_SIZE {
        return Err(cli_error(
            ErrorCode::InvalidArgument,
            format!("model.remove.plan limit must be 1..={MAX_PAGE_SIZE}"),
        ));
    }
    if request.cursor.is_some() != request.expected_plan_digest.is_some() {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "remove plan cursor and expected digest must be supplied together",
        ));
    }
    let (items, plan_digest) = {
        let registry = state.registry.lock().await;
        build_remove_plan(&registry, &request.query, request.all_revisions)?
    };
    let predicted = models_removed_result(
        items
            .iter()
            .map(|item| RemovedModel {
                model_id: item.model_id.clone(),
                retained_path: item.retained_path.clone(),
                removed_at: now_timestamp(),
                path_existed: item.path_existed,
                files_deleted: False,
                changed: item.changed,
            })
            .collect(),
    );
    ensure_success_response_fits(request_id, &predicted)?;
    if request
        .expected_plan_digest
        .as_deref()
        .is_some_and(|expected| expected != plan_digest)
    {
        return Err(cli_error(
            ErrorCode::StateConflict,
            "remove plan changed during pagination",
        ));
    }
    let filter = serde_json::to_string(&(request.query.clone(), request.all_revisions)).map_err(
        |error| {
            cli_error(
                ErrorCode::InternalError,
                format!("cannot encode remove plan filter: {error}"),
            )
        },
    )?;
    let start = request.cursor.as_deref().map_or(Ok(0), |cursor| {
        let position = decode_bound_cursor(cursor, "model.remove.plan.v4", &filter)?;
        if position.group != "remove_plan_offset" || position.updated_at != plan_digest {
            return Err(cli_error(
                ErrorCode::StateConflict,
                "remove plan changed during pagination",
            ));
        }
        position
            .identifier
            .parse::<usize>()
            .ok()
            .filter(|offset| *offset <= items.len())
            .ok_or_else(|| cli_error(ErrorCode::InvalidCursor, "invalid remove plan cursor"))
    })?;
    let end = start
        .saturating_add(usize::from(request.limit))
        .min(items.len());
    if start == end && request.cursor.is_some() {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "remove plan cursor did not advance",
        ));
    }
    let next_cursor = if end < items.len() {
        Some(encode_bound_cursor(
            "model.remove.plan.v4",
            &filter,
            &CursorPosition {
                group: "remove_plan_offset".to_owned(),
                updated_at: plan_digest.clone(),
                identifier: end.to_string(),
            },
        )?)
    } else {
        None
    };
    let changed_count = items.iter().filter(|item| item.changed).count();
    let page = RemovePlanPage {
        items: items[start..end].to_vec(),
        total_count: items.len(),
        changed_count,
        plan_digest,
        next_cursor,
    };
    let result = IpcResult::RemovePlan(page);
    ensure_success_response_fits(request_id, &result)?;
    Ok(result)
}

async fn remove_models(
    state: &Arc<State>,
    request_id: &RequestId,
    request: RemoveCommitRequest,
) -> Result<IpcResult, CliError> {
    let mut registry = state.registry.lock().await;
    let candidates = match request {
        RemoveCommitRequest::One {
            model_id,
            expected_state_version,
        } => vec![RemovalCandidate {
            model_id,
            expected_version: expected_state_version,
        }],
        RemoveCommitRequest::All { query, plan_digest } => {
            let (items, current_digest) = build_remove_plan(&registry, &query, true)?;
            if current_digest != plan_digest {
                return Err(cli_error(
                    ErrorCode::StateConflict,
                    "remove plan changed after confirmation; rerun the command",
                ));
            }
            items
                .into_iter()
                .map(|item| RemovalCandidate {
                    model_id: item.model_id,
                    expected_version: item.expected_state_version,
                })
                .collect()
        }
    };
    let models = registry
        .validate_removal_candidates(&candidates)
        .map_err(remove_registry_error)?;
    let removed_at = now_timestamp();
    let preview = models_removed_result(
        models
            .iter()
            .map(|model| RemovedModel {
                model_id: model.model_id.clone(),
                path_existed: fs::symlink_metadata(model.final_path.as_path()).is_ok(),
                retained_path: model.final_path.clone(),
                removed_at: model
                    .removed_at
                    .clone()
                    .unwrap_or_else(|| removed_at.clone()),
                files_deleted: False,
                changed: model.removed_at.is_none(),
            })
            .collect(),
    );
    ensure_success_response_fits(request_id, &preview)?;
    let removed = registry
        .remove_models_atomically(&candidates, &removed_at)
        .map_err(remove_registry_error)?
        .into_iter()
        .map(|result| RemovedModel {
            model_id: result.model.model_id,
            path_existed: fs::symlink_metadata(result.model.final_path.as_path()).is_ok(),
            retained_path: result.model.final_path,
            removed_at: result.removed_at,
            files_deleted: False,
            changed: result.changed,
        })
        .collect();
    drop(registry);
    state.changed.notify_waiters();
    Ok(models_removed_result(removed))
}

async fn list_models(state: &Arc<State>, request: ListRequest) -> Result<IpcResult, CliError> {
    validate_page_limit(request.limit, "models.list")?;
    validate_model_list_query(&request)?;
    let search_key = request.query.as_ref().map(target_query_search_key);
    let remote_display_generation = {
        let registry = state.registry.lock().await;
        remote_display_generation(&registry)?
    };
    let filter = cursor_filter(
        &(request.clone(), search_key, remote_display_generation),
        |value| {
            value.0.cursor = None;
            value.0.limit = None;
        },
    )?;
    let position = decode_position(
        request.cursor.as_deref(),
        "models.list.availability.v2",
        &filter,
    )?;
    let registry_position = position
        .as_ref()
        .map(|position| model_registry_position(position, request.state))
        .transpose()?;
    let limit = usize::from(request.limit.unwrap_or(DEFAULT_MODEL_PAGE_SIZE));
    let registry = state.registry.lock().await;
    let rows = registry
        .model_list_rows(&request, registry_position.as_ref(), limit + 1)
        .map_err(registry_error)?;
    let mut items = rows
        .models
        .into_iter()
        .map(|(model, task, requested_revision)| model_list_item(&model, &task, requested_revision))
        .chain(
            rows.unbound_imports
                .into_iter()
                .filter_map(|(task, input)| unbound_import_list_item(&task, &input)),
        )
        .collect::<Vec<_>>();
    for item in &mut items {
        enrich_model_list_source(&registry, item)?;
    }
    disambiguate_modelship_sources(&registry, &mut items)?;
    items.sort_by(|left, right| {
        model_list_group(left.state)
            .cmp(&model_list_group(right.state))
            .then_with(|| right.updated_at.cmp(&left.updated_at))
            .then_with(|| right.latest_task_id.cmp(&left.latest_task_id))
    });
    if items.is_empty() && position.is_some() {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "cursor does not advance",
        ));
    }
    let has_more = items.len() > limit;
    items.truncate(limit);
    let next_cursor = if has_more {
        let last = items.last().ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                "model pagination produced an empty non-final page",
            )
        })?;
        Some(encode_bound_cursor(
            "models.list.availability.v2",
            &filter,
            &CursorPosition {
                group: model_list_group(last.state).to_string(),
                updated_at: last.updated_at.clone(),
                identifier: last.latest_task_id.to_string(),
            },
        )?)
    } else {
        None
    };
    Ok(IpcResult::Document(Box::new(OutputDocument::ModelList(
        ModelListEnvelope {
            schema_version: ModelListSchemaVersion::V3,
            kind: ModelListKind::Value,
            data: ModelListData {
                scope: OutputScope::Local,
                remote_peer_id: None,
                items,
                next_cursor,
            },
        },
    ))))
}

fn remote_display_generation(registry: &Registry) -> Result<String, CliError> {
    let peers = registry.remote_peers().map_err(registry_error)?;
    let context = peers
        .iter()
        .map(|(peer, endpoints)| {
            (
                peer.node_id.as_str(),
                peer.alias.as_deref(),
                peer.last_observed_ip.as_deref(),
                peer.catalog_generation,
                endpoints
                    .iter()
                    .find(|endpoint| endpoint.preferred)
                    .map(|endpoint| endpoint.normalized_url.as_str()),
            )
        })
        .collect::<Vec<_>>();
    let encoded = serde_json::to_vec(&context).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode remote display generation: {error}"),
        )
    })?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

fn enrich_model_list_source(registry: &Registry, item: &mut ModelListItem) -> Result<(), CliError> {
    let Some(node_id) = item.source_peer_id.as_ref() else {
        return Ok(());
    };
    let Some((peer, endpoints)) = registry
        .remote_peer_by_selector(node_id.as_str())
        .map_err(registry_error)?
    else {
        return Ok(());
    };
    item.source_alias.clone_from(&peer.alias);
    item.source_ip = peer.last_observed_ip.clone().or(item.source_ip.take());
    if item.source_endpoint.is_none() {
        item.source_endpoint = endpoints
            .iter()
            .find(|endpoint| endpoint.preferred)
            .or_else(|| endpoints.first())
            .map(|endpoint| endpoint.normalized_url.clone());
    }
    item.source_display = source_display(
        peer.alias.as_deref(),
        item.source_ip.as_deref(),
        node_id.as_str(),
    );
    Ok(())
}

fn enrich_model_detail_source(
    registry: &Registry,
    model: &mut ModelDetail,
) -> Result<(), CliError> {
    let Some(node_id) = model.source_peer_id.as_ref() else {
        return Ok(());
    };
    let Some((peer, endpoints)) = registry
        .remote_peer_by_selector(node_id.as_str())
        .map_err(registry_error)?
    else {
        return Ok(());
    };
    model.source_alias.clone_from(&peer.alias);
    model.source_ip = peer.last_observed_ip.clone().or(model.source_ip.take());
    if model.source_endpoint.is_none() {
        model.source_endpoint = endpoints
            .iter()
            .find(|endpoint| endpoint.preferred)
            .or_else(|| endpoints.first())
            .map(|endpoint| endpoint.normalized_url.clone());
    }
    model.source_display = source_display(
        peer.alias.as_deref(),
        model.source_ip.as_deref(),
        node_id.as_str(),
    );
    Ok(())
}

fn source_display(alias: Option<&str>, ip: Option<&str>, node_id: &str) -> String {
    alias
        .map(str::to_owned)
        .or_else(|| ip.map(str::to_owned))
        .unwrap_or_else(|| {
            let suffix = node_id.strip_prefix("node_").unwrap_or(node_id);
            format!("unknown({})", &suffix[..suffix.len().min(12)])
        })
}

fn disambiguate_modelship_sources(
    registry: &Registry,
    items: &mut [ModelListItem],
) -> Result<(), CliError> {
    let mut peers_by_ip = BTreeMap::<String, BTreeSet<String>>::new();
    for item in items.iter() {
        if item.source != ModelSource::Modelship || item.source_alias.is_some() {
            continue;
        }
        if let (Some(ip), Some(node_id)) = (item.source_ip.as_ref(), item.source_peer_id.as_ref()) {
            peers_by_ip
                .entry(ip.clone())
                .or_default()
                .insert(node_id.to_string());
        }
    }
    for (ip, peers) in peers_by_ip {
        if peers.len() < 2 {
            continue;
        }
        let mut display_by_peer = BTreeMap::new();
        let mut display_counts = BTreeMap::<String, usize>::new();
        for node_id in &peers {
            let endpoints = registry
                .remote_peer_by_selector(node_id)
                .map_err(registry_error)?
                .map_or_else(Vec::new, |(_, endpoints)| endpoints);
            let port = endpoints
                .iter()
                .find(|endpoint| endpoint.preferred)
                .or_else(|| endpoints.first())
                .and_then(|endpoint| Url::parse(&endpoint.normalized_url).ok())
                .and_then(|url| url.port_or_known_default());
            let display = port.map_or_else(
                || ip.clone(),
                |port| {
                    if ip.contains(':') {
                        format!("[{ip}]:{port}")
                    } else {
                        format!("{ip}:{port}")
                    }
                },
            );
            *display_counts.entry(display.clone()).or_default() += 1;
            display_by_peer.insert(node_id.clone(), display);
        }
        for item in items.iter_mut() {
            if item.source_alias.is_some() || item.source_ip.as_deref() != Some(ip.as_str()) {
                continue;
            }
            let Some(node_id) = item.source_peer_id.as_ref() else {
                continue;
            };
            let Some(display) = display_by_peer.get(node_id.as_str()) else {
                continue;
            };
            item.source_display = if display_counts.get(display).copied().unwrap_or(0) > 1 {
                let suffix = node_id
                    .as_str()
                    .strip_prefix("node_")
                    .unwrap_or(node_id.as_str());
                format!("{display}(node_{})", &suffix[..suffix.len().min(12)])
            } else {
                display.clone()
            };
        }
    }
    Ok(())
}

async fn list_tasks(state: &Arc<State>, request: TaskListRequest) -> Result<IpcResult, CliError> {
    validate_page_limit(request.limit, "tasks.list")?;
    validate_task_list_query(&request)?;
    let search_key = request.query.as_ref().map(target_query_search_key);
    let filter = cursor_filter(&(request.clone(), search_key), |value| {
        value.0.cursor = None;
        value.0.limit = None;
    })?;
    let position = decode_position(request.cursor.as_deref(), "tasks.list", &filter)?;
    let registry_position = position.as_ref().map(task_registry_position).transpose()?;
    let limit = usize::from(request.limit.unwrap_or(20));
    let registry = state.registry.lock().await;
    let rows = registry
        .task_list_rows(&request, registry_position.as_ref(), limit + 1)
        .map_err(registry_error)?;
    let mut active = rows
        .active
        .into_iter()
        .map(|(task, name)| task_summary_named(&task, name))
        .collect::<Vec<_>>();
    let mut terminal = rows
        .terminal
        .into_iter()
        .map(|(task, name)| task_summary_named(&task, name))
        .collect::<Vec<_>>();
    active.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| right.task_id.cmp(&left.task_id))
    });
    terminal.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| right.task_id.cmp(&left.task_id))
    });
    if terminal.is_empty() && position.is_some() {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "cursor does not advance",
        ));
    }
    let has_more = terminal.len() > limit;
    terminal.truncate(limit);
    let next_cursor = if has_more {
        let last = terminal.last().ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                "task pagination produced an empty non-final page",
            )
        })?;
        Some(encode_bound_cursor(
            "tasks.list",
            &filter,
            &CursorPosition {
                group: "terminal".to_owned(),
                updated_at: last.updated_at.clone(),
                identifier: last.task_id.to_string(),
            },
        )?)
    } else {
        None
    };
    let mut items = active;
    items.extend(terminal);
    Ok(IpcResult::Document(Box::new(OutputDocument::TaskList(
        TaskListEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TaskListKind::Value,
            data: TaskListData { items, next_cursor },
        },
    ))))
}

#[allow(clippy::too_many_lines)]
async fn stream_watch<W>(
    state: &Arc<State>,
    request_id: RequestId,
    params: WatchParams,
    reader: &mut (impl AsyncBufRead + Unpin),
    writer: &mut W,
) -> Result<(), String>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let task_id = params.task_id;
    let mut discarded = [0_u8; 1];
    let input = {
        let registry = state.registry.lock().await;
        match registry
            .task(&task_id)
            .and_then(|_| registry.task_input(&task_id))
        {
            Ok(input) => input,
            Err(error) => {
                let error = registry_error(error);
                let response = IpcResponse::error(request_id, error);
                write_json_frame(writer, &response)
                    .await
                    .map_err(|write_error| write_error.to_string())?;
                return Ok(());
            }
        }
    };
    let mut after = params.after_state_version;
    loop {
        let notified = state.changed.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        let (status, persisted_version) = {
            let registry = state.registry.lock().await;
            registry
                .task_watch_head(&task_id)
                .map_err(|error| error.to_string())?
        };
        let version = u64::try_from(persisted_version)
            .map_err(|error| format!("invalid state version: {error}"))?;
        let terminal = status.is_terminal();
        if after.is_none_or(|after_version| version > after_version) || terminal {
            let (
                mut document,
                receipt,
                snapshot_version,
                snapshot_terminal,
                files_page_complete,
                files_next_cursor,
            ) = {
                let registry = state.registry.lock().await;
                let task = registry.task(&task_id).map_err(|error| error.to_string())?;
                let model = task
                    .model_id
                    .as_ref()
                    .map(|model_id| registry.model(model_id))
                    .transpose()
                    .map_err(|error| error.to_string())?;
                let (files, files_page_complete, files_next_cursor) =
                    task_files_for_document(&registry, &task).map_err(|error| error.message)?;
                let snapshot_version = u64::try_from(task.state_version)
                    .map_err(|error| format!("invalid state version: {error}"))?;
                (
                    task_document(&task, &input, model.as_ref(), &files),
                    push_transfer_receipt_document(&registry, &task, &input)
                        .map_err(|error| error.message)?,
                    snapshot_version,
                    task.status.is_terminal(),
                    files_page_complete,
                    files_next_cursor,
                )
            };
            set_task_files_page(&mut document, files_page_complete, files_next_cursor);
            apply_live_file_metrics(state, &task_id, &mut document).await;
            if let Some(receipt) = receipt {
                let response = bounded_success_response(
                    request_id.clone(),
                    IpcResult::Document(Box::new(receipt)),
                );
                write_json_frame(writer, &response)
                    .await
                    .map_err(|error| error.to_string())?;
            }
            let response = bounded_success_response(
                request_id.clone(),
                IpcResult::Document(Box::new(document)),
            );
            write_json_frame(writer, &response)
                .await
                .map_err(|error| error.to_string())?;
            after = Some(snapshot_version);
            if snapshot_terminal {
                return Ok(());
            }
        }
        if terminal {
            return Ok(());
        }
        tokio::select! {
            read = reader.read(&mut discarded) => {
                match read {
                    Ok(0) => return Ok(()),
                    Ok(_) => {}
                    Err(error) => return Err(error.to_string()),
                }
            }
            _ = timeout(Duration::from_secs(1), notified) => {}
        }
    }
}

async fn recover_delete_intents(state: &Arc<State>) -> Result<(), V1DaemonError> {
    let _submission = state.submission.lock().await;
    let intents = state.registry.lock().await.unfinished_delete_intents()?;
    for intent in intents {
        let staging = match intent.staging_path {
            Some(_) => match intent_staging_identity(&intent) {
                Ok(identity) => Some(identity),
                Err(error) => {
                    let message = error.message;
                    let _ = state.registry.lock().await.fail_delete_intent(
                        &intent.intent_id,
                        error.code,
                        &message,
                        &now_timestamp(),
                    );
                    log_delete_event(state, "delete_recovery_failed", &intent, Some(&message));
                    continue;
                }
            },
            None => None,
        };
        let _staging = match staging.as_ref() {
            Some(identity) => Some(lock_staging(state, identity).await),
            None => None,
        };
        let result = match intent.operation {
            DeleteOperation::TaskDelete => {
                let task_id = intent
                    .task_id
                    .as_ref()
                    .expect("validated task deletion intent has a task ID");
                match build_task_deletion_plan(state, task_id, staging.as_ref()).await {
                    Ok(plan)
                        if plan.plan_digest == intent.plan_digest
                            && plan.blocking_reasons.is_empty() =>
                    {
                        execute_task_delete_intent(state, intent.clone(), Some(&plan))
                            .await
                            .map(|_| ())
                    }
                    Ok(_) => Err(task_delete_state_conflict(task_id)),
                    Err(error) => Err(error),
                }
            }
            DeleteOperation::StagingGc => execute_staging_gc_intent(state, intent.clone())
                .await
                .map(|_| ()),
        };
        if let Err(error) = result {
            let message = error.message;
            let _ = state.registry.lock().await.fail_delete_intent(
                &intent.intent_id,
                error.code,
                &message,
                &now_timestamp(),
            );
            log_delete_event(state, "delete_recovery_failed", &intent, Some(&message));
        }
    }
    Ok(())
}

async fn run_staging_maintenance(state: Arc<State>) {
    let mut timer = interval_at(Instant::now() + STAGING_GC_INTERVAL, STAGING_GC_INTERVAL);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        if let Err(error) = recover_delete_intents(&state).await {
            let _ = append_log(
                &state.paths.log,
                &json!({
                    "event": "delete_recovery_failed",
                    "message": error.to_string(),
                })
                .to_string(),
            );
        }
        if let Err(error) = run_staging_gc(&state).await {
            let _ = append_log(
                &state.paths.log,
                &json!({
                    "event": "staging_gc_failed",
                    "message": error.message,
                    "code": error.code,
                })
                .to_string(),
            );
        }
    }
}

async fn run_remote_revocation_maintenance(state: Arc<State>) {
    let mut timer = interval_at(Instant::now(), REMOTE_REVOCATION_INTERVAL);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        if let Err(error) = state
            .remote
            .retry_pending_revocations(&state.registry)
            .await
        {
            let _ = append_log(
                &state.paths.log,
                &json!({
                    "event": "remote_revocation_retry_failed",
                    "message": error.message,
                    "code": error.code,
                })
                .to_string(),
            );
        }
    }
}

#[derive(Debug, Clone)]
struct StagingGcGroup {
    identity: StagingIdentity,
    tasks: Vec<(TaskRecord, TaskInput)>,
}

#[allow(clippy::too_many_lines)]
async fn run_staging_gc(state: &Arc<State>) -> Result<(), CliError> {
    let _submission = state.submission.lock().await;
    if !state.accepting_submissions.load(Ordering::Acquire) {
        return Ok(());
    }
    let scan_started = OffsetDateTime::now_utc();
    let (groups, roots, unfinished, tasks) = staging_gc_snapshot(state).await?;
    for root in roots {
        let staging_root = root.as_path().join(".modelship-staging-v1");
        let entries = match staging_root.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                log_staging_gc_skip(state, &root, None, "unsafe_staging_root");
                continue;
            }
            Ok(_) => match fs::read_dir(&staging_root) {
                Ok(entries) => entries,
                Err(error) => {
                    log_staging_gc_skip(
                        state,
                        &root,
                        None,
                        &format!("cannot_read_staging_root:{error}"),
                    );
                    continue;
                }
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                log_staging_gc_skip(
                    state,
                    &root,
                    None,
                    &format!("cannot_inspect_staging_root:{error}"),
                );
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    log_staging_gc_skip(
                        state,
                        &root,
                        None,
                        &format!("cannot_read_staging_entry:{error}"),
                    );
                    continue;
                }
            };
            let Some(staging_key) = entry.file_name().to_str().map(str::to_owned) else {
                log_staging_gc_skip(state, &root, None, "non_utf8_staging_key");
                continue;
            };
            let group_key = (root.as_str().to_owned(), staging_key.clone());
            let Some(group) = groups.get(&group_key) else {
                log_staging_gc_skip(state, &root, Some(&staging_key), "unknown_staging");
                continue;
            };
            if !staging_gc_group_eligible(group, &tasks, scan_started) {
                log_staging_gc_skip(state, &root, Some(&staging_key), "not_eligible");
                continue;
            }
            if unfinished.iter().any(|intent| {
                intent.storage_root.as_ref() == Some(&root)
                    && intent.staging_key.as_deref() == Some(staging_key.as_str())
            }) {
                log_staging_gc_skip(state, &root, Some(&staging_key), "active_intent");
                continue;
            }
            if staging_gc_journal_pending(group)? {
                log_staging_gc_skip(state, &root, Some(&staging_key), "journal_pending");
                continue;
            }
            if !staging_gc_top_level_is_known(group)? {
                log_staging_gc_skip(state, &root, Some(&staging_key), "unknown_top_level");
                continue;
            }
            if staging_lock_is_held(state, &group.identity).await {
                log_staging_gc_skip(state, &root, Some(&staging_key), "staging_locked");
                continue;
            }
            let _staging = lock_staging(state, &group.identity).await;
            if OffsetDateTime::now_utc() < scan_started {
                log_staging_gc_skip(state, &root, Some(&staging_key), "clock_moved_backwards");
                return Ok(());
            }
            inspect_staging(&group.identity)?;
            let created_at = now_timestamp();
            let intent = state
                .registry
                .lock()
                .await
                .prepare_delete_intent(&NewTaskDeleteIntent {
                    intent_id: DeleteIntentId::new(),
                    operation: DeleteOperation::StagingGc,
                    task_id: None,
                    storage_root: Some(root.clone()),
                    staging_key: Some(staging_key.clone()),
                    staging_path: Some(group.identity.staging_path.clone()),
                    task_state: None,
                    task_state_version: None,
                    staging_existed: true,
                    staging_action: StagingAction::Deleted,
                    model_registration: None,
                    plan_digest: staging_gc_plan_digest(group),
                    created_at,
                })
                .map_err(registry_error)?;
            log_delete_event(state, "staging_gc_prepared", &intent, None);
            match execute_staging_gc_intent(state, intent.clone()).await {
                Ok(committed) => {
                    log_delete_event(state, "staging_gc_completed", &committed, None);
                }
                Err(error) => {
                    log_delete_event(state, "staging_gc_failed", &intent, Some(&error.message));
                }
            }
        }
    }
    Ok(())
}

async fn staging_gc_snapshot(
    state: &Arc<State>,
) -> Result<
    (
        BTreeMap<(String, String), StagingGcGroup>,
        Vec<CanonicalPath>,
        Vec<TaskDeleteIntent>,
        Vec<TaskRecord>,
    ),
    CliError,
> {
    let (task_rows, models, unfinished) = {
        let registry = state.registry.lock().await;
        (
            registry.tasks_with_inputs().map_err(registry_error)?,
            registry.models().map_err(registry_error)?,
            registry
                .unfinished_delete_intents()
                .map_err(registry_error)?,
        )
    };
    let tasks = task_rows
        .iter()
        .map(|(task, _)| task.clone())
        .collect::<Vec<_>>();
    let mut roots = models
        .into_iter()
        .filter_map(|model| model.canonical_storage_root)
        .collect::<Vec<_>>();
    let mut groups = BTreeMap::new();
    for (task, input) in task_rows {
        match &input {
            TaskInput::Pull { storage_root, .. } | TaskInput::Import { storage_root, .. } => {
                roots.push(storage_root.clone());
            }
            TaskInput::ModelshipPull(details) => roots.push(details.storage_root.clone()),
            TaskInput::ModelshipPush(details) => roots.push(details.storage_root.clone()),
            TaskInput::ModelshipReceive(details) => roots.push(details.storage_root.clone()),
        }
        let Some(identity) = task_staging_identity(&task, &input)? else {
            continue;
        };
        let key = (
            identity.storage_root.as_str().to_owned(),
            identity.staging_key.clone(),
        );
        groups
            .entry(key)
            .or_insert_with(|| StagingGcGroup {
                identity,
                tasks: Vec::new(),
            })
            .tasks
            .push((task, input));
    }
    roots.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    roots.dedup_by(|left, right| left == right);
    Ok((groups, roots, unfinished, tasks))
}

fn staging_gc_group_eligible(
    group: &StagingGcGroup,
    all_tasks: &[TaskRecord],
    now: OffsetDateTime,
) -> bool {
    if group.tasks.iter().any(|(task, _)| {
        !matches!(task.status, TaskStatus::Failed | TaskStatus::Canceled)
            || task.error_retryable == Some(true)
            || task_descendants(&task.task_id, all_tasks)
                .iter()
                .any(|child| child.status.is_active() || child.error_retryable == Some(true))
    }) {
        return false;
    }
    let latest_finished = group
        .tasks
        .iter()
        .filter_map(|(task, _)| task.finished_at.as_deref())
        .filter_map(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
        .max();
    let Some(latest_finished) = latest_finished else {
        return false;
    };
    if now < latest_finished || now - latest_finished < STAGING_GC_TTL {
        return false;
    }
    group.tasks.iter().all(|(task, _)| {
        task.heartbeat_at
            .as_deref()
            .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
            .is_none_or(|heartbeat| now >= heartbeat && now - heartbeat >= STAGING_GC_TTL)
    })
}

fn staging_gc_journal_pending(group: &StagingGcGroup) -> Result<bool, CliError> {
    let task_ids = group
        .tasks
        .iter()
        .map(|(task, _)| &task.task_id)
        .collect::<BTreeSet<_>>();
    v1_commit::load_journals(group.identity.storage_root.as_path())
        .map(|journals| {
            journals
                .iter()
                .any(|(_, journal)| task_ids.contains(&journal.task_id))
        })
        .map_err(|error| {
            cli_error(
                ErrorCode::CommitRecoveryRequired,
                format!("cannot inspect staging GC journals: {error}"),
            )
        })
}

fn staging_gc_top_level_is_known(group: &StagingGcGroup) -> Result<bool, CliError> {
    let mut expected = BTreeSet::new();
    for (_, input) in &group.tasks {
        match input {
            TaskInput::Pull { source, .. } => {
                expected.insert(source.as_str());
            }
            TaskInput::Import {
                ownership: Ownership::Managed,
                ..
            } => {
                expected.insert("import");
            }
            TaskInput::Import {
                ownership: Ownership::External,
                ..
            } => return Ok(false),
            TaskInput::ModelshipPull(..)
            | TaskInput::ModelshipPush(..)
            | TaskInput::ModelshipReceive(..) => {
                expected.insert("modelship");
            }
        }
    }
    let entries = fs::read_dir(group.identity.staging_path.as_path()).map_err(|error| {
        cli_error(
            ErrorCode::TaskDeleteFailed,
            format!(
                "cannot inspect staging GC candidate {}: {error}",
                group.identity.staging_path
            ),
        )
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            cli_error(
                ErrorCode::TaskDeleteFailed,
                format!("cannot inspect staging GC entry: {error}"),
            )
        })?;
        let metadata = entry.path().symlink_metadata().map_err(|error| {
            cli_error(
                ErrorCode::TaskDeleteFailed,
                format!("cannot inspect staging GC entry: {error}"),
            )
        })?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            return Ok(false);
        };
        if metadata.file_type().is_symlink()
            || !metadata.is_dir()
            || !expected.contains(name.as_str())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn staging_gc_plan_digest(group: &StagingGcGroup) -> String {
    let mut digest = Sha256::new();
    digest_frame(&mut digest, "operation", "staging_gc");
    digest_frame(
        &mut digest,
        "storage_root",
        group.identity.storage_root.as_str(),
    );
    digest_frame(&mut digest, "staging_key", &group.identity.staging_key);
    let mut tasks = group.tasks.iter().map(|(task, _)| task).collect::<Vec<_>>();
    tasks.sort_by(|left, right| left.task_id.cmp(&right.task_id));
    for task in tasks {
        digest_frame(&mut digest, "task", task.task_id.as_str());
        digest_frame(&mut digest, "state", task.status.as_str());
        digest_frame(&mut digest, "version", &task.state_version.to_string());
        digest_frame(
            &mut digest,
            "finished_at",
            task.finished_at.as_deref().unwrap_or(""),
        );
    }
    format!("{:x}", digest.finalize())
}

async fn execute_staging_gc_intent(
    state: &Arc<State>,
    mut intent: TaskDeleteIntent,
) -> Result<TaskDeleteIntent, CliError> {
    validate_staging_gc_intent(state, &intent).await?;
    if intent.status != DeleteIntentStatus::FilesDeleted {
        intent = state
            .registry
            .lock()
            .await
            .mark_delete_intent_deleting(&intent.intent_id, &now_timestamp())
            .map_err(registry_error)?;
        let (action, existed, bytes) = match execute_intent_physical_phase(&intent) {
            Ok(result) => result,
            Err(error) => {
                let message = error.message.clone();
                let _ = state.registry.lock().await.fail_delete_intent(
                    &intent.intent_id,
                    ErrorCode::TaskDeleteFailed,
                    &message,
                    &now_timestamp(),
                );
                return Err(error);
            }
        };
        intent = state
            .registry
            .lock()
            .await
            .mark_delete_intent_files_deleted(
                &intent.intent_id,
                action,
                existed,
                bytes,
                &now_timestamp(),
            )
            .map_err(registry_error)?;
    }
    state
        .registry
        .lock()
        .await
        .commit_staging_gc_intent(&intent.intent_id, &now_timestamp())
        .map_err(registry_error)
}

async fn validate_staging_gc_intent(
    state: &Arc<State>,
    intent: &TaskDeleteIntent,
) -> Result<(), CliError> {
    let identity = intent_staging_identity(intent)?;
    let task_rows = {
        let registry = state.registry.lock().await;
        registry.tasks_with_inputs().map_err(registry_error)?
    };
    let all_tasks = task_rows
        .iter()
        .map(|(task, _)| task.clone())
        .collect::<Vec<_>>();
    let mut tasks = Vec::new();
    for (task, input) in task_rows {
        if task_staging_identity(&task, &input)?.as_ref() == Some(&identity) {
            tasks.push((task, input));
        }
    }
    let group = StagingGcGroup { identity, tasks };
    if group.tasks.is_empty()
        || staging_gc_plan_digest(&group) != intent.plan_digest
        || !staging_gc_group_eligible(&group, &all_tasks, OffsetDateTime::now_utc())
    {
        return Err(cli_error(
            ErrorCode::StateConflict,
            format!(
                "staging GC candidate changed after intent {} was prepared",
                intent.intent_id
            ),
        ));
    }
    if intent.status == DeleteIntentStatus::FilesDeleted {
        return Ok(());
    }
    if staging_gc_journal_pending(&group)? {
        return Err(cli_error(
            ErrorCode::CommitRecoveryRequired,
            format!(
                "staging GC candidate has a pending journal: {}",
                group.identity.staging_path
            ),
        ));
    }
    let (exists, _) = inspect_staging(&group.identity)?;
    if exists && !staging_gc_top_level_is_known(&group)? {
        return Err(cli_error(
            ErrorCode::TaskDeleteFailed,
            format!(
                "staging GC candidate contains an unknown top-level entry: {}",
                group.identity.staging_path
            ),
        ));
    }
    Ok(())
}

fn log_staging_gc_skip(
    state: &State,
    storage_root: &CanonicalPath,
    staging_key: Option<&str>,
    reason: &str,
) {
    let _ = append_log(
        &state.paths.log,
        &json!({
            "event": "staging_gc_skipped",
            "storage_root": storage_root,
            "staging_key": staging_key,
            "reason": reason,
        })
        .to_string(),
    );
}

async fn run_scheduler(state: Arc<State>) {
    let mut executions = JoinSet::new();
    let mut execution_tasks = BTreeMap::new();
    let mut active_pulls = 0_usize;
    let mut pull_concurrency = usize::from(DEFAULT_PULL_CONCURRENCY);
    let mut last_config_error = None;

    loop {
        while let Some(result) = executions.try_join_next_with_id() {
            record_scheduler_completion(&state, result, &mut execution_tasks, &mut active_pulls)
                .await;
        }

        let notified = state.changed.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();

        match load_effective_config(&state) {
            Ok(config) => {
                pull_concurrency = usize::from(config.pull_concurrency);
                last_config_error = None;
            }
            Err(error) => {
                let message = error.message;
                if last_config_error.as_deref() != Some(message.as_str()) {
                    let _ = append_log(
                        &state.paths.log,
                        &format!(
                            "scheduler retained pull concurrency {pull_concurrency}: {message}"
                        ),
                    );
                    last_config_error = Some(message);
                }
            }
        }

        let next = claim_next_schedulable_task(&state, active_pulls < pull_concurrency).await;
        match next {
            Ok(Some(task)) => {
                if task.kind == TaskKind::Pull {
                    active_pulls = active_pulls.saturating_add(1);
                }
                let execution_state = Arc::clone(&state);
                let execution_task = (task.task_id.clone(), task.kind);
                let execution = executions.spawn(async move {
                    Box::pin(execute_scheduled_task(&execution_state, task)).await;
                });
                execution_tasks.insert(execution.id(), execution_task);
            }
            Ok(None) => {
                if executions.is_empty() {
                    notified.await;
                } else {
                    tokio::select! {
                        () = notified => {}
                        result = executions.join_next_with_id() => {
                            if let Some(result) = result {
                                record_scheduler_completion(
                                    &state,
                                    result,
                                    &mut execution_tasks,
                                    &mut active_pulls,
                                )
                                .await;
                            }
                        }
                    }
                }
            }
            Err(error) => {
                let _ = append_log(&state.paths.log, &format!("scheduler error: {error}"));
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn claim_next_schedulable_task(
    state: &Arc<State>,
    allow_pull: bool,
) -> Result<Option<TaskRecord>, RegistryError> {
    let claimed = {
        let mut registry = state.registry.lock().await;
        let Some(task) = registry.next_schedulable_queued_task(allow_pull)? else {
            return Ok(None);
        };
        let next_status = match task.kind {
            TaskKind::Pull if task.remote_peer_id.is_some() => TaskStatus::Resolving,
            TaskKind::Pull => TaskStatus::Downloading,
            TaskKind::Import | TaskKind::Push => TaskStatus::Resolving,
            TaskKind::Receive => {
                return Err(RegistryError::InvalidData(format!(
                    "{} task is owned by the inbound transfer executor",
                    task.kind
                )));
            }
        };
        registry.transition_task(
            &task.task_id,
            &TaskTransition {
                expected_status: TaskStatus::Queued,
                expected_version: task.state_version,
                next_status,
                changed_at: now_timestamp(),
                error_code: None,
                error_message: None,
                error_retryable: None,
                error_action: None,
            },
        )?
    };
    state.changed.notify_waiters();
    Ok(Some(claimed))
}

async fn execute_scheduled_task(state: &Arc<State>, task: TaskRecord) {
    match task.kind {
        TaskKind::Pull if state.fake_pull => execute_fake_task(state, task).await,
        TaskKind::Pull => execute_pull(state, task).await,
        TaskKind::Import => execute_import(state, task).await,
        TaskKind::Push => Box::pin(execute_push(state, task)).await,
        TaskKind::Receive => {
            let _ = append_log(
                &state.paths.log,
                &format!("ignored inbound-owned {} task {}", task.kind, task.task_id),
            );
        }
    }
}

async fn record_scheduler_completion(
    state: &Arc<State>,
    result: Result<(RuntimeTaskId, ()), JoinError>,
    execution_tasks: &mut BTreeMap<RuntimeTaskId, (TaskId, TaskKind)>,
    active_pulls: &mut usize,
) {
    let (runtime_task_id, error) = match result {
        Ok((runtime_task_id, ())) => (runtime_task_id, None),
        Err(error) => (error.id(), Some(error)),
    };
    let Some((task_id, kind)) = execution_tasks.remove(&runtime_task_id) else {
        let _ = append_log(
            &state.paths.log,
            &format!("scheduler lost metadata for runtime task {runtime_task_id}"),
        );
        return;
    };
    if kind == TaskKind::Pull {
        *active_pulls = active_pulls.saturating_sub(1);
    }
    if let Some(error) = error {
        let message = format!("scheduled task {task_id} stopped unexpectedly: {error}");
        let _ = append_log(&state.paths.log, &message);
        unregister_task_stop(state, &task_id).await;
        if matches!(kind, TaskKind::Pull | TaskKind::Push) {
            clear_live_file_metrics(state, &task_id).await;
        }
        fail_task(state, &task_id, &crashed_failure(message)).await;
    }
}

#[derive(Debug, Clone)]
struct ResolvedPull {
    source: RemoteSource,
    revision: String,
    files: Vec<ManifestFile>,
    source_attempts: Vec<SourceAttempt>,
}

struct ResolutionFlight {
    result: Mutex<Option<Result<ResolvedPull, CliError>>>,
    ready: Notify,
}

impl ResolutionFlight {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            ready: Notify::new(),
        }
    }

    async fn wait(&self) -> Result<ResolvedPull, CliError> {
        loop {
            let notified = self.ready.notified();
            if let Some(result) = self.result.lock().await.clone() {
                return result;
            }
            notified.await;
        }
    }
}

#[derive(Debug)]
struct WorkerFailure {
    code: ErrorCode,
    message: String,
    retryable: bool,
    action: Option<String>,
}

#[derive(Debug, Default, Serialize)]
struct ImportIoMetrics {
    source_bytes_read: u64,
    staging_bytes_read: u64,
    target_bytes_read: u64,
    staging_bytes_written: u64,
}

async fn resolve_pull(
    state: &Arc<State>,
    model: &modelship_core::v1::domain::RemoteModelRef,
    sources: &[RemoteSource],
) -> Result<(ResolvedPull, Option<(String, Arc<ResolutionFlight>)>), CliError> {
    let flight_key = serde_json::to_string(&(model, sources)).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode pull resolution key: {error}"),
        )
    })?;
    let (flight, leader) = {
        let mut flights = state.resolution_flights.lock().await;
        if let Some(flight) = flights.get(&flight_key) {
            (Arc::clone(flight), false)
        } else {
            let flight = Arc::new(ResolutionFlight::new());
            flights.insert(flight_key.clone(), Arc::clone(&flight));
            (flight, true)
        }
    };
    if !leader {
        return flight
            .wait()
            .await
            .map(|resolved| (resolved, Some((flight_key, flight))));
    }
    let result = resolve_pull_uncached(state, model, sources).await;
    *flight.result.lock().await = Some(result.clone());
    flight.ready.notify_waiters();
    if result.is_err() {
        release_resolution_flight(state, Some((flight_key.clone(), Arc::clone(&flight)))).await;
    }
    result.map(|resolved| (resolved, Some((flight_key, flight))))
}

async fn release_resolution_flight(
    state: &Arc<State>,
    lease: Option<(String, Arc<ResolutionFlight>)>,
) {
    let Some((flight_key, flight)) = lease else {
        return;
    };
    let mut flights = state.resolution_flights.lock().await;
    if flights
        .get(&flight_key)
        .is_some_and(|current| Arc::ptr_eq(current, &flight))
    {
        flights.remove(&flight_key);
    }
}

async fn resolve_pull_uncached(
    state: &Arc<State>,
    model: &modelship_core::v1::domain::RemoteModelRef,
    sources: &[RemoteSource],
) -> Result<ResolvedPull, CliError> {
    let explicit = model.source.is_some();
    let mut last = None;
    let mut source_attempts = Vec::new();
    for &source in sources {
        let started_at = now_timestamp();
        match resolve_source(state, source, model).await {
            Ok(mut resolved) => {
                let attempt_number = u64::try_from(source_attempts.len() + 1)
                    .map_err(|error| cli_error(ErrorCode::InternalError, error.to_string()))?;
                source_attempts.push(SourceAttempt::pending(
                    attempt_number,
                    source,
                    !source_attempts.is_empty(),
                ));
                resolved.source_attempts = source_attempts;
                return Ok(resolved);
            }
            Err(error)
                if !explicit
                    && matches!(
                        error.code,
                        ErrorCode::RemoteRepositoryNotFound | ErrorCode::RevisionNotFound
                    ) =>
            {
                let attempt_number =
                    u64::try_from(source_attempts.len() + 1).map_err(|conversion| {
                        cli_error(ErrorCode::InternalError, conversion.to_string())
                    })?;
                source_attempts.push(SourceAttempt {
                    attempt_number,
                    source,
                    status: SourceAttemptStatus::Failed,
                    started_at: Some(started_at),
                    finished_at: Some(now_timestamp()),
                    error_code: Some(error.code),
                    error_message: Some(error.message.clone()),
                    fallback: true,
                });
                last = Some(error);
            }
            Err(error) => return Err(worker_failure(error)),
        }
    }
    Err(worker_failure(last.unwrap_or(WorkerFailure {
        code: ErrorCode::RemoteRepositoryNotFound,
        message: "model was not found in configured sources".to_owned(),
        retryable: false,
        action: None,
    })))
}

async fn resolve_source(
    state: &Arc<State>,
    source: RemoteSource,
    model: &modelship_core::v1::domain::RemoteModelRef,
) -> Result<ResolvedPull, WorkerFailure> {
    let request_id = format!("worker_{}", ulid::Ulid::new());
    let request = WorkerRequest {
        protocol_version: WORKER_PROTOCOL_VERSION,
        request_id: request_id.clone(),
        operation: WorkerOperation::Resolve {
            source: legacy_source(source),
            namespace: model.namespace.clone(),
            repository: model.repository.clone(),
            revision: model.revision.clone(),
        },
    };
    let mut child = spawn_worker(state, &request).await?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| protocol_failure("worker stdout missing"))?;
    let mut reader = BufReader::new(stdout);
    let mut sequence = 0_u64;
    let mut ready = false;
    let result = loop {
        match modelship_core::ipc::read_json_frame::<_, WorkerEvent>(&mut reader).await {
            Ok(Some(event)) => {
                validate_worker_event(&event, &request_id, sequence)?;
                sequence += 1;
                match event.event {
                    WorkerEventKind::Ready { .. } => {
                        if ready {
                            break Err(protocol_failure("worker sent duplicate ready event"));
                        }
                        ready = true;
                    }
                    WorkerEventKind::Resolved {
                        revision,
                        files,
                        total_bytes,
                    } => {
                        if !ready {
                            break Err(protocol_failure("worker sent resolved event before ready"));
                        }
                        let mut manifest = files
                            .into_iter()
                            .map(manifest_from_worker)
                            .collect::<Result<Vec<_>, _>>()?;
                        manifest
                            .sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
                        let total = validate_manifest(&manifest)
                            .map_err(|error| protocol_failure(error.to_string()))?;
                        if total_bytes != Some(total) {
                            break Err(protocol_failure("worker manifest total mismatch"));
                        }
                        if ModelIdentity::remote(
                            source,
                            model.namespace.clone(),
                            model.repository.clone(),
                            revision.clone(),
                            canonical_or_internal("/worker-validation")
                                .map_err(|error| protocol_failure(error.message))?,
                        )
                        .is_err()
                        {
                            break Err(protocol_failure("worker returned unsafe revision"));
                        }
                        break Ok(ResolvedPull {
                            source,
                            revision,
                            files: manifest,
                            source_attempts: Vec::new(),
                        });
                    }
                    WorkerEventKind::Error {
                        code,
                        message,
                        retryable,
                        action,
                        ..
                    } => {
                        break Err(WorkerFailure {
                            code: v1_error(code.as_str()),
                            message,
                            retryable,
                            action,
                        });
                    }
                    _ => break Err(protocol_failure("invalid resolve worker event order")),
                }
            }
            Ok(None) => break Err(crashed_failure("resolve worker closed without result")),
            Err(error) => break Err(protocol_failure(error.to_string())),
        }
    };
    terminate_worker(&mut child).await;
    result
}

async fn execute_pull(state: &Arc<State>, task: TaskRecord) {
    if let Err(error) = register_task_stop(state, &task.task_id).await {
        fail_task(state, &task.task_id, &error).await;
        return;
    }
    if !claimed_task_is_current(state, &task).await {
        unregister_task_stop(state, &task.task_id).await;
        return;
    }
    let result = if task.remote_peer_id.is_some() {
        remote_pull::execute_modelship_pull_inner(state, &task).await
    } else {
        execute_pull_inner(state, &task).await
    };
    unregister_task_stop(state, &task.task_id).await;
    clear_live_file_metrics(state, &task.task_id).await;
    if let Err(error) = result {
        let cancel_owns_terminal_state = state
            .registry
            .lock()
            .await
            .task(&task.task_id)
            .is_ok_and(|current| current.remote_cancel_pending);
        if !cancel_owns_terminal_state {
            fail_task(state, &task.task_id, &error).await;
        }
    }
}

mod remote_pull {
    use super::*;

    #[allow(clippy::too_many_lines)]
    pub(super) async fn execute_modelship_pull_inner(
        state: &Arc<State>,
        queued: &TaskRecord,
    ) -> Result<(), WorkerFailure> {
        if queued.status != TaskStatus::Resolving {
            return Err(protocol_failure(
                "ModelShip pull task was not claimed for resolving",
            ));
        }
        let input = state
            .registry
            .lock()
            .await
            .task_input(&queued.task_id)
            .map_err(|error| registry_worker_failure(&error))?;
        let TaskInput::ModelshipPull(details) = input else {
            return Err(protocol_failure("remote pull task has non-ModelShip input"));
        };
        let remote = details.remote_peer_id.to_string();
        let mut export_id = None;
        let mut stop = subscribe_task_stop(state, &queued.task_id).await?;
        let result = execute_modelship_pull_attempt(
            state,
            queued,
            &remote,
            &details.remote_model_id,
            details.expected_content_digest.as_ref(),
            &details.storage_root,
            &details.staging_key,
            details.replace,
            details.preparation_generation,
            &mut export_id,
            &mut stop,
        )
        .await;
        let canceled = state
            .registry
            .lock()
            .await
            .task(&queued.task_id)
            .is_ok_and(|task| task.status == TaskStatus::Canceled);
        if let Some(export_id) = export_id {
            let _ = state
                .remote
                .release_modelship_export(&state.registry, &remote, &export_id)
                .await;
        }
        if canceled { Ok(()) } else { result }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_modelship_pull_attempt(
        state: &Arc<State>,
        queued: &TaskRecord,
        remote: &str,
        remote_model_id: &ModelId,
        expected_content_digest: Option<&ContentDigest>,
        storage_root: &CanonicalPath,
        staging_key: &str,
        replace: bool,
        preparation_generation: u64,
        known_export_id: &mut Option<ExportId>,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<(), WorkerFailure> {
        let mut resolving = queued.clone();
        let Some(mut export) = modelship_call_or_stop(
            stop,
            state.remote.create_modelship_export(
                &state.registry,
                remote,
                &queued.task_id,
                preparation_generation,
                remote_model_id,
                expected_content_digest,
            ),
        )
        .await?
        else {
            return Ok(());
        };
        known_export_id.clone_from(&Some(export.export_id.clone()));
        loop {
            if export.state == ExportState::Preparing
                && resolving.model_id.is_none()
                && (resolving.bytes_total != export.progress.bytes_total
                    || resolving.bytes_completed != export.progress.bytes_completed
                    || resolving.files_total != export.progress.files_total
                    || resolving.files_completed != export.progress.files_completed)
            {
                resolving = state
                    .registry
                    .lock()
                    .await
                    .record_modelship_export_progress(
                        &queued.task_id,
                        resolving.state_version,
                        export.progress.bytes_total,
                        export.progress.bytes_completed,
                        export.progress.files_total,
                        export.progress.files_completed,
                        &now_timestamp(),
                    )
                    .map_err(|error| registry_worker_failure(&error))?;
                state.changed.notify_waiters();
            }
            if let Some(error) = export_status_failure(&export).map_err(cli_worker_failure)? {
                return Err(cli_worker_failure(error));
            }
            if export.state == ExportState::Ready {
                break;
            }
            if !modelship_sleep_or_stop(stop, REMOTE_EXPORT_POLL_INTERVAL).await {
                return Ok(());
            }
            let Some(status) = modelship_call_or_stop(
                stop,
                state.remote.modelship_export_status(
                    &state.registry,
                    remote,
                    &export.export_id,
                    remote_model_id,
                    expected_content_digest,
                ),
            )
            .await?
            else {
                return Ok(());
            };
            export = status;
        }
        let content_digest = export
            .content_digest
            .clone()
            .ok_or_else(|| protocol_failure("ready export lost its content digest"))?;
        let total_files = export
            .file_count
            .ok_or_else(|| protocol_failure("ready export lost its file count"))?;
        let total_size_bytes = export
            .size_bytes
            .ok_or_else(|| protocol_failure("ready export lost its byte size"))?;

        let current = state
            .registry
            .lock()
            .await
            .task(&queued.task_id)
            .map_err(|error| registry_worker_failure(&error))?;
        let resume = state
            .registry
            .lock()
            .await
            .modelship_manifest_resume(&queued.task_id)
            .map_err(|error| registry_worker_failure(&error))?;
        if current.model_id.is_some() && !resume.final_page_persisted {
            return Err(protocol_failure(
                "bound ModelShip task has an incomplete persisted manifest",
            ));
        }
        if current.model_id.is_none() {
            let mut page_index = resume.next_page_index;
            let mut final_page = resume.final_page_persisted;
            while !final_page {
                let Some(page) = modelship_call_or_stop(
                    stop,
                    state.remote.modelship_export_manifest_page(
                        &state.registry,
                        remote,
                        &export.export_id,
                        page_index,
                    ),
                )
                .await?
                else {
                    return Ok(());
                };
                if page.total_files != total_files
                    || page.total_size_bytes != total_size_bytes
                    || page.content_digest != content_digest
                {
                    return Err(WorkerFailure {
                        code: ErrorCode::RemoteManifestInvalid,
                        message: "remote manifest aggregates differ from the ready export"
                            .to_owned(),
                        retryable: ErrorCode::RemoteManifestInvalid.default_retryable(),
                        action: None,
                    });
                }
                final_page = page.final_page;
                state
                    .registry
                    .lock()
                    .await
                    .append_modelship_manifest_page(
                        &queued.task_id,
                        current.state_version,
                        &page,
                        &now_timestamp(),
                    )
                    .map_err(|error| registry_worker_failure(&error))?;
                page_index = page_index
                    .checked_add(1)
                    .ok_or_else(|| protocol_failure("remote manifest page index overflow"))?;
                state.changed.notify_waiters();
            }
            state
                .registry
                .lock()
                .await
                .bind_modelship_pull_manifest(
                    &queued.task_id,
                    current.state_version,
                    &content_digest,
                    total_files,
                    total_size_bytes,
                    &now_timestamp(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            state.changed.notify_waiters();
        }

        let mut downloading =
            transition_required_with_reset(state, &queued.task_id, TaskStatus::Downloading, false)
                .await?;
        if downloading.parent_task_id.is_some() && downloading.bytes_completed == 0 {
            downloading = state
                .registry
                .lock()
                .await
                .restore_modelship_retry_progress(
                    &queued.task_id,
                    downloading.state_version,
                    &now_timestamp(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            state.changed.notify_waiters();
        }
        let model_id = downloading
            .model_id
            .clone()
            .ok_or_else(|| protocol_failure("ModelShip download lost its model binding"))?;
        let final_path = state
            .registry
            .lock()
            .await
            .model(&model_id)
            .map_err(|error| registry_worker_failure(&error))?
            .final_path;
        let _object_guard = lock_managed_object(state, storage_root, &content_digest).await;
        let object = state
            .registry
            .lock()
            .await
            .local_managed_object(storage_root, &content_digest)
            .map_err(|error| registry_worker_failure(&error))?;
        let mut publish_staging = true;
        let snapshot = if let Some(object) = object.filter(|_| !replace) {
            if object.final_path != final_path
                || !modelship_manifests_match(state, &queued.task_id, &object.manifest_model_id)
                    .await?
            {
                return Err(WorkerFailure {
                    code: ErrorCode::IntegrityError,
                    message: "registered managed object conflicts with the remote manifest"
                        .to_owned(),
                    retryable: ErrorCode::IntegrityError.default_retryable(),
                    action: Some("Retry with --fresh --replace to rebuild the object.".to_owned()),
                });
            }
            downloading = state
                .registry
                .lock()
                .await
                .reuse_modelship_download(
                    &queued.task_id,
                    downloading.state_version,
                    &now_timestamp(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            state.changed.notify_waiters();
            publish_staging = false;
            object.final_path.as_path().to_path_buf()
        } else {
            let snapshot = modelship_staging_path(storage_root, staging_key);
            create_modelship_directory_tree(storage_root.as_path(), &snapshot)?;
            downloading = download_modelship_snapshot(
                state,
                downloading,
                remote,
                &export.export_id,
                storage_root,
                &snapshot,
                stop,
            )
            .await?;
            snapshot
        };
        let verifying =
            transition_required_with_reset(state, &queued.task_id, TaskStatus::Verifying, false)
                .await?;
        verify_modelship_snapshot(state, &queued.task_id, &snapshot, total_files, stop).await?;
        let verified = state
            .registry
            .lock()
            .await
            .seal_modelship_verification(&queued.task_id, verifying.state_version, &now_timestamp())
            .map_err(|error| registry_worker_failure(&error))?;
        state.changed.notify_waiters();
        let commit = if publish_staging {
            Some(
                v1_commit::prepare_and_swap(
                    storage_root.as_path(),
                    &queued.task_id,
                    &model_id,
                    &snapshot,
                    final_path.as_path(),
                )
                .map_err(|error| commit_failure(&error))?,
            )
        } else {
            None
        };
        let completion = state.registry.lock().await.complete_modelship_pull(
            &queued.task_id,
            verified.state_version,
            &now_timestamp(),
        );
        if let Err(error) = completion {
            if let Some(commit) = commit {
                commit
                    .rollback()
                    .map_err(|rollback| commit_failure(&rollback))?;
            }
            return Err(registry_worker_failure(&error));
        }
        if let Some(commit) = commit {
            commit.finish().map_err(|error| commit_failure(&error))?;
        }
        state.changed.notify_waiters();
        let _ = downloading;
        Ok(())
    }

    async fn modelship_call_or_stop<T>(
        stop: &mut watch::Receiver<Option<TaskStatus>>,
        call: impl std::future::Future<Output = Result<T, CliError>>,
    ) -> Result<Option<T>, WorkerFailure> {
        if stop.borrow().is_some() {
            return Ok(None);
        }
        tokio::select! {
            result = call => result.map(Some).map_err(cli_worker_failure),
            changed = stop.changed() => {
                let _ = changed;
                Ok(None)
            }
        }
    }

    async fn modelship_sleep_or_stop(
        stop: &mut watch::Receiver<Option<TaskStatus>>,
        duration: Duration,
    ) -> bool {
        if stop.borrow().is_some() {
            return false;
        }
        tokio::select! {
            () = sleep(duration) => true,
            changed = stop.changed() => {
                let _ = changed;
                false
            }
        }
    }

    async fn modelship_manifests_match(
        state: &State,
        task_id: &TaskId,
        model_id: &ModelId,
    ) -> Result<bool, WorkerFailure> {
        let mut after_path = None;
        loop {
            let (task_page, model_page) = {
                let registry = state.registry.lock().await;
                (
                    registry
                        .task_file_page(task_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)
                        .map_err(|error| registry_worker_failure(&error))?,
                    registry
                        .model_file_page(model_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)
                        .map_err(|error| registry_worker_failure(&error))?,
                )
            };
            if task_page.has_more != model_page.has_more
                || task_page
                    .items
                    .iter()
                    .map(|item| &item.manifest)
                    .ne(model_page.items.iter())
            {
                return Ok(false);
            }
            let Some(last) = task_page.items.last() else {
                return Ok(after_path.is_some());
            };
            after_path = Some(last.manifest.relative_path.clone());
            if !task_page.has_more {
                return Ok(true);
            }
        }
    }

    pub(super) fn modelship_staging_path(root: &CanonicalPath, staging_key: &str) -> PathBuf {
        root.as_path()
            .join(".modelship-staging-v1")
            .join(staging_key)
            .join("modelship")
            .join("snapshot")
    }

    fn create_modelship_directory_tree(root: &Path, directory: &Path) -> Result<(), WorkerFailure> {
        let relative = directory
            .strip_prefix(root)
            .map_err(|_| protocol_failure("ModelShip staging escaped its storage root"))?;
        open_modelship_directory_chain(root, relative, true).map(|_| ())
    }

    fn open_modelship_directory_chain(
        root: &Path,
        relative: &Path,
        create: bool,
    ) -> Result<std::os::fd::OwnedFd, WorkerFailure> {
        let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        let mut directory = open(root, flags, Mode::empty()).map_err(|error| {
            io_worker_failure(root, &io::Error::from_raw_os_error(error as i32))
        })?;
        let mut current = root.to_path_buf();
        for component in relative.components() {
            let Component::Normal(component) = component else {
                return Err(protocol_failure(
                    "ModelShip staging has an unsafe component",
                ));
            };
            current.push(component);
            if create {
                match mkdirat(&directory, component, Mode::S_IRWXU) {
                    Ok(()) | Err(Errno::EEXIST) => {}
                    Err(error) => {
                        return Err(io_worker_failure(
                            &current,
                            &io::Error::from_raw_os_error(error as i32),
                        ));
                    }
                }
            }
            directory = openat(&directory, component, flags, Mode::empty()).map_err(|error| {
                let code = if matches!(error, Errno::ELOOP | Errno::ENOTDIR) {
                    ErrorCode::SymlinkNotAllowed
                } else {
                    ErrorCode::PathNotWritable
                };
                WorkerFailure {
                    code,
                    message: format!(
                        "cannot open ModelShip staging directory {}: {error}",
                        current.display()
                    ),
                    retryable: false,
                    action: None,
                }
            })?;
        }
        Ok(directory)
    }

    fn open_modelship_download_file(
        storage_root: &Path,
        snapshot: &Path,
        relative_path: &str,
        durable_offset: u64,
    ) -> Result<(File, u64), WorkerFailure> {
        let relative = Path::new(relative_path);
        let parent = relative.parent().unwrap_or_else(|| Path::new(""));
        let snapshot_relative = snapshot
            .strip_prefix(storage_root)
            .map_err(|_| protocol_failure("ModelShip staging escaped its storage root"))?;
        let directory =
            open_modelship_directory_chain(storage_root, &snapshot_relative.join(parent), true)?;
        let path = snapshot.join(relative);
        let file_name = relative
            .file_name()
            .ok_or_else(|| protocol_failure("remote manifest file has no file name"))?;
        let file = openat(
            &directory,
            file_name,
            OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )
        .map_err(|error| {
            let code = if matches!(error, Errno::ELOOP | Errno::ENOTDIR) {
                ErrorCode::SymlinkNotAllowed
            } else {
                ErrorCode::PathNotWritable
            };
            WorkerFailure {
                code,
                message: format!(
                    "cannot open ModelShip download file {}: {error}",
                    path.display()
                ),
                retryable: false,
                action: None,
            }
        })?;
        let mut file = File::from(file);
        let metadata = file
            .metadata()
            .map_err(|error| io_worker_failure(&path, &error))?;
        if !metadata.is_file() {
            return Err(WorkerFailure {
                code: ErrorCode::UnsupportedFileType,
                message: format!(
                    "ModelShip download target is not a regular file: {}",
                    path.display()
                ),
                retryable: false,
                action: None,
            });
        }
        let mut length = metadata.len();
        if length > durable_offset {
            file.set_len(durable_offset)
                .map_err(|error| io_worker_failure(&path, &error))?;
            file.sync_data()
                .map_err(|error| io_worker_failure(&path, &error))?;
            length = durable_offset;
        }
        file.seek(SeekFrom::Start(length))
            .map_err(|error| io_worker_failure(&path, &error))?;
        Ok((file, length))
    }

    async fn download_modelship_snapshot(
        state: &Arc<State>,
        mut current: TaskRecord,
        remote: &str,
        export_id: &ExportId,
        storage_root: &CanonicalPath,
        snapshot: &Path,
        stop: &watch::Receiver<Option<TaskStatus>>,
    ) -> Result<TaskRecord, WorkerFailure> {
        let mut after_path = None;
        let mut file_index = 0_u64;
        loop {
            let page = state
                .registry
                .lock()
                .await
                .task_file_page(
                    &current.task_id,
                    after_path.as_deref(),
                    MAX_REMOTE_PAGE_ITEMS,
                )
                .map_err(|error| registry_worker_failure(&error))?;
            if page.items.is_empty() {
                break;
            }
            for file in &page.items {
                current = download_modelship_file(
                    state,
                    current,
                    remote,
                    export_id,
                    file_index,
                    snapshot,
                    file,
                    stop,
                    storage_root,
                )
                .await?;
                file_index = file_index
                    .checked_add(1)
                    .ok_or_else(|| protocol_failure("ModelShip file index overflow"))?;
            }
            after_path = page
                .items
                .last()
                .map(|file| file.manifest.relative_path.clone());
            if !page.has_more {
                break;
            }
        }
        if Some(file_index) != current.files_total {
            return Err(protocol_failure(
                "ModelShip download did not visit the complete manifest",
            ));
        }
        Ok(current)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn download_modelship_file(
        state: &Arc<State>,
        mut current: TaskRecord,
        remote: &str,
        export_id: &ExportId,
        file_index: u64,
        snapshot: &Path,
        progress: &TaskFileProgress,
        stop: &watch::Receiver<Option<TaskStatus>>,
        storage_root: &CanonicalPath,
    ) -> Result<TaskRecord, WorkerFailure> {
        let size = progress
            .manifest
            .size_bytes
            .ok_or_else(|| protocol_failure("remote manifest file has no size"))?;
        let sha256 = progress
            .manifest
            .checksum_value
            .as_deref()
            .ok_or_else(|| protocol_failure("remote manifest file has no SHA-256"))?;
        let (file, mut offset) = open_modelship_download_file(
            storage_root.as_path(),
            snapshot,
            &progress.manifest.relative_path,
            progress.bytes_completed,
        )?;
        if offset != progress.bytes_completed
            || (offset == size && progress.status != FileStatus::Completed)
        {
            current = state
                .registry
                .lock()
                .await
                .repair_modelship_file_progress(
                    &current.task_id,
                    current.state_version,
                    &progress.manifest.relative_path,
                    offset,
                    &now_timestamp(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            state.changed.notify_waiters();
        }
        if offset == size {
            return Ok(current);
        }
        let mut destination = file;
        let (chunks, mut receiver) = mpsc::channel::<Vec<u8>>(2);
        let stream_state = Arc::clone(state);
        let stream_registry = Arc::clone(&state.registry);
        let stream_remote = remote.to_owned();
        let stream_export = export_id.clone();
        let stream_sha256 = sha256.to_owned();
        let stream_stop = stop.clone();
        let stream = tokio::spawn(async move {
            stream_state
                .remote
                .stream_modelship_export_file(
                    &stream_registry,
                    &stream_remote,
                    &stream_export,
                    file_index,
                    size,
                    &stream_sha256,
                    offset,
                    chunks,
                    stream_stop,
                )
                .await
        });
        while let Some(chunk) = receiver.recv().await {
            if chunk.is_empty() || chunk.len() > REMOTE_DOWNLOAD_FRAME_LIMIT {
                stream.abort();
                let _ = stream.await;
                return Err(protocol_failure(
                    "remote download frame exceeds its buffer limit",
                ));
            }
            let chunk_length = chunk.len();
            let write = tokio::task::spawn_blocking(move || {
                let result = destination
                    .write_all(&chunk)
                    .and_then(|()| destination.sync_data());
                (destination, result)
            })
            .await;
            let (next_destination, write_result) = match write {
                Ok(result) => result,
                Err(error) => {
                    stream.abort();
                    let _ = stream.await;
                    return Err(crashed_failure(format!(
                        "download file writer stopped: {error}"
                    )));
                }
            };
            destination = next_destination;
            if let Err(error) = write_result {
                stream.abort();
                let _ = stream.await;
                return Err(io_worker_failure(
                    &snapshot.join(&progress.manifest.relative_path),
                    &error,
                ));
            }
            offset = offset
                .checked_add(u64::try_from(chunk_length).expect("download frame length fits u64"))
                .filter(|offset| *offset <= size)
                .ok_or_else(|| protocol_failure("remote download offset overflow"))?;
            current = state
                .registry
                .lock()
                .await
                .repair_modelship_file_progress(
                    &current.task_id,
                    current.state_version,
                    &progress.manifest.relative_path,
                    offset,
                    &now_timestamp(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            state.changed.notify_waiters();
        }
        stream
            .await
            .map_err(|error| crashed_failure(format!("download stream task stopped: {error}")))?
            .map_err(cli_worker_failure)?;
        if offset != size {
            return Err(protocol_failure(
                "remote download completed at an unexpected offset",
            ));
        }
        Ok(current)
    }

    async fn verify_modelship_snapshot(
        state: &Arc<State>,
        task_id: &TaskId,
        snapshot: &Path,
        expected_files: u64,
        stop: &watch::Receiver<Option<TaskStatus>>,
    ) -> Result<(), WorkerFailure> {
        let mut hash_stop = stop.clone();
        let Some(hash) = state
            .remote
            .acquire_local_hash_permit(&mut hash_stop)
            .await
            .map_err(cli_worker_failure)?
        else {
            return Err(protocol_failure(
                "remote verification was canceled while waiting for the hash pool",
            ));
        };
        let canceled = Arc::new(AtomicBool::new(stop.borrow().is_some()));
        let watcher_canceled = Arc::clone(&canceled);
        let mut watcher_stop = stop.clone();
        let watcher = tokio::spawn(async move {
            if watcher_stop.changed().await.is_ok() {
                watcher_canceled.store(true, Ordering::Release);
            }
        });
        let result = async {
            let mut after_path = None;
            let mut verified_files = 0_u64;
            loop {
                let page = state
                    .registry
                    .lock()
                    .await
                    .task_file_page(task_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)
                    .map_err(|error| registry_worker_failure(&error))?;
                if page.items.is_empty() {
                    break;
                }
                let files = page
                    .items
                    .iter()
                    .map(|file| file.manifest.clone())
                    .collect::<Vec<_>>();
                let page_count =
                    u64::try_from(files.len()).expect("bounded manifest page fits u64");
                let path = snapshot.to_path_buf();
                let page_canceled = Arc::clone(&canceled);
                hash.spawn_blocking(move || {
                    v1_commit::verify_snapshot_page(&path, &files, || {
                        page_canceled.load(Ordering::Acquire)
                    })
                })
                .await
                .map_err(|error| crashed_failure(format!("verification worker stopped: {error}")))?
                .map_err(|error| commit_failure(&error))?;
                verified_files = verified_files
                    .checked_add(page_count)
                    .ok_or_else(|| protocol_failure("verified file count overflow"))?;
                after_path = page
                    .items
                    .last()
                    .map(|file| file.manifest.relative_path.clone());
                if !page.has_more {
                    break;
                }
            }
            let path = snapshot.to_path_buf();
            let count_canceled = Arc::clone(&canceled);
            let actual_files = hash
                .spawn_blocking(move || {
                    v1_commit::snapshot_file_count(&path, || count_canceled.load(Ordering::Acquire))
                })
                .await
                .map_err(|error| crashed_failure(format!("snapshot counter stopped: {error}")))?
                .map_err(|error| commit_failure(&error))?;
            if verified_files != expected_files || actual_files != expected_files {
                return Err(WorkerFailure {
                    code: ErrorCode::IntegrityError,
                    message: "snapshot file count differs from the remote manifest".to_owned(),
                    retryable: ErrorCode::IntegrityError.default_retryable(),
                    action: Some("Retry with --fresh to rebuild the download staging.".to_owned()),
                });
            }
            Ok(())
        }
        .await;
        watcher.abort();
        let _ = watcher.await;
        result
    }
}

async fn execute_push(state: &Arc<State>, task: TaskRecord) {
    if let Err(error) = register_task_stop(state, &task.task_id).await {
        fail_task(state, &task.task_id, &error).await;
        return;
    }
    if !claimed_task_is_current(state, &task).await {
        unregister_task_stop(state, &task.task_id).await;
        return;
    }
    let result = Box::pin(remote_push::execute_modelship_push_inner(state, &task)).await;
    clear_live_file_metrics(state, &task.task_id).await;
    if let Err(error) = result {
        // Cancellation owns its remote acknowledgement and terminal state until it returns.
        let _decision = lock_task_commit(state, &task.task_id).await;
        fail_task(state, &task.task_id, &error).await;
    }
    remote_push::release_local_export(state, &task.task_id).await;
    unregister_task_stop(state, &task.task_id).await;
}

mod remote_push {
    #[allow(clippy::wildcard_imports)]
    use super::*;

    const PUSH_EXPORT_LEASE_HOURS: i64 = 24;

    #[allow(clippy::too_many_lines)]
    pub(super) async fn execute_modelship_push_inner(
        state: &Arc<State>,
        queued: &TaskRecord,
    ) -> Result<(), WorkerFailure> {
        if queued.status != TaskStatus::Resolving {
            return Err(protocol_failure(
                "ModelShip push task was not claimed for resolving",
            ));
        }
        let input = state
            .registry
            .lock()
            .await
            .task_input(&queued.task_id)
            .map_err(|error| registry_worker_failure(&error))?;
        let TaskInput::ModelshipPush(details) = input else {
            return Err(protocol_failure("push task has non-ModelShip input"));
        };
        let remote = details.remote_peer_id.to_string();
        let mut stop = subscribe_task_stop(state, &queued.task_id).await?;
        if reconcile_before_preparation(state, queued, &details, &remote, &mut stop).await? {
            return Ok(());
        }
        let Some((model, export)) =
            prepare_local_export(state, queued, &details, &mut stop).await?
        else {
            return Ok(());
        };
        let mut current = state
            .registry
            .lock()
            .await
            .activate_modelship_push_export(
                &queued.task_id,
                queued.state_version,
                &export.export_id,
                &now_timestamp(),
            )
            .map_err(|error| registry_worker_failure(&error))?;
        state.changed.notify_waiters();

        let content_digest = export
            .content_digest
            .clone()
            .ok_or_else(|| protocol_failure("ready push export lost its content digest"))?;
        let total_files = export
            .file_count
            .ok_or_else(|| protocol_failure("ready push export lost its file count"))?;
        let total_size_bytes = export
            .size_bytes
            .ok_or_else(|| protocol_failure("ready push export lost its byte size"))?;
        let create = CreateTransferRequest {
            operation_id: details.operation_id.clone(),
            idempotency_key: details.idempotency_key.clone(),
            name: model.display_name.clone(),
            content_digest: content_digest.clone(),
            total_files,
            total_size_bytes,
            origin: Some(model_origin(&model)),
        };
        let Some(mut status) = push_call_or_stop(
            &mut stop,
            state
                .remote
                .create_modelship_transfer(&state.registry, &remote, &create),
        )
        .await?
        else {
            return Ok(());
        };
        current = bind_transfer_status(state, current, &status).await?;

        let fresh = push_retry_is_fresh(state, &current, &details).await?;
        let Some(reclaimed) = push_call_or_stop(
            &mut stop,
            state.remote.reclaim_modelship_transfer(
                &state.registry,
                &remote,
                &status.transfer_id,
                &details.operation_id,
                &content_digest,
                total_files,
                fresh,
            ),
        )
        .await?
        else {
            return Ok(());
        };
        status = reclaimed;
        current = bind_transfer_status(state, current, &status).await?;
        ensure_transfer_active(&status)?;

        if status.state == "awaiting_manifest" {
            status = upload_manifest_pages(
                state,
                &current,
                &details,
                &remote,
                &content_digest,
                total_files,
                total_size_bytes,
                status,
                &mut stop,
            )
            .await?;
            current = bind_transfer_status(state, current, &status).await?;
        }

        let export_root = export_root(&model, &export)?;
        let (uploaded, last_status) = upload_files(
            state,
            current,
            &details,
            &remote,
            &content_digest,
            total_files,
            total_size_bytes,
            &export_root,
            &status.transfer_id,
            &mut stop,
        )
        .await?;
        current = bind_transfer_status(state, uploaded, &last_status).await?;
        if current.bytes_completed != total_size_bytes || current.files_completed != total_files {
            return Err(protocol_failure(
                "push upload did not reconcile the complete remote manifest",
            ));
        }
        current = state
            .registry
            .lock()
            .await
            .mark_modelship_push_commit_requested(
                &current.task_id,
                current.state_version,
                &now_timestamp(),
            )
            .map_err(|error| registry_worker_failure(&error))?;
        state.changed.notify_waiters();

        let status = match last_status.state.as_str() {
            "completed" | "verifying" | "committing" => last_status,
            "receiving" => state
                .remote
                .commit_modelship_transfer(
                    &state.registry,
                    &remote,
                    &status.transfer_id,
                    &details.operation_id,
                    &content_digest,
                    total_files,
                )
                .await
                .map_err(commit_request_failure)?,
            _ => {
                return Err(protocol_failure(
                    "destination transfer did not enter a committable state",
                ));
            }
        };
        let transfer_id = status.transfer_id.clone();
        if matches!(status.state.as_str(), "verifying" | "committing") {
            current = state
                .registry
                .lock()
                .await
                .mark_modelship_push_committing(
                    &current.task_id,
                    current.state_version,
                    &now_timestamp(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            state.changed.notify_waiters();
        }
        reconcile_commit_receipt(
            state,
            current,
            &details,
            &remote,
            &content_digest,
            total_files,
            &transfer_id,
            status,
            &mut stop,
        )
        .await
    }

    async fn reconcile_before_preparation(
        state: &Arc<State>,
        current: &TaskRecord,
        details: &ModelshipPushInput,
        remote: &str,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<bool, WorkerFailure> {
        let context = state
            .registry
            .lock()
            .await
            .modelship_push_reconciliation_context(&current.task_id)
            .map_err(|error| registry_worker_failure(&error))?;
        let Some(context) = context else {
            return Ok(false);
        };
        let query = state.remote.modelship_transfer_status(
            &state.registry,
            remote,
            &context.transfer_id,
            &details.operation_id,
            &context.content_digest,
            context.total_files,
            None,
            None,
        );
        let status = tokio::select! {
            result = query => result.map_err(|error| {
                if context.commit_may_have_been_sent {
                    commit_poll_failure(&error)
                } else {
                    cli_worker_failure(error)
                }
            })?,
            changed = stop.changed() => {
                let _ = changed;
                return Ok(true);
            }
        };
        if matches!(
            status.state.as_str(),
            "completed" | "verifying" | "committing"
        ) {
            reconcile_commit_receipt(
                state,
                current.clone(),
                details,
                remote,
                &context.content_digest,
                context.total_files,
                &context.transfer_id,
                status,
                stop,
            )
            .await?;
            return Ok(true);
        }
        Ok(false)
    }

    #[allow(clippy::too_many_lines)]
    async fn prepare_local_export(
        state: &Arc<State>,
        queued: &TaskRecord,
        details: &ModelshipPushInput,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<Option<(ModelRecord, ExportRecord)>, WorkerFailure> {
        let (model, mut export) = {
            let mut registry = state.registry.lock().await;
            let model = registry
                .model(&details.source_model_id)
                .map_err(|error| registry_worker_failure(&error))?;
            let expected_digest = model.content_digest.clone();
            let existing = registry
                .push_export_for_task(&queued.task_id)
                .map_err(|error| registry_worker_failure(&error))?;
            let export = if let Some(existing) = existing {
                existing
            } else {
                let external = model.ownership == Ownership::External;
                registry
                    .create_or_get_export_with_capacity(
                        &CreateExport {
                            owner_node_id: details.remote_peer_id.clone(),
                            idempotency_key: format!(
                                "{}:{}",
                                queued.task_id, details.preparation_generation
                            ),
                            local_task_id: Some(queued.task_id.clone()),
                            preparation_generation: details.preparation_generation,
                            source_model_id: details.source_model_id.clone(),
                            expected_content_digest: expected_digest,
                            staging_root: external.then(|| details.storage_root.clone()),
                            staging_key: external.then(|| details.staging_key.clone()),
                            lease_expires_at: future_timestamp(PUSH_EXPORT_LEASE_HOURS),
                            created_at: now_timestamp(),
                        },
                        |claims| crate::v1_storage::check_capacity(&state.paths.home, claims),
                    )
                    .map_err(|error| registry_worker_failure(&error))?
                    .0
            };
            (model, export)
        };
        if export.state == ExportState::Preparing {
            let Some(permits) = state
                .remote
                .acquire_local_export_permits(stop)
                .await
                .map_err(cli_worker_failure)?
            else {
                return Ok(None);
            };
            let operation_canceled = Arc::new(AtomicBool::new(stop.borrow().is_some()));
            let server_canceled = Arc::new(AtomicBool::new(false));
            let expires_at = future_timestamp(PUSH_EXPORT_LEASE_HOURS);
            let changed_at = now_timestamp();
            let prepared = {
                let preparation = v1_export::prepare_export(
                    &state.registry,
                    &state.paths.home,
                    &export,
                    &permits.hash,
                    v1_export::ExportCancellation::new(
                        server_canceled,
                        Arc::clone(&operation_canceled),
                    ),
                    &expires_at,
                    &changed_at,
                );
                tokio::pin!(preparation);
                if stop.borrow().is_some() {
                    operation_canceled.store(true, Ordering::Release);
                    preparation.await
                } else {
                    tokio::select! {
                        result = &mut preparation => result,
                        changed = stop.changed() => {
                            let _ = changed;
                            operation_canceled.store(true, Ordering::Release);
                            preparation.await
                        }
                    }
                }
            };
            if let Err(error) = prepared {
                if error.canceled && stop.borrow().is_some() {
                    return Ok(None);
                }
                let _ = state.registry.lock().await.fail_export(
                    &export.export_id,
                    error.code,
                    &error.message,
                    &now_timestamp(),
                );
                return Err(export_prepare_failure(error));
            }
            export = state
                .registry
                .lock()
                .await
                .push_export_for_task(&queued.task_id)
                .map_err(|error| registry_worker_failure(&error))?
                .ok_or_else(|| protocol_failure("prepared push export disappeared"))?;
        }
        if export.state != ExportState::Ready {
            return Err(WorkerFailure {
                code: export
                    .error_code
                    .as_deref()
                    .and_then(|code| {
                        ErrorCode::ALL
                            .iter()
                            .copied()
                            .find(|candidate| candidate.as_str() == code)
                    })
                    .unwrap_or(ErrorCode::StateConflict),
                message: export
                    .error_message
                    .clone()
                    .unwrap_or_else(|| "local push export is not ready".to_owned()),
                retryable: false,
                action: None,
            });
        }
        Ok(Some((model, export)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_manifest_pages(
        state: &Arc<State>,
        current: &TaskRecord,
        details: &ModelshipPushInput,
        remote: &str,
        content_digest: &ContentDigest,
        total_files: u64,
        total_size_bytes: u64,
        mut status: TransferStatusResponse,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<TransferStatusResponse, WorkerFailure> {
        let mut page_index = 0_u32;
        while status.state == "awaiting_manifest" {
            let page = state
                .registry
                .lock()
                .await
                .modelship_push_manifest_page(&current.task_id, page_index)
                .map_err(|error| registry_worker_failure(&error))?
                .ok_or_else(|| {
                    protocol_failure("push export manifest ended before its final page")
                })?;
            if page.total_files != total_files
                || page.total_size_bytes != total_size_bytes
                || page.content_digest != *content_digest
            {
                return Err(protocol_failure(
                    "push manifest aggregates differ from the ready local export",
                ));
            }
            let final_page = page.final_page;
            let Some(next) = push_call_or_stop(
                stop,
                state.remote.upload_modelship_transfer_manifest(
                    &state.registry,
                    remote,
                    &status.transfer_id,
                    &details.operation_id,
                    content_digest,
                    total_files,
                    &page,
                ),
            )
            .await?
            else {
                return Ok(status);
            };
            status = next;
            ensure_transfer_active(&status)?;
            if final_page && status.state == "awaiting_manifest" {
                return Err(protocol_failure(
                    "destination did not activate the final push manifest page",
                ));
            }
            page_index = page_index
                .checked_add(1)
                .ok_or_else(|| protocol_failure("push manifest page index overflow"))?;
        }
        Ok(status)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn upload_files(
        state: &Arc<State>,
        mut current: TaskRecord,
        details: &ModelshipPushInput,
        remote: &str,
        content_digest: &ContentDigest,
        total_files: u64,
        total_size_bytes: u64,
        export_root: &Path,
        transfer_id: &modelship_core::v1::domain::TransferId,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<(TaskRecord, TransferStatusResponse), WorkerFailure> {
        let mut after = None;
        let mut aggregate_bytes = 0_u64;
        let mut aggregate_files = 0_u64;
        let mut rate = upload_progress::UploadRate::new(Instant::now());
        let last_status = loop {
            let Some(status) = push_call_or_stop(
                stop,
                state.remote.modelship_transfer_status(
                    &state.registry,
                    remote,
                    transfer_id,
                    &details.operation_id,
                    content_digest,
                    total_files,
                    after,
                    None,
                ),
            )
            .await?
            else {
                return Err(stopped_failure("upload status reconciliation"));
            };
            ensure_transfer_active(&status)?;
            if status.durable_offsets.is_empty() {
                return Err(protocol_failure(
                    "destination omitted the upload offset page",
                ));
            }
            let start_index = after
                .map_or(Some(0), |value| value.checked_add(1))
                .ok_or_else(|| protocol_failure("push file index overflow"))?;
            let files = state
                .registry
                .lock()
                .await
                .modelship_push_file_range(
                    &current.task_id,
                    start_index,
                    status.durable_offsets.len(),
                )
                .map_err(|error| registry_worker_failure(&error))?;
            crate::v1_remote::validate_transfer_status(
                &status,
                Some(transfer_id),
                &details.operation_id,
                content_digest,
                total_files,
                after,
                Some(&files),
            )
            .map_err(cli_worker_failure)?;
            let mut page_progress = Vec::with_capacity(files.len());
            for (file, offset) in files.iter().zip(&status.durable_offsets) {
                aggregate_bytes = aggregate_bytes
                    .checked_add(offset.durable_offset)
                    .ok_or_else(|| protocol_failure("push byte progress overflow"))?;
                if offset.completed {
                    aggregate_files = aggregate_files
                        .checked_add(1)
                        .ok_or_else(|| protocol_failure("push file progress overflow"))?;
                }
                page_progress.push(TaskFileProgress {
                    manifest: file.as_manifest_file(),
                    status: if offset.completed {
                        FileStatus::Completed
                    } else {
                        FileStatus::Uploading
                    },
                    bytes_completed: offset.durable_offset,
                });
            }
            let now = Instant::now();
            rate.reconcile(aggregate_bytes, now);
            let (speed, eta) = rate.metrics(aggregate_bytes, total_size_bytes, now);
            current = persist_progress(
                state,
                &current,
                Some(total_size_bytes),
                aggregate_bytes,
                Some(total_files),
                aggregate_files,
                page_progress
                    .iter()
                    .find(|progress| progress.status != FileStatus::Completed)
                    .map(|progress| progress.manifest.relative_path.clone()),
                speed,
                eta,
                page_progress,
            )
            .await?;

            for (index, (file, durable)) in files.iter().zip(&status.durable_offsets).enumerate() {
                let mut offset = durable.durable_offset;
                while offset < file.size_bytes {
                    if stop.borrow().is_some() {
                        return Err(stopped_failure("file upload"));
                    }
                    let length = (file.size_bytes - offset).min(crate::v1_receive::MAX_CHUNK_BYTES);
                    let Some(hash_permit) = state
                        .remote
                        .acquire_local_hash_permit(stop)
                        .await
                        .map_err(cli_worker_failure)?
                    else {
                        return Err(stopped_failure("file chunk hashing"));
                    };
                    let root = export_root.to_path_buf();
                    let relative_path = file.relative_path.clone();
                    let expected_size = file.size_bytes;
                    let chunk_hash = hash_permit
                        .spawn_blocking(move || {
                            v1_export::hash_export_file_range(
                                &root,
                                &relative_path,
                                expected_size,
                                offset,
                                length,
                            )
                        })
                        .await
                        .map_err(|error| {
                            crashed_failure(format!("push chunk hash worker stopped: {error}"))
                        })?
                        .map_err(export_prepare_failure)?;
                    drop(hash_permit);
                    let root = export_root.to_path_buf();
                    let relative_path = file.relative_path.clone();
                    let expected_size = file.size_bytes;
                    let source = tokio::task::spawn_blocking(move || {
                        v1_export::open_export_file(&root, &relative_path, expected_size, offset)
                    })
                    .await
                    .map_err(|error| crashed_failure(format!("push file opener stopped: {error}")))?
                    .map_err(export_prepare_failure)?;
                    let acknowledgement = state
                        .remote
                        .stream_modelship_transfer_chunk(
                            &state.registry,
                            remote,
                            transfer_id,
                            file.file_index,
                            file.size_bytes,
                            offset,
                            length,
                            &chunk_hash,
                            source,
                            stop.clone(),
                        )
                        .await;
                    let acknowledgement = match acknowledgement {
                        Ok(acknowledgement) => acknowledgement,
                        Err(_) if stop.borrow().is_some() => {
                            return Err(stopped_failure("file upload"));
                        }
                        Err(error) => return Err(cli_worker_failure(error)),
                    };
                    offset = acknowledgement.durable_offset;
                    aggregate_bytes = aggregate_bytes
                        .checked_add(length)
                        .ok_or_else(|| protocol_failure("push byte progress overflow"))?;
                    if acknowledgement.completed {
                        aggregate_files = aggregate_files
                            .checked_add(1)
                            .ok_or_else(|| protocol_failure("push file progress overflow"))?;
                    }
                    let now = Instant::now();
                    rate.acknowledge(aggregate_bytes, length, now);
                    let (speed, eta) = rate.metrics(aggregate_bytes, total_size_bytes, now);
                    // Piggyback the next current path on the existing ACK progress write.
                    let current_file = if acknowledgement.completed {
                        files[index + 1..]
                            .iter()
                            .zip(&status.durable_offsets[index + 1..])
                            .find(|(_, durable)| !durable.completed)
                            .map(|(file, _)| file.relative_path.clone())
                    } else {
                        Some(file.relative_path.clone())
                    };
                    current = persist_progress(
                        state,
                        &current,
                        Some(total_size_bytes),
                        aggregate_bytes,
                        Some(total_files),
                        aggregate_files,
                        current_file,
                        speed,
                        eta,
                        vec![TaskFileProgress {
                            manifest: file.as_manifest_file(),
                            status: if acknowledgement.completed {
                                FileStatus::Completed
                            } else {
                                FileStatus::Uploading
                            },
                            bytes_completed: offset,
                        }],
                    )
                    .await?;
                    test_push_ack_gate(&current.task_id, stop).await?;
                }
            }
            after = files.last().map(|file| file.file_index);
            if status.next_cursor.is_none() {
                break status;
            }
        };
        Ok((current, last_status))
    }

    async fn test_push_ack_gate(
        task_id: &TaskId,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<(), WorkerFailure> {
        let Some(root) = env::var_os("MODELSHIP_V1_TEST_PUSH_ACK_GATE_DIR").map(PathBuf::from)
        else {
            return Ok(());
        };
        let entered = root.join(format!("{task_id}.entered"));
        if entered.is_file() {
            return Ok(());
        }
        fs::write(&entered, "entered").map_err(|error| protocol_failure(error.to_string()))?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !root.join(format!("{task_id}.release")).is_file() && Instant::now() < deadline {
            if stop.borrow().is_some() {
                return Err(stopped_failure("upload ACK gate"));
            }
            tokio::select! {
                changed = stop.changed() => { let _ = changed; },
                () = sleep(Duration::from_millis(10)) => {},
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn reconcile_commit_receipt(
        state: &Arc<State>,
        current: TaskRecord,
        details: &ModelshipPushInput,
        remote: &str,
        content_digest: &ContentDigest,
        total_files: u64,
        transfer_id: &modelship_core::v1::domain::TransferId,
        mut status: TransferStatusResponse,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<(), WorkerFailure> {
        loop {
            ensure_transfer_active(&status)?;
            if status.state == "completed" {
                let receipt = status
                    .receipt
                    .clone()
                    .ok_or_else(|| protocol_failure("completed transfer omitted its receipt"))?
                    .into_receipt();
                state
                    .registry
                    .lock()
                    .await
                    .reconcile_modelship_push_receipt(
                        &current.task_id,
                        current.state_version,
                        &receipt,
                    )
                    .map_err(|error| registry_worker_failure(&error))?;
                state.changed.notify_waiters();
                return Ok(());
            }
            if !matches!(status.state.as_str(), "verifying" | "committing") {
                return Err(protocol_failure(
                    "commit response did not enter receipt reconciliation",
                ));
            }
            if !push_sleep_or_stop(stop, REMOTE_EXPORT_POLL_INTERVAL).await {
                return Ok(());
            }
            status = state
                .remote
                .modelship_transfer_status(
                    &state.registry,
                    remote,
                    transfer_id,
                    &details.operation_id,
                    content_digest,
                    total_files,
                    None,
                    None,
                )
                .await
                .map_err(|error| commit_poll_failure(&error))?;
        }
    }

    async fn bind_transfer_status(
        state: &Arc<State>,
        current: TaskRecord,
        status: &TransferStatusResponse,
    ) -> Result<TaskRecord, WorkerFailure> {
        let bound = state
            .registry
            .lock()
            .await
            .modelship_push_transfer_id(&current.task_id)
            .map_err(|error| registry_worker_failure(&error))?;
        if bound.as_ref() == Some(&status.transfer_id)
            && (status.receive_task_id.is_none()
                || current.remote_task_id == status.receive_task_id)
        {
            return Ok(current);
        }
        let updated = state
            .registry
            .lock()
            .await
            .bind_modelship_push_transfer(
                &current.task_id,
                current.state_version,
                &status.transfer_id,
                status.receive_task_id.as_ref(),
                &now_timestamp(),
            )
            .map_err(|error| registry_worker_failure(&error))?;
        state.changed.notify_waiters();
        Ok(updated)
    }

    async fn push_retry_is_fresh(
        state: &State,
        current: &TaskRecord,
        details: &ModelshipPushInput,
    ) -> Result<bool, WorkerFailure> {
        let Some(parent_id) = current.parent_task_id.as_ref() else {
            return Ok(false);
        };
        let parent = state
            .registry
            .lock()
            .await
            .task_input(parent_id)
            .map_err(|error| registry_worker_failure(&error))?;
        let TaskInput::ModelshipPush(parent) = parent else {
            return Err(protocol_failure("push retry parent has incompatible input"));
        };
        Ok(parent.staging_key != details.staging_key)
    }

    fn ensure_transfer_active(status: &TransferStatusResponse) -> Result<(), WorkerFailure> {
        if let Some(error) = transfer_status_failure(status).map_err(cli_worker_failure)? {
            return Err(cli_worker_failure(error));
        }
        Ok(())
    }

    async fn push_call_or_stop<T>(
        stop: &mut watch::Receiver<Option<TaskStatus>>,
        call: impl Future<Output = Result<T, CliError>>,
    ) -> Result<Option<T>, WorkerFailure> {
        if stop.borrow().is_some() {
            return Ok(None);
        }
        tokio::select! {
            result = call => result.map(Some).map_err(cli_worker_failure),
            changed = stop.changed() => {
                let _ = changed;
                Ok(None)
            }
        }
    }

    async fn push_sleep_or_stop(
        stop: &mut watch::Receiver<Option<TaskStatus>>,
        duration: Duration,
    ) -> bool {
        if stop.borrow().is_some() {
            return false;
        }
        tokio::select! {
            () = sleep(duration) => true,
            changed = stop.changed() => {
                let _ = changed;
                false
            }
        }
    }

    fn export_root(model: &ModelRecord, export: &ExportRecord) -> Result<PathBuf, WorkerFailure> {
        if model.ownership == Ownership::Managed {
            return Ok(model.final_path.as_path().to_path_buf());
        }
        let root = export
            .staging_root
            .as_ref()
            .ok_or_else(|| protocol_failure("external push export lost its staging root"))?;
        let key = export
            .staging_key
            .as_deref()
            .ok_or_else(|| protocol_failure("external push export lost its staging key"))?;
        Ok(root
            .as_path()
            .join(".modelship-staging-v1")
            .join(key)
            .join("export"))
    }

    fn model_origin(model: &ModelRecord) -> RemoteOrigin {
        RemoteOrigin {
            source: model.source,
            name: model.display_name.clone(),
            resolved_revision: Some(model.resolved_revision.clone()),
            source_peer_id: model.source_peer_id.clone(),
            description: "direct source recorded by the sending ModelShip node".to_owned(),
        }
    }

    fn export_prepare_failure(error: v1_export::ExportPrepareError) -> WorkerFailure {
        WorkerFailure {
            code: error.code,
            message: error.message,
            retryable: error.code.default_retryable(),
            action: (error.code == ErrorCode::SourceChanged)
                .then(|| "Retry with --fresh after validating the source model.".to_owned()),
        }
    }

    fn commit_request_failure(error: CliError) -> WorkerFailure {
        if matches!(error.code, ErrorCode::NetworkError | ErrorCode::ServerError) {
            return WorkerFailure {
                code: ErrorCode::RemoteCommitUnknown,
                message: format!(
                    "the destination commit result is unknown and must be reconciled: {}",
                    error.message
                ),
                retryable: true,
                action: Some("Retry the task to reconcile the original operation.".to_owned()),
            };
        }
        cli_worker_failure(error)
    }

    fn commit_poll_failure(error: &CliError) -> WorkerFailure {
        WorkerFailure {
            code: ErrorCode::RemoteCommitUnknown,
            message: format!(
                "the destination commit receipt could not be reconciled: {}",
                error.message
            ),
            retryable: true,
            action: Some("Retry the task to reconcile the original operation.".to_owned()),
        }
    }

    fn stopped_failure(operation: &str) -> WorkerFailure {
        WorkerFailure {
            code: ErrorCode::StateConflict,
            message: format!("push stopped during {operation}"),
            retryable: false,
            action: None,
        }
    }

    fn future_timestamp(hours: i64) -> String {
        let value = OffsetDateTime::now_utc() + time::Duration::hours(hours);
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            value.year(),
            u8::from(value.month()),
            value.day(),
            value.hour(),
            value.minute(),
            value.second(),
            value.millisecond()
        )
    }

    pub(super) async fn release_local_export(state: &Arc<State>, task_id: &TaskId) {
        let export = match state.registry.lock().await.push_export_for_task(task_id) {
            Ok(Some(export)) => export,
            Ok(None) => return,
            Err(error) => {
                let _ = append_log(
                    &state.paths.log,
                    &format!("cannot inspect push export for {task_id}: {error}"),
                );
                return;
            }
        };
        let released = match state.registry.lock().await.release_export(
            &export.export_id,
            &export.owner_node_id,
            &now_timestamp(),
        ) {
            Ok(released) => released,
            Err(error) => {
                let _ = append_log(
                    &state.paths.log,
                    &format!("cannot release push export {}: {error}", export.export_id),
                );
                return;
            }
        };
        if released.staging_root.is_some() {
            if let Err(error) = v1_export::cleanup_export_staging(&released).await {
                let _ = append_log(
                    &state.paths.log,
                    &format!(
                        "cannot clean push export staging {}: {}",
                        released.export_id, error.message
                    ),
                );
                return;
            }
            if let Err(error) = state
                .registry
                .lock()
                .await
                .complete_export_staging_cleanup(&released.export_id, &now_timestamp())
            {
                let _ = append_log(
                    &state.paths.log,
                    &format!(
                        "cannot complete push export cleanup {}: {error}",
                        released.export_id
                    ),
                );
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn execute_pull_inner(state: &Arc<State>, queued: &TaskRecord) -> Result<(), WorkerFailure> {
    if queued.status != TaskStatus::Downloading {
        return Err(protocol_failure(
            "pull task was not claimed for downloading",
        ));
    }
    let input = {
        let registry = state.registry.lock().await;
        registry
            .task_input(&queued.task_id)
            .map_err(|error| protocol_failure(error.to_string()))?
    };
    let TaskInput::Pull {
        model,
        source,
        resolved_revision,
        storage_root,
        staging_key,
        ..
    } = input
    else {
        return Err(protocol_failure("pull task has non-pull input"));
    };
    let downloading = queued.clone();
    {
        let mut registry = state.registry.lock().await;
        registry
            .update_current_source_attempt(
                &queued.task_id,
                SourceAttemptStatus::Running,
                &now_timestamp(),
                None,
            )
            .map_err(|error| protocol_failure(error.to_string()))?;
    }
    let files = {
        let registry = state.registry.lock().await;
        registry
            .task_files(&queued.task_id)
            .map_err(|error| protocol_failure(error.to_string()))?
    };
    initialize_live_file_metrics(state, &queued.task_id, &files).await;
    let manifests = files
        .iter()
        .map(|file| (file.manifest.relative_path.clone(), file.manifest.clone()))
        .collect::<BTreeMap<_, _>>();
    let destination = staging_path(&storage_root, &staging_key, source);
    fs::create_dir_all(&destination).map_err(|error| io_worker_failure(&destination, &error))?;
    let request_id = format!("worker_{}", ulid::Ulid::new());
    let request = WorkerRequest {
        protocol_version: WORKER_PROTOCOL_VERSION,
        request_id: request_id.clone(),
        operation: WorkerOperation::Download {
            source: legacy_source(source),
            namespace: model.namespace.clone(),
            repository: model.repository.clone(),
            revision: resolved_revision,
            destination: destination.display().to_string(),
            resume: true,
            files: files
                .iter()
                .map(|file| worker_from_manifest(&file.manifest))
                .collect(),
        },
    };
    let mut stop = subscribe_task_stop(state, &queued.task_id).await?;
    let mut child = start_worker(state)?;
    if deliver_worker_request_or_stop(&mut child, &request, &mut stop)
        .await?
        .is_some()
    {
        transition_required_with_reset(state, &queued.task_id, TaskStatus::Canceled, false).await?;
        return Ok(());
    }
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| protocol_failure("worker stdout missing"))?;
    let (mut events, reader_task) = worker_event_channel(stdout);
    let mut sequence = 0_u64;
    let mut ready = false;
    let mut current = downloading;
    let mut progress = DownloadProgressBuffer::new(&current, &files);
    let mut progress_tick = interval(Duration::from_millis(500));
    progress_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    progress_tick.tick().await;
    let result = loop {
        tokio::select! {
            biased;
            stopped = wait_for_task_stop_signal(&mut stop) => {
                let status = match stopped {
                    Ok(status) => status,
                    Err(error) => break Err(error),
                };
                break Err(WorkerFailure {
                    code: ErrorCode::StateConflict,
                    message: format!("task {} stopped while worker was running: {status}", queued.task_id),
                    retryable: false,
                    action: None,
                });
            }
            event = events.recv() => {
                let event = match event {
                    Some(Ok(event)) => event,
                    Some(Err(error)) => break Err(error),
                    None => break Err(crashed_failure(
                        "download worker closed without terminal event",
                    )),
                };
                if let Err(error) = validate_worker_event(&event, &request_id, sequence) {
                    break Err(error);
                }
                sequence += 1;
                match event.event {
                    WorkerEventKind::Ready { .. } => {
                        if ready { break Err(protocol_failure("worker sent duplicate ready event")); }
                        ready = true;
                    }
                    WorkerEventKind::Progress {
                        bytes_downloaded,
                        bytes_total,
                        files_downloaded,
                        files_total,
                        current_file,
                        speed_bytes_per_second,
                        eta_seconds,
                    } => {
                        if !ready { break Err(protocol_failure("worker sent progress event before ready")); }
                        progress.update_aggregate(DownloadAggregateProgress {
                        bytes_total,
                        bytes_completed: bytes_downloaded,
                        files_total: Some(files_total),
                        files_completed: files_downloaded,
                        current_file,
                        speed_bytes_per_second,
                        eta_seconds,
                        });
                    }
                    WorkerEventKind::FileProgress {
                        relative_path,
                        bytes_downloaded,
                        bytes_total,
                        status,
                        speed_bytes_per_second,
                        eta_seconds,
                    } => {
                        if !ready { break Err(protocol_failure("worker sent file progress before ready")); }
                        let Some(manifest) = manifests.get(&relative_path) else {
                            break Err(protocol_failure(
                                "worker reported unknown manifest file",
                            ));
                        };
                        if bytes_total != manifest.size_bytes {
                            break Err(protocol_failure(
                                "worker file total differs from persisted manifest",
                            ));
                        }
                        if let Err(error) = update_live_file_metrics(
                            state,
                            &queued.task_id,
                            &relative_path,
                            speed_bytes_per_second,
                            eta_seconds,
                        )
                        .await
                        {
                            break Err(error);
                        }
                        progress.update_file(TaskFileProgress {
                            manifest: manifest.clone(),
                            status: file_status(status),
                            bytes_completed: bytes_downloaded,
                        });
                    }
                    WorkerEventKind::Completed { .. } => {
                        if !ready { break Err(protocol_failure("worker sent completed event before ready")); }
                        if let Err(error) =
                            flush_download_progress(state, &current, &mut progress).await
                        {
                            break Err(error);
                        }
                        break Ok(());
                    }
                    WorkerEventKind::Error {
                        code,
                        message,
                        retryable,
                        action,
                        ..
                    } => {
                        if let Err(error) = flush_download_progress(state, &current, &mut progress).await {
                            break Err(error);
                        }
                        break Err(WorkerFailure {
                            code: v1_error(code.as_str()),
                            message,
                            retryable,
                            action,
                        });
                    }
                    _ => break Err(protocol_failure("invalid download worker event")),
                }
            }
            _ = progress_tick.tick() => {
                match flush_download_progress(state, &current, &mut progress).await {
                    Ok(flushed) => current = flushed,
                    Err(error) => break Err(error),
                }
            }
        }
    };
    reader_task.abort();
    let _ = reader_task.await;
    terminate_worker(&mut child).await;
    result?;
    v1_commit::inject_crash("after_download");
    let verifying =
        transition_required_reset(state, &queued.task_id, TaskStatus::Verifying).await?;
    v1_commit::inject_crash("before_verify");
    let manifest = files
        .iter()
        .map(|file| file.manifest.clone())
        .collect::<Vec<_>>();
    let verified = verify_snapshot_task(state, verifying, &destination, &manifest).await?;
    v1_commit::inject_crash("after_verify");
    publish_verified_hub_pull(state, &verified, &storage_root, &destination).await
}

async fn publish_verified_hub_pull(
    state: &Arc<State>,
    verified: &TaskRecord,
    storage_root: &CanonicalPath,
    destination: &Path,
) -> Result<(), WorkerFailure> {
    test_pull_commit_gate(&verified.task_id, "before-seal").await?;
    let _decision = lock_task_commit(state, &verified.task_id).await;
    let current = {
        let mut registry = state.registry.lock().await;
        registry
            .seal_pull_verification(&verified.task_id, verified.state_version, &now_timestamp())
            .map_err(|error| registry_worker_failure(&error))?
    };
    test_pull_commit_gate(&verified.task_id, "after-seal").await?;
    state.changed.notify_waiters();
    let model_id = current
        .model_id
        .clone()
        .ok_or_else(|| protocol_failure("pull task lost model binding"))?;
    let final_path = {
        let registry = state.registry.lock().await;
        registry
            .model(&model_id)
            .map_err(|error| protocol_failure(error.to_string()))?
            .final_path
    };
    let handle = v1_commit::prepare_and_swap(
        storage_root.as_path(),
        &verified.task_id,
        &model_id,
        destination,
        final_path.as_path(),
    )
    .map_err(|error| commit_failure(&error))?;
    let completion = async {
        test_pull_commit_gate(&verified.task_id, "after-swap").await?;
        v1_commit::inject_crash("before_db_commit");
        test_pull_commit_gate(&verified.task_id, "before-db").await?;
        state
            .registry
            .lock()
            .await
            .complete_pull(&verified.task_id, current.state_version, &now_timestamp())
            .map_err(|error| registry_worker_failure(&error))
    }
    .await;
    if let Err(error) = completion {
        handle
            .rollback()
            .map_err(|rollback| commit_failure(&rollback))?;
        return Err(error);
    }
    v1_commit::inject_crash("after_db_commit");
    test_pull_commit_gate(&verified.task_id, "after-db").await?;
    handle.finish().map_err(|error| commit_failure(&error))?;
    state.changed.notify_waiters();
    Ok(())
}

async fn test_pull_commit_gate(task_id: &TaskId, phase: &str) -> Result<(), WorkerFailure> {
    if env::var("MODELSHIP_V1_TEST_PULL_COMMIT_GATE").as_deref() != Ok(phase) {
        return Ok(());
    }
    let root = env::var_os("MODELSHIP_V1_TEST_PULL_COMMIT_DIR")
        .map(PathBuf::from)
        .ok_or_else(|| protocol_failure("pull commit gate has no test directory"))?;
    let entered = root.join(format!("{task_id}.{phase}.entered"));
    fs::write(&entered, b"entered\n")
        .and_then(|()| File::open(&entered)?.sync_all())
        .map_err(|error| protocol_failure(format!("cannot record pull commit gate: {error}")))?;
    while !root.join(format!("{task_id}.{phase}.release")).is_file() {
        sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

async fn execute_import(state: &Arc<State>, task: TaskRecord) {
    if let Err(error) = register_task_stop(state, &task.task_id).await {
        fail_task(state, &task.task_id, &error).await;
        return;
    }
    if !claimed_task_is_current(state, &task).await {
        unregister_task_stop(state, &task.task_id).await;
        return;
    }
    let result = execute_import_inner(state, &task).await;
    unregister_task_stop(state, &task.task_id).await;
    if let Err(error) = result {
        fail_task(state, &task.task_id, &error).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn execute_import_inner(
    state: &Arc<State>,
    queued: &TaskRecord,
) -> Result<(), WorkerFailure> {
    if queued.status != TaskStatus::Resolving {
        return Err(protocol_failure(
            "import task was not claimed for resolving",
        ));
    }
    let input = {
        let registry = state.registry.lock().await;
        registry
            .task_input(&queued.task_id)
            .map_err(|error| registry_worker_failure(&error))?
    };
    let TaskInput::Import {
        source_path,
        name,
        label,
        ownership,
        storage_root,
        replace,
    } = &input
    else {
        return Err(protocol_failure("import task has non-import input"));
    };

    let resolving = queued.clone();
    let plan = plan_import_task(state, &queued.task_id, source_path).await?;
    let planned_total = plan.files.iter().try_fold(0_u64, |total, file| {
        total.checked_add(file.size_bytes.unwrap_or(0))
    });
    if planned_total != Some(plan.size_bytes) {
        return Err(protocol_failure(
            "import planner returned inconsistent totals",
        ));
    }
    let planned = {
        let mut registry = state.registry.lock().await;
        registry
            .prepare_import_plan(
                &queued.task_id,
                resolving.state_version,
                &plan.files,
                &now_timestamp(),
            )
            .map_err(|error| registry_worker_failure(&error))?
    };
    state.changed.notify_waiters();
    import_crash("after_plan_persisted");
    import_crash("after_scan");

    let has_managed_objects = if *ownership == Ownership::Managed && !replace {
        state
            .registry
            .lock()
            .await
            .has_local_managed_objects(storage_root)
            .map_err(|error| registry_worker_failure(&error))?
    } else {
        false
    };

    let mut resolved_target = None;
    let mut managed_staging = None;
    let mut _managed_object_guard = None;
    let mut io_metrics = ImportIoMetrics::default();
    let (snapshot, current) = match ownership {
        Ownership::External => {
            let verifying =
                transition_required_reset(state, &queued.task_id, TaskStatus::Verifying).await?;
            import_crash("after_entering_verifying");
            let result = hash_import_task(state, verifying, source_path, plan).await?;
            io_metrics.source_bytes_read = result.0.size_bytes;
            result
        }
        Ownership::Managed => {
            if !has_managed_objects || *replace {
                let copying =
                    transition_required_reset(state, &planned.task_id, TaskStatus::Copying).await?;
                let (snapshot, current, staging) =
                    build_managed_staging(state, copying, source_path, storage_root, plan, None)
                        .await?;
                add_managed_build_metrics(&mut io_metrics, snapshot.size_bytes);
                _managed_object_guard =
                    Some(lock_managed_object(state, storage_root, &snapshot.digest).await);
                let target = resolve_import_target(
                    state,
                    name,
                    *ownership,
                    source_path,
                    storage_root,
                    &snapshot,
                )
                .await?;
                match registered_managed_object_is_reusable(
                    state,
                    &queued.task_id,
                    storage_root,
                    &snapshot,
                )
                .await?
                {
                    Some(true) => {
                        if let Some(existing) = target.existing.as_ref() {
                            ensure_model_manifest_matches(state, existing, &snapshot).await?;
                        }
                        remove_import_staging(&staging)?;
                        io_metrics.target_bytes_read = snapshot.size_bytes;
                    }
                    Some(false) if !replace => {
                        return Err(WorkerFailure {
                            code: ErrorCode::IntegrityError,
                            message: "registered managed object failed verification".to_owned(),
                            retryable: ErrorCode::IntegrityError.default_retryable(),
                            action: None,
                        });
                    }
                    Some(false) | None => managed_staging = Some(staging),
                }
                resolved_target = Some(target);
                (snapshot, current)
            } else {
                // Resolve the content identity before starting copy progress. A cache miss
                // must not reuse the completed hash pass's counters for a new copy pass.
                let (snapshot, _) =
                    hash_import_task(state, planned, source_path, plan.clone()).await?;
                let copying =
                    transition_required_reset(state, &queued.task_id, TaskStatus::Copying).await?;
                io_metrics.source_bytes_read = snapshot.size_bytes;
                import_crash("after_hash_before_manifest_seal");
                _managed_object_guard =
                    Some(lock_managed_object(state, storage_root, &snapshot.digest).await);
                let target = resolve_import_target(
                    state,
                    name,
                    *ownership,
                    source_path,
                    storage_root,
                    &snapshot,
                )
                .await?;
                match registered_managed_object_is_reusable(
                    state,
                    &queued.task_id,
                    storage_root,
                    &snapshot,
                )
                .await?
                {
                    Some(true) => {
                        if let Some(existing) = target.existing.as_ref() {
                            ensure_model_manifest_matches(state, existing, &snapshot).await?;
                        }
                        let staging = import_staging_path(storage_root, &queued.task_id);
                        remove_import_staging(&staging)?;
                        import_crash("after_fast_path_staging_cleanup");
                        let verifying = transition_required_reset(
                            state,
                            &queued.task_id,
                            TaskStatus::Verifying,
                        )
                        .await?;
                        import_crash("after_entering_verifying");
                        resolved_target = Some(target);
                        (snapshot, verifying)
                    }
                    None => {
                        let (copied, current, staging) = build_managed_staging(
                            state,
                            copying,
                            source_path,
                            storage_root,
                            plan,
                            Some(&snapshot),
                        )
                        .await?;
                        add_managed_build_metrics(&mut io_metrics, copied.size_bytes);
                        managed_staging = Some(staging);
                        resolved_target = Some(target);
                        (copied, current)
                    }
                    Some(false) => {
                        return Err(WorkerFailure {
                            code: ErrorCode::IntegrityError,
                            message: "registered managed object failed verification".to_owned(),
                            retryable: ErrorCode::IntegrityError.default_retryable(),
                            action: None,
                        });
                    }
                }
            }
        }
    };
    import_crash("after_hash_before_manifest_seal");
    if *ownership == Ownership::External {
        import_crash("after_verify");
    }

    let current = {
        let mut registry = state.registry.lock().await;
        registry
            .seal_import_manifest(
                &queued.task_id,
                current.state_version,
                &snapshot.files,
                &now_timestamp(),
            )
            .map_err(|error| registry_worker_failure(&error))?
    };
    state.changed.notify_waiters();
    import_crash("after_manifest_seal");
    import_crash("after_final_progress_before_completion");

    let target = match resolved_target {
        Some(target) => target,
        None => {
            resolve_import_target(
                state,
                name,
                *ownership,
                source_path,
                storage_root,
                &snapshot,
            )
            .await?
        }
    };

    let mut commit = None;
    if let Some(staging) = managed_staging.as_ref() {
        let handle = v1_commit::prepare_and_swap(
            storage_root.as_path(),
            &queued.task_id,
            &target.model_id,
            staging,
            target.final_path.as_path(),
        )
        .map_err(|error| commit_failure(&error))?;
        commit = Some(handle);
    }

    let model = NewModel {
        model_id: target.model_id,
        identity: target.identity,
        final_path: target.final_path,
        label: label.clone(),
        state: ModelState::Ready,
        created_at: now_timestamp(),
    };
    v1_commit::inject_crash("before_db_commit");
    let completion = {
        let mut registry = state.registry.lock().await;
        registry.complete_import_snapshot_guarded(
            &queued.task_id,
            current.state_version,
            &model,
            target.guard.as_ref(),
            &now_timestamp(),
        )
    };
    if let Err(error) = completion {
        if let Some(handle) = commit {
            handle
                .rollback()
                .map_err(|rollback| commit_failure(&rollback))?;
        }
        return Err(registry_worker_failure(&error));
    }
    v1_commit::inject_crash("after_db_commit");
    if let Some(handle) = commit {
        handle.finish().map_err(|error| commit_failure(&error))?;
    }
    record_import_io_metrics(&queued.task_id, &io_metrics)?;
    state.changed.notify_waiters();
    Ok(())
}

struct ResolvedImportTarget {
    existing: Option<ModelRecord>,
    guard: Option<ExistingModelGuard>,
    identity: ModelIdentity,
    model_id: ModelId,
    final_path: CanonicalPath,
}

fn add_managed_build_metrics(metrics: &mut ImportIoMetrics, size_bytes: u64) {
    metrics.source_bytes_read = metrics.source_bytes_read.saturating_add(size_bytes);
    metrics.staging_bytes_written = metrics.staging_bytes_written.saturating_add(size_bytes);
    metrics.staging_bytes_read = metrics.staging_bytes_read.saturating_add(size_bytes);
}

fn record_import_io_metrics(
    task_id: &TaskId,
    metrics: &ImportIoMetrics,
) -> Result<(), WorkerFailure> {
    let Some(path) = env::var_os("MODELSHIP_V1_IMPORT_METRICS_PATH").map(PathBuf::from) else {
        return Ok(());
    };
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&path)
        .map_err(|error| io_worker_failure(&path, &error))?;
    let record = serde_json::json!({
        "task_id": task_id.as_str(),
        "source_bytes_read": metrics.source_bytes_read,
        "staging_bytes_read": metrics.staging_bytes_read,
        "target_bytes_read": metrics.target_bytes_read,
        "staging_bytes_written": metrics.staging_bytes_written,
    });
    serde_json::to_writer(&mut file, &record)
        .map_err(|error| protocol_failure(format!("cannot encode import I/O metrics: {error}")))?;
    file.write_all(b"\n")
        .map_err(|error| io_worker_failure(&path, &error))?;
    file.sync_data()
        .map_err(|error| io_worker_failure(&path, &error))
}

async fn resolve_import_target(
    state: &Arc<State>,
    name: &LocalModelName,
    ownership: Ownership,
    source_path: &CanonicalPath,
    storage_root: &CanonicalPath,
    snapshot: &HashedSnapshot,
) -> Result<ResolvedImportTarget, WorkerFailure> {
    let requested_identity = match ownership {
        Ownership::External => ModelIdentity::LocalExternal {
            name: name.clone(),
            content_digest: snapshot.digest.clone(),
            source_path: source_path.clone(),
        },
        Ownership::Managed => ModelIdentity::LocalManaged {
            name: name.clone(),
            content_digest: snapshot.digest.clone(),
            storage_root: storage_root.clone(),
        },
    };
    let (existing, managed_object) = {
        let registry = state.registry.lock().await;
        let existing = registry
            .model_by_identity(&requested_identity)
            .map_err(|error| registry_worker_failure(&error))?;
        let object = if ownership == Ownership::Managed {
            registry
                .local_managed_object(storage_root, &snapshot.digest)
                .map_err(|error| registry_worker_failure(&error))?
        } else {
            None
        };
        (existing, object)
    };
    if let Some(existing) = &existing
        && (existing.superseded_at.is_some() || existing.state != ModelState::Ready)
    {
        return Err(WorkerFailure {
            code: ErrorCode::StateConflict,
            message: format!(
                "local snapshot identity belongs to unavailable model {}",
                existing.model_id
            ),
            retryable: false,
            action: None,
        });
    }
    let identity = existing
        .as_ref()
        .map(|model| local_identity_from_record(model, &snapshot.digest))
        .transpose()?
        .unwrap_or(requested_identity);
    let model_id = existing
        .as_ref()
        .map_or_else(ModelId::new, |model| model.model_id.clone());
    let final_path = match ownership {
        Ownership::External => source_path.clone(),
        Ownership::Managed => {
            if let (Some(model), Some(object)) = (&existing, &managed_object)
                && model.final_path != object.final_path
            {
                return Err(protocol_failure(
                    "managed model and physical object paths disagree",
                ));
            }
            existing
                .as_ref()
                .map(|model| model.final_path.clone())
                .or_else(|| managed_object.map(|object| object.final_path))
                .map_or_else(
                    || managed_import_final_path(storage_root, &snapshot.digest),
                    Ok,
                )?
        }
    };
    let guard = existing.as_ref().map(ExistingModelGuard::from);
    Ok(ResolvedImportTarget {
        existing,
        guard,
        identity,
        model_id,
        final_path,
    })
}

async fn ensure_model_manifest_matches(
    state: &Arc<State>,
    existing: &ModelRecord,
    snapshot: &HashedSnapshot,
) -> Result<(), WorkerFailure> {
    let manifest = state
        .registry
        .lock()
        .await
        .model_files(&existing.model_id)
        .map_err(|error| registry_worker_failure(&error))?;
    if manifest == snapshot.files {
        Ok(())
    } else {
        Err(WorkerFailure {
            code: ErrorCode::IntegrityError,
            message: format!(
                "registered manifest for model {} differs from its content identity",
                existing.model_id
            ),
            retryable: ErrorCode::IntegrityError.default_retryable(),
            action: None,
        })
    }
}

async fn registered_managed_object_is_reusable(
    state: &Arc<State>,
    task_id: &TaskId,
    storage_root: &CanonicalPath,
    snapshot: &HashedSnapshot,
) -> Result<Option<bool>, WorkerFailure> {
    let object = {
        let registry = state.registry.lock().await;
        registry
            .local_managed_object(storage_root, &snapshot.digest)
            .map_err(|error| registry_worker_failure(&error))?
    };
    let Some(object) = object else {
        return Ok(None);
    };
    let manifest = {
        let registry = state.registry.lock().await;
        registry
            .model_files(&object.manifest_model_id)
            .map_err(|error| registry_worker_failure(&error))?
    };
    if manifest != snapshot.files {
        return Err(WorkerFailure {
            code: ErrorCode::IntegrityError,
            message: "managed object manifest disagrees with its content digest".to_owned(),
            retryable: ErrorCode::IntegrityError.default_retryable(),
            action: None,
        });
    }
    snapshot_valid_import_task(state, task_id, object.final_path.as_path(), &manifest)
        .await
        .map(Some)
}

async fn build_managed_staging(
    state: &Arc<State>,
    copying: TaskRecord,
    source_path: &CanonicalPath,
    storage_root: &CanonicalPath,
    plan: ImportPlan,
    expected: Option<&HashedSnapshot>,
) -> Result<(HashedSnapshot, TaskRecord, PathBuf), WorkerFailure> {
    let staging = import_staging_path(storage_root, &copying.task_id);
    reset_import_staging(&staging)?;
    let (snapshot, copying) =
        match copy_hash_import_task(state, copying, source_path, &staging, plan).await {
            Ok(result) => result,
            Err(error) => {
                let _ = remove_import_staging(&staging);
                return Err(error);
            }
        };
    if expected.is_some_and(|expected| expected != &snapshot) {
        let _ = remove_import_staging(&staging);
        return Err(import_worker_failure(&ImportError::SourceChanged(
            source_path.as_path().to_path_buf(),
        )));
    }
    if let Err(error) = inject_import_fault(&staging, &snapshot.files) {
        let _ = remove_import_staging(&staging);
        return Err(error);
    }
    import_crash("after_copy");
    let verifying =
        transition_required_reset(state, &copying.task_id, TaskStatus::Verifying).await?;
    import_crash("after_entering_verifying");
    let verified = match verify_snapshot_task(state, verifying, &staging, &snapshot.files).await {
        Ok(current) => current,
        Err(error) => {
            let _ = remove_import_staging(&staging);
            return Err(error);
        }
    };
    import_crash("after_verify");
    Ok((snapshot, verified, staging))
}

async fn snapshot_valid_import_task(
    state: &Arc<State>,
    task_id: &TaskId,
    path: &Path,
    files: &[ManifestFile],
) -> Result<bool, WorkerFailure> {
    let canceled = Arc::new(AtomicBool::new(false));
    let worker_canceled = Arc::clone(&canceled);
    let path = path.to_path_buf();
    let files = files.to_vec();
    let mut verifier = tokio::task::spawn_blocking(move || {
        v1_commit::verify_snapshot_cancellable(
            &path,
            &files,
            |_| {},
            || worker_canceled.load(Ordering::Relaxed),
        )
    });
    tokio::select! {
        result = &mut verifier => match result {
            Ok(Ok(())) => Ok(true),
            Ok(Err(CommitError::Canceled)) => Err(WorkerFailure {
                code: ErrorCode::StateConflict,
                message: format!("task {task_id} stopped during snapshot validation"),
                retryable: false,
                action: None,
            }),
            Ok(Err(_)) => Ok(false),
            Err(error) => Err(crashed_failure(format!(
                "snapshot validator stopped unexpectedly: {error}"
            ))),
        },
        stopped = wait_for_task_stop(state, task_id) => {
            canceled.store(true, Ordering::Relaxed);
            let _ = verifier.await;
            let status = stopped?;
            Err(WorkerFailure {
                code: ErrorCode::StateConflict,
                message: format!("task {task_id} stopped during snapshot validation: {status}"),
                retryable: false,
                action: None,
            })
        }
    }
}

async fn plan_import_task(
    state: &Arc<State>,
    task_id: &TaskId,
    source_path: &CanonicalPath,
) -> Result<ImportPlan, WorkerFailure> {
    let canceled = Arc::new(AtomicBool::new(false));
    let worker_canceled = Arc::clone(&canceled);
    let source = source_path.as_path().to_path_buf();
    let mut planner = tokio::task::spawn_blocking(move || {
        v1_import::plan(&source, || worker_canceled.load(Ordering::Relaxed))
    });
    tokio::select! {
        result = &mut planner => result
            .map_err(|error| crashed_failure(format!("import planner stopped unexpectedly: {error}")))?
            .map_err(|error| import_worker_failure(&error)),
        stopped = wait_for_task_stop(state, task_id) => {
            canceled.store(true, Ordering::Relaxed);
            let _ = planner.await;
            let status = stopped?;
            Err(WorkerFailure {
                code: ErrorCode::StateConflict,
                message: format!("task {task_id} stopped during import planning: {status}"),
                retryable: false,
                action: None,
            })
        }
    }
}

async fn hash_import_task(
    state: &Arc<State>,
    current: TaskRecord,
    source_path: &CanonicalPath,
    plan: ImportPlan,
) -> Result<(HashedSnapshot, TaskRecord), WorkerFailure> {
    let source = source_path.as_path().to_path_buf();
    let task_id = current.task_id.clone();
    run_progress_worker(
        state,
        current,
        "import hasher",
        move |canceled, progress| {
            v1_import::hash_plan(
                &source,
                &plan,
                || canceled.load(Ordering::Relaxed),
                |item| {
                    if item.bytes_processed > 0 {
                        import_crash("during_source_hash");
                    }
                    progress.send_replace(Some(import_verification_progress(item)));
                },
            )
            .map_err(|error| import_worker_failure(&error))
        },
    )
    .await
    .map_err(|mut error| {
        if error.code == ErrorCode::StateConflict {
            error.message = format!("task {task_id} stopped during import hashing");
        }
        error
    })
}

async fn copy_hash_import_task(
    state: &Arc<State>,
    current: TaskRecord,
    source_path: &CanonicalPath,
    staging: &Path,
    plan: ImportPlan,
) -> Result<(HashedSnapshot, TaskRecord), WorkerFailure> {
    let source = source_path.as_path().to_path_buf();
    let destination = staging.to_path_buf();
    run_progress_worker(
        state,
        current,
        "import copier",
        move |canceled, progress| {
            v1_import::copy_and_hash_plan(
                &source,
                &destination,
                &plan,
                || canceled.load(Ordering::Relaxed),
                |item| {
                    if item.bytes_processed > 0 {
                        import_crash("during_source_copy");
                    }
                    progress.send_replace(Some(import_verification_progress(item)));
                },
            )
            .map_err(|error| import_worker_failure(&error))
        },
    )
    .await
}

async fn verify_snapshot_task(
    state: &Arc<State>,
    current: TaskRecord,
    path: &Path,
    files: &[ManifestFile],
) -> Result<TaskRecord, WorkerFailure> {
    let path = path.to_path_buf();
    let files = files.to_vec();
    let ((), current) = run_progress_worker(
        state,
        current,
        "snapshot verifier",
        move |canceled, progress| {
            v1_commit::verify_snapshot_cancellable(
                &path,
                &files,
                |item| {
                    if item.bytes_verified > 0 {
                        import_crash("during_verification");
                    }
                    progress.send_replace(Some(item));
                },
                || canceled.load(Ordering::Relaxed),
            )
            .map_err(|error| commit_failure(&error))
        },
    )
    .await?;
    Ok(current)
}

fn import_verification_progress(item: ImportProgress) -> v1_commit::VerificationProgress {
    v1_commit::VerificationProgress {
        bytes_total: item.bytes_total,
        bytes_verified: item.bytes_processed,
        files_total: item.files_total,
        files_verified: item.files_processed,
        current_file: item.current_file,
    }
}

async fn run_progress_worker<T, F>(
    state: &Arc<State>,
    mut current: TaskRecord,
    operation_name: &'static str,
    operation: F,
) -> Result<(T, TaskRecord), WorkerFailure>
where
    T: Send + 'static,
    F: FnOnce(
            Arc<AtomicBool>,
            watch::Sender<Option<v1_commit::VerificationProgress>>,
        ) -> Result<T, WorkerFailure>
        + Send
        + 'static,
{
    let canceled = Arc::new(AtomicBool::new(false));
    let worker_canceled = Arc::clone(&canceled);
    let (progress_tx, mut progress_rx) = watch::channel(None);
    let mut worker = tokio::task::spawn_blocking(move || operation(worker_canceled, progress_tx));
    let task_id = current.task_id.clone();
    let stopped = wait_for_task_stop(state, &task_id);
    tokio::pin!(stopped);
    let started = Instant::now();
    let mut ticker = interval(Duration::from_millis(500));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker.tick().await;
    let mut progress_open = true;
    let mut last_persisted = None;

    loop {
        tokio::select! {
            result = &mut worker => {
                let value = result
                    .map_err(|error| crashed_failure(format!("{operation_name} stopped unexpectedly: {error}")))??;
                let final_progress = progress_rx.borrow().clone();
                if let Some(progress) = final_progress {
                    current = match persist_worker_progress(state, &current, &progress, started).await {
                        Ok(value) => value,
                        Err(error) => {
                            canceled.store(true, Ordering::Relaxed);
                            return Err(error);
                        }
                    };
                }
                return Ok((value, current));
            }
            changed = progress_rx.changed(), if progress_open => {
                if changed.is_err() {
                    progress_open = false;
                }
            }
            _ = ticker.tick() => {
                let latest = progress_rx.borrow().clone();
                if latest.is_some() && latest != last_persisted {
                    let persisted = persist_worker_progress(
                        state,
                        &current,
                        latest.as_ref().expect("checked progress"),
                        started,
                    ).await;
                    current = match persisted {
                        Ok(value) => value,
                        Err(error) => {
                            canceled.store(true, Ordering::Relaxed);
                            let _ = worker.await;
                            return Err(error);
                        }
                    };
                    last_persisted = latest;
                }
            }
            status = &mut stopped => {
                canceled.store(true, Ordering::Relaxed);
                let _ = worker.await;
                let status = status?;
                return Err(WorkerFailure {
                    code: ErrorCode::StateConflict,
                    message: format!("task {task_id} stopped during {operation_name}: {status}"),
                    retryable: false,
                    action: None,
                });
            }
        }
    }
}

async fn persist_worker_progress(
    state: &Arc<State>,
    current: &TaskRecord,
    progress: &v1_commit::VerificationProgress,
    started: Instant,
) -> Result<TaskRecord, WorkerFailure> {
    let elapsed_millis = started.elapsed().as_millis();
    let speed = (elapsed_millis > 0 && progress.bytes_verified > 0)
        .then(|| {
            u64::try_from(
                u128::from(progress.bytes_verified).saturating_mul(1_000) / elapsed_millis,
            )
            .unwrap_or(u64::MAX)
        })
        .filter(|speed| *speed > 0);
    let eta = speed.and_then(|speed| {
        progress
            .bytes_total
            .saturating_sub(progress.bytes_verified)
            .checked_div(speed)
    });
    persist_progress(
        state,
        current,
        Some(progress.bytes_total),
        progress.bytes_verified,
        Some(progress.files_total as u64),
        progress.files_verified as u64,
        progress.current_file.clone(),
        speed,
        eta,
        Vec::new(),
    )
    .await
}

async fn snapshot_valid_blocking(path: PathBuf, files: Vec<ManifestFile>) -> bool {
    tokio::task::spawn_blocking(move || v1_commit::verify_snapshot(&path, &files, |_| {}).is_ok())
        .await
        .unwrap_or(false)
}

async fn execute_fake_task(state: &Arc<State>, task: TaskRecord) {
    let input = {
        let registry = state.registry.lock().await;
        match registry.task_input(&task.task_id) {
            Ok(input) => input,
            Err(error) => {
                let _ = append_log(&state.paths.log, &format!("fake task input error: {error}"));
                return;
            }
        }
    };
    let sequence: &[TaskStatus] = match input {
        TaskInput::Pull { .. } => &[TaskStatus::Verifying],
        TaskInput::Import { .. }
        | TaskInput::ModelshipPull(..)
        | TaskInput::ModelshipPush(..)
        | TaskInput::ModelshipReceive(..) => return,
    };
    if task.status != TaskStatus::Downloading {
        return;
    }
    for status in sequence {
        sleep(state.fake_step).await;
        if !transition_current(state, &task.task_id, *status).await {
            return;
        }
    }
    sleep(state.fake_step).await;
    let _ = transition_current(state, &task.task_id, TaskStatus::Completed).await;
}

async fn transition_current(state: &Arc<State>, task_id: &TaskId, next: TaskStatus) -> bool {
    let result = {
        let mut registry = state.registry.lock().await;
        let task = match registry.task(task_id) {
            Ok(task) if task.status.is_active() => task,
            Ok(_) | Err(_) => return false,
        };
        registry.transition_task(
            task_id,
            &TaskTransition {
                expected_status: task.status,
                expected_version: task.state_version,
                next_status: next,
                changed_at: now_timestamp(),
                error_code: None,
                error_message: None,
                error_retryable: None,
                error_action: None,
            },
        )
    };
    match result {
        Ok(task) => {
            let mut registry = state.registry.lock().await;
            if task.status.is_active() {
                let _ =
                    registry.heartbeat_task(&task.task_id, task.state_version, &now_timestamp());
            }
            drop(registry);
            state.changed.notify_waiters();
            true
        }
        Err(RegistryError::StateConflict(_)) => false,
        Err(error) => {
            let _ = append_log(&state.paths.log, &format!("fake transition error: {error}"));
            false
        }
    }
}

fn query_resolver(registry: &Registry, query: &TargetQuery) -> Result<TargetResolver, CliError> {
    query
        .validate()
        .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))?;
    let rows = registry
        .target_query_resolution_rows(query)
        .map_err(registry_error)?;
    Ok(resolver_from_rows(rows))
}

fn remove_group_resolver(
    registry: &Registry,
    query: &TargetQuery,
) -> Result<TargetResolver, CliError> {
    query
        .validate()
        .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))?;
    let rows = registry
        .remove_group_resolution_rows(query)
        .map_err(registry_error)?;
    Ok(resolver_from_rows(rows))
}

fn resolver_from_rows(rows: modelship_core::v1::registry::TargetResolutionRows) -> TargetResolver {
    let mut task_records = Vec::with_capacity(rows.tasks.len());
    let mut inputs = BTreeMap::new();
    for (task, input) in rows.tasks {
        inputs.insert(task.task_id.clone(), input);
        task_records.push(task);
    }
    TargetResolver::new(rows.models, task_records, inputs)
}

fn latest_task_for_model(registry: &Registry, model: &ModelRecord) -> Result<TaskRecord, CliError> {
    model
        .latest_task_id
        .as_ref()
        .ok_or_else(|| cli_error(ErrorCode::InternalError, "model has no latest task"))
        .and_then(|task_id| registry.task(task_id).map_err(registry_error))
}

fn latest_ready_task_for_model(
    registry: &Registry,
    model: &ModelRecord,
) -> Result<TaskRecord, CliError> {
    let tasks = registry.tasks().map_err(registry_error)?;
    tasks
        .into_iter()
        .filter(|task| {
            task.model_id.as_ref() == Some(&model.model_id) && task.status == TaskStatus::Completed
        })
        .max_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.task_id.cmp(&right.task_id))
        })
        .ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                "model has no completed snapshot task",
            )
        })
}

#[cfg(test)]
fn latest_task_from_slice<'a>(
    tasks: &'a [TaskRecord],
    model: &ModelRecord,
) -> Option<&'a TaskRecord> {
    model
        .latest_task_id
        .as_ref()
        .and_then(|task_id| tasks.iter().find(|task| &task.task_id == task_id))
}

fn task_submitted_document(
    task: &TaskRecord,
    input: &TaskInput,
    background: bool,
) -> OutputDocument {
    OutputDocument::TaskSubmitted(TaskSubmittedEnvelope {
        schema_version: SchemaVersion::V2,
        kind: TaskSubmittedKind::Value,
        data: TaskSubmittedData {
            task: task_summary(task, input),
            background,
            watch: format!("modelship task --task-id {} --watch", task.task_id),
            cancel: format!("modelship task --task-id {} --cancel", task.task_id),
        },
    })
}

fn task_action_result(task: &TaskRecord, input: &TaskInput, changed: bool) -> IpcResult {
    IpcResult::Document(Box::new(OutputDocument::TaskAction(TaskActionEnvelope {
        schema_version: SchemaVersion::V2,
        kind: TaskActionKind::Value,
        data: TaskActionData {
            action: TaskAction::Cancel,
            changed,
            task: task_summary(task, input),
        },
    })))
}

fn models_removed_result(items: Vec<RemovedModel>) -> IpcResult {
    IpcResult::Document(Box::new(OutputDocument::ModelsRemoved(
        ModelsRemovedEnvelope {
            schema_version: SchemaVersion::V2,
            kind: ModelsRemovedKind::Value,
            data: ModelsRemovedData { items },
        },
    )))
}

fn newest_descendant_leaf<'a>(
    parent_task_id: &TaskId,
    tasks: &'a [TaskRecord],
) -> Option<&'a TaskRecord> {
    let mut descendants = std::collections::BTreeSet::from([parent_task_id.clone()]);
    loop {
        let before = descendants.len();
        for task in tasks {
            if task
                .parent_task_id
                .as_ref()
                .is_some_and(|parent| descendants.contains(parent))
            {
                descendants.insert(task.task_id.clone());
            }
        }
        if descendants.len() == before {
            break;
        }
    }
    tasks
        .iter()
        .filter(|task| {
            task.task_id != *parent_task_id
                && descendants.contains(&task.task_id)
                && !tasks
                    .iter()
                    .any(|candidate| candidate.parent_task_id.as_ref() == Some(&task.task_id))
        })
        .max_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.task_id.cmp(&right.task_id))
        })
}

fn task_info_document(
    task: &TaskRecord,
    input: &TaskInput,
    model: Option<&ModelRecord>,
    files: &[TaskFileProgress],
) -> OutputDocument {
    OutputDocument::TaskInfo(TaskInfoEnvelope {
        schema_version: SchemaVersion::V2,
        kind: TaskInfoKind::Value,
        data: TaskInfoData {
            task: task_detail(task, input, model, files),
        },
    })
}

fn task_document(
    task: &TaskRecord,
    input: &TaskInput,
    model: Option<&ModelRecord>,
    files: &[TaskFileProgress],
) -> OutputDocument {
    let data = TaskEventData {
        task: task_detail(task, input, model, files),
    };
    match task.status {
        TaskStatus::Completed => OutputDocument::TaskCompleted(TaskCompletedEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TaskCompletedKind::Value,
            data,
        }),
        TaskStatus::Failed => OutputDocument::TaskFailed(TaskFailedEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TaskFailedKind::Value,
            data,
        }),
        TaskStatus::Canceled => OutputDocument::TaskCanceled(TaskCanceledEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TaskCanceledKind::Value,
            data,
        }),
        _ => OutputDocument::TaskSnapshot(TaskSnapshotEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TaskSnapshotKind::Value,
            data,
        }),
    }
}

fn push_transfer_receipt_document(
    registry: &Registry,
    task: &TaskRecord,
    input: &TaskInput,
) -> Result<Option<OutputDocument>, CliError> {
    if task.kind != TaskKind::Push || task.status != TaskStatus::Completed {
        return Ok(None);
    }
    let TaskInput::ModelshipPush(details) = input else {
        return Err(cli_error(
            ErrorCode::InternalError,
            "completed push task lost its immutable input",
        ));
    };
    let context = registry
        .modelship_push_reconciliation_context(&task.task_id)
        .map_err(registry_error)?
        .ok_or_else(|| {
            cli_error(
                ErrorCode::InternalError,
                "completed push lost its frozen identity",
            )
        })?;
    let remote_task_id = task.remote_task_id.clone().ok_or_else(|| {
        cli_error(
            ErrorCode::InternalError,
            "completed push task has no destination task ID",
        )
    })?;
    let remote_model_id = task.remote_model_id.clone().ok_or_else(|| {
        cli_error(
            ErrorCode::InternalError,
            "completed push task has no destination model ID",
        )
    })?;
    let content_digest = context.content_digest;
    let committed_at = task.finished_at.clone().ok_or_else(|| {
        cli_error(
            ErrorCode::InternalError,
            "completed push task has no commit timestamp",
        )
    })?;
    Ok(Some(OutputDocument::TransferReceipt(
        TransferReceiptEnvelope {
            schema_version: SchemaVersion::V2,
            kind: TransferReceiptKind::Value,
            data: TransferReceiptData {
                operation_id: details.operation_id.clone(),
                local_task_id: task.task_id.clone(),
                destination_peer_id: details.remote_peer_id.clone(),
                remote_task_id,
                remote_model_id,
                content_digest,
                committed_at,
            },
        },
    )))
}

fn task_files_for_document(
    registry: &Registry,
    task: &TaskRecord,
) -> Result<(Vec<TaskFileProgress>, bool, Option<String>), CliError> {
    if task.remote_peer_id.is_none() {
        return registry
            .task_files(&task.task_id)
            .map(|files| (files, true, None))
            .map_err(registry_error);
    }
    let page = registry
        .task_file_page(&task.task_id, None, REMOTE_TASK_OBSERVATION_FILES)
        .map_err(registry_error)?;
    let next_cursor = page
        .has_more
        .then(|| {
            page.items
                .last()
                .map(|file| file.manifest.relative_path.clone())
        })
        .flatten();
    Ok((page.items, !page.has_more, next_cursor))
}

fn set_task_files_page(
    document: &mut OutputDocument,
    files_page_complete: bool,
    files_next_cursor: Option<String>,
) {
    if let Some(task) = document_task_detail_mut(document) {
        task.files_page_complete = files_page_complete;
        task.files_next_cursor = files_next_cursor;
    }
}

async fn apply_live_file_metrics(state: &State, task_id: &TaskId, document: &mut OutputDocument) {
    let metrics = state.live_file_metrics.lock().await.get(task_id).cloned();
    let Some(metrics) = metrics else {
        return;
    };
    merge_live_file_metrics(document, &metrics);
}

fn merge_live_file_metrics(
    document: &mut OutputDocument,
    metrics: &BTreeMap<String, FileTransferMetrics>,
) {
    let Some(task) = document_task_detail_mut(document) else {
        return;
    };
    for file in &mut task.files {
        let metric = if task.status == TaskStatus::Downloading
            && matches!(
                file.status,
                modelship_core::v1::contract::FileStatus::Downloading
                    | modelship_core::v1::contract::FileStatus::Retrying
            ) {
            metrics.get(&file.relative_path)
        } else {
            None
        };
        file.speed_bytes_per_second = metric.and_then(|value| value.speed_bytes_per_second);
        file.eta_seconds = metric.and_then(|value| value.eta_seconds);
    }
}

fn document_task_detail_mut(document: &mut OutputDocument) -> Option<&mut TaskDetail> {
    match document {
        OutputDocument::TaskInfo(envelope) => Some(&mut envelope.data.task),
        OutputDocument::TaskSnapshot(envelope) => Some(&mut envelope.data.task),
        OutputDocument::TaskCompleted(envelope) => Some(&mut envelope.data.task),
        OutputDocument::TaskFailed(envelope) => Some(&mut envelope.data.task),
        OutputDocument::TaskCanceled(envelope) => Some(&mut envelope.data.task),
        _ => None,
    }
}

#[cfg(test)]
fn model_matches_list(model: &ModelRecord, tasks: &[TaskRecord], request: &ListRequest) -> bool {
    if request.source.is_some_and(|source| model.source != source) {
        return false;
    }
    let latest_active =
        latest_task_from_slice(tasks, model).is_some_and(|task| task.status.is_active());
    let recovery_active = model.removed_at.is_some() && latest_active;
    if model.superseded_at.is_some() || (model.removed_at.is_some() && !recovery_active) {
        return false;
    }
    let state_matches = match request.state {
        ModelListState::Ready => model.state == ModelState::Ready && model.removed_at.is_none(),
        ModelListState::Pending => {
            latest_active && !(model.state == ModelState::Ready && model.removed_at.is_none())
        }
        ModelListState::Missing => {
            model.state == ModelState::Failed && model.removed_at.is_none() && !latest_active
        }
        ModelListState::All => true,
    };
    if !state_matches {
        return false;
    }
    match &request.query {
        None => true,
        Some(query) => {
            matching_models(std::slice::from_ref(model), query).len() == 1
                || (query.mode == TargetQueryMode::Universal
                    && query.raw.as_deref().is_some_and(|raw| {
                        raw.parse::<modelship_core::v1::domain::TaskIdSelector>()
                            .ok()
                            .is_some_and(|selector| {
                                model.latest_task_id.as_ref().is_some_and(|task_id| {
                                    task_id.as_str().starts_with(selector.as_str())
                                })
                            })
                    }))
        }
    }
}

#[cfg(test)]
fn unbound_import_matches_list(
    task: &TaskRecord,
    input: &TaskInput,
    request: &ListRequest,
) -> bool {
    let TaskInput::Import { name, .. } = input else {
        return false;
    };
    if task.model_id.is_some()
        || !task.status.is_active()
        || !matches!(request.state, ModelListState::Pending | ModelListState::All)
        || request
            .source
            .is_some_and(|source| source != ModelSource::Local)
    {
        return false;
    }
    match &request.query {
        None => true,
        Some(query) => {
            let raw = query.raw.as_deref().unwrap_or_default();
            let normalized = query
                .normalized_name
                .clone()
                .unwrap_or_else(|| nfkc_casefold(raw));
            query
                .source_filter
                .is_none_or(|source| source == ModelSource::Local)
                && ((if query.mode == TargetQueryMode::Universal {
                    name.normalized().contains(&normalized)
                } else {
                    name.normalized() == normalized
                }) || (query.mode == TargetQueryMode::Universal
                    && raw
                        .parse::<modelship_core::v1::domain::TaskIdSelector>()
                        .is_ok_and(|selector| {
                            task.task_id.as_str().starts_with(selector.as_str())
                        })))
        }
    }
}

fn model_list_group(state: ModelAvailability) -> u8 {
    match state {
        ModelAvailability::Pending => 0,
        ModelAvailability::Missing => 1,
        ModelAvailability::Ready => 2,
    }
}

#[allow(clippy::too_many_lines)]
fn build_remove_plan(
    registry: &Registry,
    query: &TargetQuery,
    all_revisions: bool,
) -> Result<(Vec<RemovePlanItem>, String), CliError> {
    query
        .validate()
        .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))?;
    let mut models = if all_revisions {
        if query.mode != TargetQueryMode::NameFilter || query.source_filter.is_none() {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                "all-revisions remove plan requires one explicit source group",
            ));
        }
        let eligible = registry
            .models()
            .map_err(registry_error)?
            .into_iter()
            .filter(|model| model.state == ModelState::Ready && model.superseded_at.is_none())
            .collect::<Vec<_>>();
        matching_models(&eligible, query)
    } else {
        let Some(selector) = query
            .model_id
            .as_ref()
            .filter(|_| query.mode == TargetQueryMode::ModelIdFilter)
        else {
            return Err(cli_error(
                ErrorCode::InvalidArgument,
                "single-model remove plan requires a model ID selector",
            ));
        };
        let allow_removed = selector.is_exact();
        registry
            .target_query_resolution_rows(query)
            .map_err(registry_error)?
            .models
            .into_iter()
            .filter(|model| {
                model.state == ModelState::Ready
                    && model.superseded_at.is_none()
                    && (allow_removed || model.removed_at.is_none())
            })
            .collect()
    };
    if models.is_empty() {
        return Err(cli_error(
            ErrorCode::ModelNotFound,
            "target did not match a removable model registration",
        ));
    }
    models.sort_by(|left, right| {
        left.created_at
            .cmp(&right.created_at)
            .then_with(|| left.model_id.cmp(&right.model_id))
    });
    if models.len() > MAX_CANDIDATES {
        let mut error = cli_error(
            ErrorCode::TargetAmbiguous,
            "remove plan exceeds the safe candidate limit",
        );
        error
            .details
            .insert("candidate_count".to_owned(), json!(models.len()));
        error
            .details
            .insert("candidate_limit".to_owned(), json!(MAX_CANDIDATES));
        return Err(error);
    }
    if !all_revisions && models.len() > 1 {
        let candidate_ids = models
            .iter()
            .map(|model| model.model_id.to_string())
            .collect::<Vec<_>>();
        let mut error = cli_error(
            ErrorCode::TargetAmbiguous,
            "model ID selector matched more than one removable registration",
        );
        error
            .details
            .insert("selector".to_owned(), json!(query.selector_text()));
        error
            .details
            .insert("candidate_count".to_owned(), json!(candidate_ids.len()));
        error
            .details
            .insert("candidate_ids".to_owned(), json!(&candidate_ids));
        error.details.insert(
            "alternative_actions".to_owned(),
            json!(
                candidate_ids
                    .iter()
                    .map(|model_id| format!("modelship remove --model-id {model_id}"))
                    .collect::<Vec<_>>()
            ),
        );
        return Err(error);
    }
    let candidates = models
        .iter()
        .map(|model| RemovalCandidate {
            model_id: model.model_id.clone(),
            expected_version: model.state_version,
        })
        .collect::<Vec<_>>();
    registry
        .validate_removal_candidates(&candidates)
        .map_err(remove_registry_error)?;
    let digest = remove_plan_digest(query, all_revisions, &candidates)?;
    let items = models
        .into_iter()
        .map(|model| -> Result<RemovePlanItem, CliError> {
            let requested_revision =
                remove_requested_revision(registry, model.latest_task_id.as_ref())?;
            Ok(RemovePlanItem {
                model_id: model.model_id,
                expected_state_version: model.state_version,
                name: match (&model.namespace, &model.repository) {
                    (Some(namespace), Some(repository)) => {
                        format!("{namespace}/{repository}")
                    }
                    _ => model.display_name,
                },
                source: model.source,
                requested_revision,
                resolved_revision: model.resolved_revision,
                state: if model.removed_at.is_some() {
                    CandidateState::Removed
                } else {
                    CandidateState::Ready
                },
                storage_root: model.canonical_storage_root,
                path_existed: fs::symlink_metadata(model.final_path.as_path()).is_ok(),
                retained_path: model.final_path,
                size_bytes: model.size_bytes,
                created_at: model.created_at,
                updated_at: model.updated_at,
                changed: model.removed_at.is_none(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((items, digest))
}

fn remove_requested_revision(
    registry: &Registry,
    latest_task_id: Option<&TaskId>,
) -> Result<Option<String>, CliError> {
    latest_task_id
        .map(|task_id| registry.task_input(task_id).map_err(registry_error))
        .transpose()
        .map(|input| {
            input.and_then(|input| match input {
                TaskInput::Pull { model, .. } => model.revision,
                TaskInput::Import { .. } | TaskInput::ModelshipPush(..) => None,
                TaskInput::ModelshipPull(details) => details
                    .expected_content_digest
                    .map(|digest| digest.to_string()),
                TaskInput::ModelshipReceive(details) => Some(details.content_digest.to_string()),
            })
        })
}

fn remove_plan_digest(
    query: &TargetQuery,
    all_revisions: bool,
    candidates: &[RemovalCandidate],
) -> Result<String, CliError> {
    let canonical_target = serde_json::to_vec(query).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode remove target: {error}"),
        )
    })?;
    let mut hasher = Sha256::new();
    update_hash_frame(&mut hasher, b"modelship-remove-plan-v4");
    update_hash_frame(&mut hasher, &canonical_target);
    update_hash_frame(&mut hasher, &[u8::from(all_revisions)]);
    for candidate in candidates {
        update_hash_frame(&mut hasher, candidate.model_id.as_str().as_bytes());
        update_hash_frame(&mut hasher, &candidate.expected_version.to_be_bytes());
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn update_hash_frame(hasher: &mut Sha256, value: &[u8]) {
    hasher.update(u64::try_from(value.len()).unwrap_or(u64::MAX).to_be_bytes());
    hasher.update(value);
}

fn matching_models(models: &[ModelRecord], query: &TargetQuery) -> Vec<ModelRecord> {
    let raw = query.raw.as_deref().unwrap_or_default();
    let normalized = query
        .normalized_name
        .clone()
        .unwrap_or_else(|| nfkc_casefold(raw));
    let model_selector = (query.mode == TargetQueryMode::Universal)
        .then(|| {
            raw.parse::<modelship_core::v1::domain::ModelIdSelector>()
                .ok()
        })
        .flatten();
    let remote_reference = (query.mode == TargetQueryMode::Universal)
        .then(|| {
            raw.parse::<modelship_core::v1::domain::RemoteModelRef>()
                .ok()
        })
        .flatten();
    models
        .iter()
        .filter(|model| {
            if query
                .source_filter
                .is_some_and(|source| source != model.source)
            {
                return false;
            }
            query
                .model_id
                .as_ref()
                .is_some_and(|selector| model.model_id.as_str().starts_with(selector.as_str()))
                || model_selector
                    .as_ref()
                    .is_some_and(|selector| model.model_id.as_str().starts_with(selector.as_str()))
                || match model.source {
                    ModelSource::Local | ModelSource::Modelship => {
                        model.normalized_name.as_deref().is_some_and(|name| {
                            if query.mode == TargetQueryMode::Universal {
                                name.contains(&normalized)
                            } else {
                                name == normalized
                            }
                        })
                    }
                    ModelSource::Huggingface | ModelSource::Modelscope => {
                        let name = format!(
                            "{}/{}",
                            model.namespace.as_deref().unwrap_or_default(),
                            model.repository.as_deref().unwrap_or_default()
                        );
                        if query.mode == TargetQueryMode::Universal {
                            nfkc_casefold(&name).contains(&normalized)
                        } else {
                            name == raw
                        }
                    }
                }
                || remote_reference.as_ref().is_some_and(|reference| {
                    reference
                        .source
                        .is_none_or(|source| model.source == ModelSource::from(source))
                        && model.namespace.as_deref() == Some(reference.namespace.as_str())
                        && model.repository.as_deref() == Some(reference.repository.as_str())
                        && reference
                            .revision
                            .as_ref()
                            .is_none_or(|revision| revision == &model.resolved_revision)
                })
        })
        .cloned()
        .collect()
}

fn validate_model_list_query(request: &ListRequest) -> Result<(), CliError> {
    let Some(query) = &request.query else {
        return Ok(());
    };
    query
        .validate()
        .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))?;
    if !matches!(
        query.mode,
        TargetQueryMode::Universal | TargetQueryMode::NameFilter
    ) {
        return Err(cli_error(
            ErrorCode::IpcProtocolError,
            "models.list only accepts universal or name-filter queries",
        ));
    }
    if request.source != query.source_filter {
        return Err(cli_error(
            ErrorCode::IpcProtocolError,
            "models.list source and query source_filter must be identical",
        ));
    }
    Ok(())
}

fn validate_task_list_query(request: &TaskListRequest) -> Result<(), CliError> {
    request.query.as_ref().map_or(Ok(()), |query| {
        query
            .validate()
            .map_err(|error| cli_error(ErrorCode::IpcProtocolError, error.to_string()))
    })
}

fn target_query_search_key(query: &TargetQuery) -> String {
    match query.mode {
        TargetQueryMode::Universal => nfkc_casefold(query.raw.as_deref().unwrap_or_default()),
        TargetQueryMode::NameFilter => query.normalized_name.clone().unwrap_or_default(),
        TargetQueryMode::ModelIdFilter | TargetQueryMode::TaskIdFilter => {
            query.selector_text().to_owned()
        }
    }
}

fn cursor_filter<T>(request: &T, clear: impl FnOnce(&mut T)) -> Result<String, CliError>
where
    T: Clone + Serialize,
{
    let mut filter = request.clone();
    clear(&mut filter);
    serde_json::to_string(&filter).map_err(|error| {
        cli_error(
            ErrorCode::InternalError,
            format!("cannot encode cursor filter: {error}"),
        )
    })
}

fn decode_position(
    cursor: Option<&str>,
    method: &str,
    filter: &str,
) -> Result<Option<CursorPosition>, CliError> {
    cursor
        .map(|cursor| decode_bound_cursor(cursor, method, filter))
        .transpose()
}

fn validate_page_limit(limit: Option<u16>, method: &str) -> Result<(), CliError> {
    if limit.is_some_and(|limit| limit == 0 || limit > MAX_PAGE_SIZE) {
        return Err(cli_error(
            ErrorCode::InvalidArgument,
            format!("{method} limit must be between 1 and {MAX_PAGE_SIZE}"),
        ));
    }
    Ok(())
}

fn model_registry_position(
    position: &CursorPosition,
    state: ModelListState,
) -> Result<RegistryListPosition, CliError> {
    let group = position
        .group
        .parse::<u8>()
        .ok()
        .filter(|group| match state {
            ModelListState::Pending => *group == 0,
            ModelListState::Missing => *group == 1,
            ModelListState::Ready => *group == 2,
            ModelListState::All => *group <= 2,
        })
        .ok_or_else(|| cli_error(ErrorCode::InvalidCursor, "invalid model cursor group"))?;
    Ok(RegistryListPosition {
        group,
        updated_at: position.updated_at.clone(),
        identifier: position.identifier.clone(),
    })
}

fn task_registry_position(position: &CursorPosition) -> Result<RegistryListPosition, CliError> {
    if position.group != "terminal" {
        return Err(cli_error(
            ErrorCode::InvalidCursor,
            "invalid task cursor group",
        ));
    }
    Ok(RegistryListPosition {
        group: 0,
        updated_at: position.updated_at.clone(),
        identifier: position.identifier.clone(),
    })
}

fn remote_final_path(
    storage_root: &CanonicalPath,
    source: RemoteSource,
    model: &modelship_core::v1::domain::RemoteModelRef,
    revision: &str,
) -> Result<CanonicalPath, CliError> {
    canonical_or_internal(
        storage_root
            .as_path()
            .join(source.as_str())
            .join(&model.namespace)
            .join(&model.repository)
            .join(revision),
    )
}

fn infer_import_name(source_path: &CanonicalPath) -> Result<LocalModelName, CliError> {
    let value = source_path
        .as_path()
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| cli_error(ErrorCode::InvalidName, "import path has no model name"))?;
    local_model_name(value).map_err(|error| cli_error(ErrorCode::InvalidName, error.to_string()))
}

fn validate_import_storage_separation(
    source_path: &CanonicalPath,
    storage_root: &CanonicalPath,
) -> Result<(), CliError> {
    let managed_roots = [
        storage_root.as_path().join("local"),
        storage_root.as_path().join(".modelship-staging-v1"),
        storage_root.as_path().join(".modelship-journal-v1"),
    ];
    if managed_roots.iter().any(|managed| {
        managed.starts_with(source_path.as_path()) || source_path.as_path().starts_with(managed)
    }) {
        return Err(cli_error(
            ErrorCode::PathOutsideRoot,
            format!("managed import storage {storage_root} overlaps source {source_path}"),
        ));
    }
    Ok(())
}

fn managed_import_final_path(
    storage_root: &CanonicalPath,
    digest: &ContentDigest,
) -> Result<CanonicalPath, WorkerFailure> {
    CanonicalPath::new(storage_root.as_path().join("local").join(digest.as_str()))
        .map_err(|error| protocol_failure(error.to_string()))
}

fn local_identity_from_record(
    model: &ModelRecord,
    digest: &ContentDigest,
) -> Result<ModelIdentity, WorkerFailure> {
    let normalized = model
        .normalized_name
        .as_deref()
        .ok_or_else(|| protocol_failure("local model has no normalized name"))?;
    let name = LocalModelName::from_normalized_parts(&model.display_name, normalized)
        .map_err(|error| protocol_failure(error.to_string()))?;
    match model.ownership {
        Ownership::External => Ok(ModelIdentity::LocalExternal {
            name,
            content_digest: digest.clone(),
            source_path: model
                .canonical_source_path
                .clone()
                .ok_or_else(|| protocol_failure("external model has no source path"))?,
        }),
        Ownership::Managed => Ok(ModelIdentity::LocalManaged {
            name,
            content_digest: digest.clone(),
            storage_root: model
                .canonical_storage_root
                .clone()
                .ok_or_else(|| protocol_failure("managed model has no storage root"))?,
        }),
    }
}

fn import_staging_path(storage_root: &CanonicalPath, task_id: &TaskId) -> PathBuf {
    storage_root
        .as_path()
        .join(".modelship-staging-v1")
        .join(task_id.as_str())
        .join("import")
}

fn reset_import_staging(path: &Path) -> Result<(), WorkerFailure> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(WorkerFailure {
            code: ErrorCode::SymlinkNotAllowed,
            message: format!("import staging path is a symbolic link: {}", path.display()),
            retryable: false,
            action: None,
        }),
        Ok(metadata) if metadata.is_dir() => {
            fs::remove_dir_all(path).map_err(|error| io_worker_failure(path, &error))
        }
        Ok(_) => Err(WorkerFailure {
            code: ErrorCode::UnsupportedFileType,
            message: format!("import staging path is not a directory: {}", path.display()),
            retryable: false,
            action: None,
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_worker_failure(path, &error)),
    }
}

fn remove_import_staging(path: &Path) -> Result<(), WorkerFailure> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {
            fs::remove_dir_all(path).map_err(|error| io_worker_failure(path, &error))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_worker_failure(path, &error)),
    }
}

fn import_cli_error(error: &ImportError, batch: bool) -> CliError {
    let underlying = error.code();
    let mut value = cli_error(
        if batch {
            ErrorCode::ImportBatchInvalid
        } else {
            underlying
        },
        error.to_string(),
    );
    if batch {
        value.details.insert(
            "cause_code".to_owned(),
            Value::String(underlying.as_str().to_owned()),
        );
    }
    value
}

fn import_batch_cli_error(mut error: CliError, batch: bool) -> CliError {
    if !batch || error.code == ErrorCode::ImportBatchInvalid {
        return error;
    }
    let underlying = error.code;
    error.code = ErrorCode::ImportBatchInvalid;
    error.retryable = ErrorCode::ImportBatchInvalid.default_retryable();
    error.details.insert(
        "cause_code".to_owned(),
        Value::String(underlying.as_str().to_owned()),
    );
    error
}

fn import_worker_failure(error: &ImportError) -> WorkerFailure {
    let code = error.code();
    WorkerFailure {
        code,
        message: error.to_string(),
        retryable: code.default_retryable(),
        action: (code == ErrorCode::SourceChanged)
            .then(|| "Retry after the local directory stops changing.".to_owned()),
    }
}

fn registry_worker_failure(error: &RegistryError) -> WorkerFailure {
    let code = error.code();
    WorkerFailure {
        code,
        message: error.to_string(),
        retryable: code.default_retryable(),
        action: (code == ErrorCode::LocalContentChanged)
            .then(|| "Retry the import with --replace to register the changed content.".to_owned()),
    }
}

fn cli_worker_failure(error: CliError) -> WorkerFailure {
    WorkerFailure {
        code: error.code,
        message: error.message,
        retryable: error.retryable,
        action: error.action,
    }
}

fn import_crash(point: &str) {
    if env::var("MODELSHIP_V1_IMPORT_CRASH_POINT").as_deref() == Ok(point) {
        std::process::exit(87);
    }
}

fn inject_import_fault(path: &Path, files: &[ManifestFile]) -> Result<(), WorkerFailure> {
    if env::var("MODELSHIP_V1_IMPORT_FAULT").as_deref() != Ok("corrupt_after_copy") {
        return Ok(());
    }
    let file = files
        .first()
        .ok_or_else(|| protocol_failure("cannot corrupt an empty import manifest"))?;
    let target = path.join(&file.relative_path);
    fs::write(&target, b"injected-corruption").map_err(|error| io_worker_failure(&target, &error))
}

fn fixture_manifest() -> ManifestFile {
    ManifestFile {
        relative_path: "p3-control-plane.fixture".to_owned(),
        size_bytes: Some(0),
        checksum_kind: ChecksumKind::Sha256,
        checksum_value: Some(format!("{:x}", Sha256::digest([]))),
        source_etag: None,
    }
}

fn new_staging_key(task_id: &TaskId) -> String {
    format!("stg_{}", &task_id.as_str()[4..])
}

fn staging_path(root: &CanonicalPath, key: &str, source: RemoteSource) -> PathBuf {
    root.as_path()
        .join(".modelship-staging-v1")
        .join(key)
        .join(source.as_str())
        .join("snapshot")
}

pub(crate) fn prepare_storage_root(path: &Path) -> Result<CanonicalPath, CliError> {
    reject_existing_symlink_components(path)?;
    fs::create_dir_all(path).map_err(|error| {
        cli_error(
            ErrorCode::PathNotWritable,
            format!("cannot create storage root {}: {error}", path.display()),
        )
    })?;
    reject_existing_symlink_components(path)?;
    let canonical = path.canonicalize().map_err(|error| {
        cli_error(
            ErrorCode::PathNotWritable,
            format!("cannot resolve storage root {}: {error}", path.display()),
        )
    })?;
    let staging_root = canonical.join(".modelship-staging-v1");
    reject_existing_symlink_components(&staging_root)?;
    fs::create_dir_all(&staging_root).map_err(|error| {
        cli_error(
            ErrorCode::PathNotWritable,
            format!(
                "cannot create staging root {}: {error}",
                staging_root.display()
            ),
        )
    })?;
    probe_storage_writable(&canonical)?;
    probe_storage_writable(&staging_root)?;
    canonical_or_internal(canonical)
}

fn probe_storage_writable(path: &Path) -> Result<(), CliError> {
    let probe = path.join(format!(".modelship-write-probe-{}", ulid::Ulid::new()));
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&probe)
        .map_err(|error| {
            cli_error(
                ErrorCode::PathNotWritable,
                format!(
                    "storage directory is not writable {}: {error}",
                    path.display()
                ),
            )
        })?;
    drop(file);
    fs::remove_file(&probe).map_err(|error| {
        cli_error(
            ErrorCode::PathNotWritable,
            format!(
                "cannot remove storage write probe {}: {error}",
                probe.display()
            ),
        )
    })
}

fn reject_existing_symlink_components(path: &Path) -> Result<(), CliError> {
    if !path.is_absolute() {
        return Err(cli_error(
            ErrorCode::InvalidArgument,
            format!("storage root must be absolute: {}", path.display()),
        ));
    }
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component.as_os_str());
        match current.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(cli_error(
                    ErrorCode::SymlinkNotAllowed,
                    format!(
                        "storage root cannot contain a symbolic link: {}",
                        current.display()
                    ),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(error) => {
                return Err(cli_error(
                    ErrorCode::PathNotWritable,
                    format!("cannot inspect storage root {}: {error}", current.display()),
                ));
            }
        }
    }
    Ok(())
}

fn snapshot_valid(path: &Path, files: &[ManifestFile]) -> bool {
    path.is_dir() && v1_commit::verify_snapshot(path, files, |_| {}).is_ok()
}

fn legacy_source(source: RemoteSource) -> modelship_core::domain::ModelSource {
    match source {
        RemoteSource::Huggingface => modelship_core::domain::ModelSource::Huggingface,
        RemoteSource::Modelscope => modelship_core::domain::ModelSource::Modelscope,
    }
}

fn manifest_from_worker(file: WorkerFile) -> Result<ManifestFile, WorkerFailure> {
    let checksum_kind = match file.checksum_kind {
        modelship_core::domain::ChecksumKind::Sha256 => ChecksumKind::Sha256,
        modelship_core::domain::ChecksumKind::Md5 => ChecksumKind::Md5,
        modelship_core::domain::ChecksumKind::None => ChecksumKind::None,
    };
    let file = ManifestFile {
        relative_path: file.relative_path,
        size_bytes: file.size_bytes,
        checksum_kind,
        checksum_value: file.checksum_value,
        source_etag: file.source_etag,
    };
    file.validate()
        .map_err(|error| protocol_failure(error.to_string()))?;
    Ok(file)
}

fn worker_from_manifest(file: &ManifestFile) -> WorkerFile {
    WorkerFile {
        relative_path: file.relative_path.clone(),
        size_bytes: file.size_bytes,
        checksum_kind: match file.checksum_kind {
            ChecksumKind::Sha256 => modelship_core::domain::ChecksumKind::Sha256,
            ChecksumKind::Md5 => modelship_core::domain::ChecksumKind::Md5,
            ChecksumKind::None => modelship_core::domain::ChecksumKind::None,
        },
        checksum_value: file.checksum_value.clone(),
        source_etag: file.source_etag.clone(),
    }
}

fn file_status(status: modelship_core::domain::FileProgressStatus) -> FileStatus {
    match status {
        modelship_core::domain::FileProgressStatus::Pending => FileStatus::Pending,
        modelship_core::domain::FileProgressStatus::Downloading => FileStatus::Downloading,
        modelship_core::domain::FileProgressStatus::Cached => FileStatus::Cached,
        modelship_core::domain::FileProgressStatus::Completed => FileStatus::Completed,
        modelship_core::domain::FileProgressStatus::Retrying => FileStatus::Retrying,
        modelship_core::domain::FileProgressStatus::Failed => FileStatus::Failed,
    }
}

async fn spawn_worker(state: &Arc<State>, request: &WorkerRequest) -> Result<Child, WorkerFailure> {
    let mut child = start_worker(state)?;
    if let Err(error) = deliver_worker_request(&mut child, request).await {
        terminate_worker(&mut child).await;
        return Err(error);
    }
    Ok(child)
}

fn start_worker(state: &State) -> Result<Child, WorkerFailure> {
    let python = crate::worker_python_executable();
    Command::new(python)
        .args(["-m", "modelship_worker"])
        .env("PYTHONUNBUFFERED", "1")
        .env("HF_HUB_DISABLE_XET", "1")
        .env("MODELSHIP_DAEMON_LOCK", &state.paths.lock)
        .env("MODELSHIP_DAEMON_INSTANCE", &state.instance_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| WorkerFailure {
            code: ErrorCode::WorkerStartFailed,
            message: format!("failed to start Python worker: {error}"),
            retryable: true,
            action: None,
        })
}

async fn deliver_worker_request(
    child: &mut Child,
    request: &WorkerRequest,
) -> Result<(), WorkerFailure> {
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| protocol_failure("worker stdin missing"))?;
    let frame = serde_json::to_vec(request).map_err(|error| protocol_failure(error.to_string()))?;
    timeout(Duration::from_secs(10), stdin.write_all(&frame))
        .await
        .map_err(|_| crashed_failure("worker request write timed out"))?
        .map_err(|error| crashed_failure(error.to_string()))?;
    timeout(Duration::from_secs(10), stdin.write_all(b"\n"))
        .await
        .map_err(|_| crashed_failure("worker request write timed out"))?
        .map_err(|error| crashed_failure(error.to_string()))?;
    drop(stdin);
    Ok(())
}

async fn deliver_worker_request_or_stop(
    child: &mut Child,
    request: &WorkerRequest,
    stop: &mut watch::Receiver<Option<TaskStatus>>,
) -> Result<Option<TaskStatus>, WorkerFailure> {
    let result = tokio::select! {
        biased;
        stopped = wait_for_task_stop_signal(stop) => stopped.map(Some),
        delivered = deliver_worker_request(child, request) => delivered.map(|()| None),
    };
    if !matches!(result, Ok(None)) {
        terminate_worker(child).await;
    }
    result
}

async fn terminate_worker(child: &mut Child) {
    if child.try_wait().ok().flatten().is_none() {
        test_worker_stop_gate(child).await;
        let _ = child.start_kill();
    }
    if timeout(Duration::from_secs(2), child.wait()).await.is_err() {
        // Keep the task's execution ownership until its process is actually reaped.
        let _ = child.wait().await;
    }
}

async fn test_worker_stop_gate(child: &Child) {
    let (Some(root), Some(pid)) = (env::var_os("MODELSHIP_V1_TEST_WORKER_STOP_DIR"), child.id())
    else {
        return;
    };
    let root = PathBuf::from(root);
    if !root.join("hold-worker-stop").is_file() {
        return;
    }
    if fs::write(root.join(format!("{pid}.stop.entered")), b"entered\n").is_err() {
        return;
    }
    while !root.join(format!("{pid}.stop.release")).is_file() {
        sleep(Duration::from_millis(10)).await;
    }
}

fn worker_event_channel(
    stdout: tokio::process::ChildStdout,
) -> (
    mpsc::Receiver<Result<WorkerEvent, WorkerFailure>>,
    tokio::task::JoinHandle<()>,
) {
    let (sender, receiver) = mpsc::channel(16);
    let task = tokio::spawn(async move {
        let mut reader = BufReader::new(stdout);
        loop {
            let event =
                match modelship_core::ipc::read_json_frame::<_, WorkerEvent>(&mut reader).await {
                    Ok(Some(event)) => Ok(event),
                    Ok(None) => Err(crashed_failure(
                        "download worker closed without terminal event",
                    )),
                    Err(error) => Err(protocol_failure(error.to_string())),
                };
            let terminal = match &event {
                Err(_) => true,
                Ok(event) => matches!(
                    &event.event,
                    WorkerEventKind::Completed { .. } | WorkerEventKind::Error { .. }
                ),
            };
            if sender.send(event).await.is_err() || terminal {
                return;
            }
        }
    });
    (receiver, task)
}

async fn register_task_stop(state: &State, task_id: &TaskId) -> Result<(), WorkerFailure> {
    let (sender, _receiver) = watch::channel(None);
    let mut task_stops = state.task_stops.lock().await;
    match task_stops.entry(task_id.clone()) {
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(sender);
            Ok(())
        }
        std::collections::btree_map::Entry::Occupied(_) => Err(protocol_failure(format!(
            "task {task_id} already has an execution control"
        ))),
    }
}

async fn lock_managed_object(
    state: &State,
    storage_root: &CanonicalPath,
    digest: &ContentDigest,
) -> tokio::sync::OwnedMutexGuard<()> {
    let key = format!("{}\0{}", storage_root.as_str(), digest.as_str());
    let lock = {
        let mut locks = state.managed_object_locks.lock().await;
        Arc::clone(locks.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
    };
    lock.lock_owned().await
}

async fn unregister_task_stop(state: &State, task_id: &TaskId) {
    state.task_stops.lock().await.remove(task_id);
    state.changed.notify_waiters();
}

async fn wait_for_task_executor_exit(state: &State, task_id: &TaskId) -> Result<(), CliError> {
    let wait = async {
        loop {
            let exited = state.changed.notified();
            tokio::pin!(exited);
            exited.as_mut().enable();
            if !state.task_stops.lock().await.contains_key(task_id) {
                return Ok(());
            }
            if let Some(root) = env::var_os("MODELSHIP_V1_TEST_WORKER_STOP_DIR") {
                fs::write(
                    PathBuf::from(root).join(format!("{task_id}.retry-waiting")),
                    b"waiting\n",
                )
                .map_err(|error| {
                    cli_error(
                        ErrorCode::PathNotWritable,
                        format!("cannot record retry wait: {error}"),
                    )
                })?;
            }
            exited.await;
        }
    };
    timeout(TASK_EXECUTOR_EXIT_TIMEOUT, wait)
        .await
        .unwrap_or_else(|_| {
            let mut error = cli_error(
                ErrorCode::StateConflict,
                "the previous task executor is still stopping",
            );
            error.action = Some(format!("Retry task {task_id} after its executor exits."));
            Err(error)
        })
}

async fn signal_task_stop(state: &State, task_id: &TaskId, status: TaskStatus) {
    if let Some(sender) = state.task_stops.lock().await.get(task_id).cloned() {
        sender.send_replace(Some(status));
    }
}

async fn subscribe_task_stop(
    state: &Arc<State>,
    task_id: &TaskId,
) -> Result<watch::Receiver<Option<TaskStatus>>, WorkerFailure> {
    state
        .task_stops
        .lock()
        .await
        .get(task_id)
        .map(watch::Sender::subscribe)
        .ok_or_else(|| protocol_failure(format!("task {task_id} has no execution control")))
}

async fn wait_for_task_stop(
    state: &Arc<State>,
    task_id: &TaskId,
) -> Result<TaskStatus, WorkerFailure> {
    let mut receiver = subscribe_task_stop(state, task_id).await?;
    wait_for_task_stop_signal(&mut receiver).await
}

async fn wait_for_task_stop_signal(
    receiver: &mut watch::Receiver<Option<TaskStatus>>,
) -> Result<TaskStatus, WorkerFailure> {
    loop {
        if let Some(status) = *receiver.borrow() {
            return Ok(status);
        }
        receiver
            .changed()
            .await
            .map_err(|_| protocol_failure("task execution control closed before stop"))?;
    }
}

fn validate_worker_event(
    event: &WorkerEvent,
    request_id: &str,
    sequence: u64,
) -> Result<(), WorkerFailure> {
    if event.protocol_version != WORKER_PROTOCOL_VERSION
        || event.request_id != request_id
        || event.sequence != sequence
    {
        Err(protocol_failure("worker envelope mismatch"))
    } else {
        Ok(())
    }
}

fn v1_error(code: &str) -> ErrorCode {
    match code {
        "MODEL_NOT_FOUND" => ErrorCode::RemoteRepositoryNotFound,
        _ => ErrorCode::ALL
            .iter()
            .copied()
            .find(|candidate| candidate.as_str() == code)
            .unwrap_or(ErrorCode::WorkerProtocolError),
    }
}

fn protocol_failure(message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        code: ErrorCode::WorkerProtocolError,
        message: message.into(),
        retryable: false,
        action: None,
    }
}

fn crashed_failure(message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        code: ErrorCode::WorkerCrashed,
        message: message.into(),
        retryable: true,
        action: None,
    }
}

fn worker_failure(error: WorkerFailure) -> CliError {
    let mut value = cli_error(error.code, error.message);
    value.retryable = error.retryable;
    value.action = error.action;
    value
}

fn io_worker_failure(path: &Path, error: &io::Error) -> WorkerFailure {
    WorkerFailure {
        code: if error.raw_os_error() == Some(nix::libc::ENOSPC) {
            ErrorCode::DiskFull
        } else {
            ErrorCode::PathNotWritable
        },
        message: format!(
            "filesystem operation failed for {}: {error}",
            path.display()
        ),
        retryable: false,
        action: None,
    }
}

fn commit_failure(error: &CommitError) -> WorkerFailure {
    let code = match error {
        CommitError::ChecksumMismatch(_)
        | CommitError::SizeMismatch(_)
        | CommitError::MissingFile(_)
        | CommitError::UnexpectedFile(_)
        | CommitError::InvalidFileType(_)
        | CommitError::SymbolicLink(_) => ErrorCode::IntegrityError,
        CommitError::AtomicExchangeUnsupported(_) => ErrorCode::AtomicReplaceUnsupported,
        CommitError::InvalidJournal { .. } => ErrorCode::CommitRecoveryRequired,
        CommitError::Canceled => ErrorCode::StateConflict,
        CommitError::UnsafePath(_) => ErrorCode::PathOutsideRoot,
        CommitError::Io { source, .. } if source.raw_os_error() == Some(nix::libc::ENOSPC) => {
            ErrorCode::DiskFull
        }
        CommitError::Io { .. } => ErrorCode::PathNotWritable,
    };
    WorkerFailure {
        code,
        message: error.to_string(),
        retryable: code.default_retryable(),
        action: None,
    }
}

async fn transition_required_reset(
    state: &Arc<State>,
    task_id: &TaskId,
    next: TaskStatus,
) -> Result<TaskRecord, WorkerFailure> {
    transition_required_with_reset(state, task_id, next, true).await
}

async fn claimed_task_is_current(state: &State, claimed: &TaskRecord) -> bool {
    state
        .registry
        .lock()
        .await
        .task(&claimed.task_id)
        .is_ok_and(|task| {
            task.status == claimed.status && task.state_version == claimed.state_version
        })
}

async fn transition_required_with_reset(
    state: &Arc<State>,
    task_id: &TaskId,
    next: TaskStatus,
    reset_progress: bool,
) -> Result<TaskRecord, WorkerFailure> {
    let result = {
        let mut registry = state.registry.lock().await;
        let current = registry
            .task(task_id)
            .map_err(|error| protocol_failure(error.to_string()))?;
        if !current.status.is_active() {
            return Err(WorkerFailure {
                code: ErrorCode::StateConflict,
                message: format!("task {task_id} is no longer active"),
                retryable: false,
                action: None,
            });
        }
        let transition = TaskTransition {
            expected_status: current.status,
            expected_version: current.state_version,
            next_status: next,
            changed_at: now_timestamp(),
            error_code: None,
            error_message: None,
            error_retryable: None,
            error_action: None,
        };
        if reset_progress {
            registry.transition_task_reset_progress(task_id, &transition)
        } else {
            registry.transition_task(task_id, &transition)
        }
    }
    .map_err(|error| protocol_failure(error.to_string()))?;
    state.changed.notify_waiters();
    Ok(result)
}

async fn initialize_live_file_metrics(state: &State, task_id: &TaskId, files: &[TaskFileProgress]) {
    let metrics = files
        .iter()
        .map(|file| {
            (
                file.manifest.relative_path.clone(),
                FileTransferMetrics::default(),
            )
        })
        .collect();
    state
        .live_file_metrics
        .lock()
        .await
        .insert(task_id.clone(), metrics);
}

async fn update_live_file_metrics(
    state: &State,
    task_id: &TaskId,
    relative_path: &str,
    speed_bytes_per_second: Option<u64>,
    eta_seconds: Option<u64>,
) -> Result<(), WorkerFailure> {
    let mut live = state.live_file_metrics.lock().await;
    let metrics = live
        .get_mut(task_id)
        .and_then(|files| files.get_mut(relative_path))
        .ok_or_else(|| protocol_failure("worker progress references an unknown live file"))?;
    *metrics = FileTransferMetrics {
        speed_bytes_per_second,
        eta_seconds,
    };
    Ok(())
}

async fn clear_live_file_metrics(state: &State, task_id: &TaskId) {
    state.live_file_metrics.lock().await.remove(task_id);
}

async fn flush_download_progress(
    state: &Arc<State>,
    current: &TaskRecord,
    progress: &mut DownloadProgressBuffer,
) -> Result<TaskRecord, WorkerFailure> {
    if !progress.has_changes() {
        return Ok(current.clone());
    }
    let aggregate = &progress.aggregate;
    let result = persist_progress(
        state,
        current,
        aggregate.bytes_total,
        aggregate.bytes_completed,
        aggregate.files_total,
        aggregate.files_completed,
        aggregate.current_file.clone(),
        aggregate.speed_bytes_per_second,
        aggregate.eta_seconds,
        progress.file_updates.values().cloned().collect(),
    )
    .await?;
    progress.mark_persisted();
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
async fn persist_progress(
    state: &Arc<State>,
    current: &TaskRecord,
    bytes_total: Option<u64>,
    bytes_completed: u64,
    files_total: Option<u64>,
    files_completed: u64,
    current_file: Option<String>,
    speed: Option<u64>,
    eta: Option<u64>,
    files: Vec<TaskFileProgress>,
) -> Result<TaskRecord, WorkerFailure> {
    let result = state
        .registry
        .lock()
        .await
        .record_task_progress(
            &current.task_id,
            &TaskProgressUpdate {
                expected_status: current.status,
                expected_version: current.state_version,
                bytes_total,
                bytes_completed,
                files_total,
                files_completed,
                current_file,
                speed_bytes_per_second: speed,
                eta_seconds: eta,
                files,
                changed_at: now_timestamp(),
            },
        )
        .map_err(|error| protocol_failure(error.to_string()))?;
    state.changed.notify_waiters();
    Ok(result)
}

async fn fail_task(state: &Arc<State>, task_id: &TaskId, error: &WorkerFailure) {
    let result = {
        let mut registry = state.registry.lock().await;
        match registry.task(task_id) {
            Ok(task)
                if task.kind == TaskKind::Push
                    && task.status.is_active()
                    && error.code == ErrorCode::RemoteCommitUnknown =>
            {
                registry.fail_modelship_push_remote(
                    task_id,
                    task.state_version,
                    "unknown",
                    task.remote_cancel_pending,
                    error.code,
                    &error.message,
                    error.retryable,
                    error.action.as_deref(),
                    &now_timestamp(),
                )
            }
            Ok(task) if task.status.is_active() => registry.transition_task(
                task_id,
                &TaskTransition {
                    expected_status: task.status,
                    expected_version: task.state_version,
                    next_status: TaskStatus::Failed,
                    changed_at: now_timestamp(),
                    error_code: Some(error.code),
                    error_message: Some(error.message.clone()),
                    error_retryable: Some(error.retryable),
                    error_action: error.action.clone(),
                },
            ),
            Ok(_) => return,
            Err(error) => {
                let _ = append_log(&state.paths.log, &format!("cannot fail task: {error}"));
                return;
            }
        }
    };
    if let Err(error) = result {
        let _ = append_log(
            &state.paths.log,
            &format!("cannot persist task failure: {error}"),
        );
    }
    let source_result = {
        let mut registry = state.registry.lock().await;
        match registry.task(task_id) {
            Ok(task) if task.kind == TaskKind::Pull && task.remote_peer_id.is_none() => registry
                .update_current_source_attempt(
                    task_id,
                    SourceAttemptStatus::Failed,
                    &now_timestamp(),
                    Some((error.code, error.message.as_str())),
                ),
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    };
    if let Err(error) = source_result {
        let _ = append_log(
            &state.paths.log,
            &format!("cannot persist source attempt failure: {error}"),
        );
    }
    state.changed.notify_waiters();
}

#[allow(clippy::too_many_lines)]
fn recover_commit_journals(registry: &mut Registry) -> Result<(), V1DaemonError> {
    let roots = registry.commit_recovery_roots()?;
    for root in roots {
        for (path, mut journal) in v1_commit::load_journals(root.as_path())
            .map_err(|error| V1DaemonError::Commit(error.to_string()))?
        {
            let task = registry.task(&journal.task_id)?;
            if task.status == TaskStatus::Completed {
                v1_commit::finish_recovered(&path, &journal)
                    .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                continue;
            }
            let task_input = registry.task_input(&task.task_id)?;
            if matches!(task.status, TaskStatus::Failed | TaskStatus::Canceled)
                && matches!(&task_input, TaskInput::Pull { .. })
            {
                rollback_terminal_hub_journal(registry, &task, &path, &journal)?;
                continue;
            }
            if task.status != TaskStatus::Verifying {
                return Err(V1DaemonError::Commit(format!(
                    "journal task {} is not verifying",
                    task.task_id
                )));
            }
            let modelship_pull = matches!(&task_input, TaskInput::ModelshipPull(..));
            if modelship_pull {
                if journal.state == JournalState::Prepared {
                    if verify_modelship_snapshot_recovery(registry, &task, &journal.final_path)
                        .is_err()
                    {
                        verify_modelship_snapshot_recovery(registry, &task, &journal.staging_path)?;
                        v1_commit::resume_prepared(&journal)
                            .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                    }
                    v1_commit::mark_swapped(&path, &mut journal)
                        .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                }
                verify_modelship_snapshot_recovery(registry, &task, &journal.final_path)?;
                registry.complete_modelship_pull(
                    &task.task_id,
                    task.state_version,
                    &now_timestamp(),
                )?;
                v1_commit::finish_recovered(&path, &journal)
                    .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                continue;
            }
            if let TaskInput::ModelshipReceive(details) = &task_input {
                if journal.state == JournalState::Prepared {
                    if verify_modelship_snapshot_recovery(registry, &task, &journal.final_path)
                        .is_err()
                    {
                        verify_modelship_snapshot_recovery(registry, &task, &journal.staging_path)?;
                        v1_commit::resume_prepared(&journal)
                            .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                    }
                    v1_commit::mark_swapped(&path, &mut journal)
                        .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                }
                verify_modelship_snapshot_recovery(registry, &task, &journal.final_path)?;
                registry.complete_transfer_commit(&details.transfer_id, &now_timestamp())?;
                v1_commit::finish_recovered(&path, &journal)
                    .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                continue;
            }
            let files = registry
                .task_files(&task.task_id)?
                .into_iter()
                .map(|file| file.manifest)
                .collect::<Vec<_>>();
            if journal.state == JournalState::Prepared {
                if !snapshot_valid(&journal.final_path, &files) {
                    v1_commit::verify_snapshot(&journal.staging_path, &files, |_| {})
                        .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                    v1_commit::resume_prepared(&journal)
                        .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                }
                v1_commit::mark_swapped(&path, &mut journal)
                    .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
            }
            match task.kind {
                TaskKind::Pull => {
                    v1_commit::verify_snapshot(&journal.final_path, &files, |_| {})
                        .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
                    registry.complete_pull(&task.task_id, task.state_version, &now_timestamp())?;
                }
                TaskKind::Import => {
                    if let Err(error) = recover_import_commit(registry, &task, &journal, &files) {
                        v1_commit::rollback_recovered(&path, &journal)
                            .map_err(|rollback| V1DaemonError::Commit(rollback.to_string()))?;
                        let current = registry.task(&task.task_id)?;
                        if current.status.is_active() {
                            registry.transition_task(
                                &task.task_id,
                                &TaskTransition {
                                    expected_status: current.status,
                                    expected_version: current.state_version,
                                    next_status: TaskStatus::Failed,
                                    changed_at: now_timestamp(),
                                    error_code: Some(error.code()),
                                    error_message: Some(error.to_string()),
                                    error_retryable: Some(error.code().default_retryable()),
                                    error_action: None,
                                },
                            )?;
                        }
                        continue;
                    }
                }
                TaskKind::Push | TaskKind::Receive => {
                    return Err(V1DaemonError::Commit(format!(
                        "journal task {} has disabled kind {}",
                        task.task_id, task.kind
                    )));
                }
            }
            v1_commit::finish_recovered(&path, &journal)
                .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
        }
    }
    Ok(())
}

fn rollback_terminal_hub_journal(
    registry: &Registry,
    task: &TaskRecord,
    path: &Path,
    journal: &v1_commit::CommitJournal,
) -> Result<(), V1DaemonError> {
    let files = registry
        .task_files(&task.task_id)?
        .into_iter()
        .map(|file| file.manifest)
        .collect::<Vec<_>>();
    let old_files = if journal.replacement {
        registry.model_files(&journal.model_id)?
    } else {
        Vec::new()
    };
    // Prepared can mean either side of the atomic exchange. The old published
    // manifest distinguishes an untouched replacement from an already swapped one.
    let not_published = journal.state == JournalState::Prepared
        && journal.staging_path.is_dir()
        && if journal.replacement {
            snapshot_valid(&journal.final_path, &old_files)
        } else {
            !journal.final_path.exists()
        };
    if not_published {
        v1_commit::finish_recovered(path, journal)
    } else {
        v1_commit::verify_snapshot(&journal.final_path, &files, |_| {})
            .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
        if journal.replacement {
            v1_commit::verify_snapshot(&journal.staging_path, &old_files, |_| {})
                .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
        }
        v1_commit::rollback_recovered(path, journal)
    }
    .map_err(|error| V1DaemonError::Commit(error.to_string()))
}

fn verify_modelship_snapshot_recovery(
    registry: &Registry,
    task: &TaskRecord,
    snapshot: &Path,
) -> Result<(), V1DaemonError> {
    let mut after_path = None;
    let mut expected_files = 0_u64;
    loop {
        let page =
            registry.task_file_page(&task.task_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)?;
        if page.items.is_empty() {
            break;
        }
        let files = page
            .items
            .iter()
            .map(|file| file.manifest.clone())
            .collect::<Vec<_>>();
        v1_commit::verify_snapshot_page(snapshot, &files, || false)
            .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
        expected_files = expected_files
            .checked_add(u64::try_from(files.len()).expect("bounded manifest page fits u64"))
            .ok_or_else(|| V1DaemonError::Commit("manifest file count overflow".to_owned()))?;
        after_path = page
            .items
            .last()
            .map(|file| file.manifest.relative_path.clone());
        if !page.has_more {
            break;
        }
    }
    let actual_files = v1_commit::snapshot_file_count(snapshot, || false)
        .map_err(|error| V1DaemonError::Commit(error.to_string()))?;
    if expected_files == 0
        || Some(expected_files) != task.files_total
        || actual_files != expected_files
    {
        return Err(V1DaemonError::Commit(
            "published ModelShip snapshot file count differs from its manifest".to_owned(),
        ));
    }
    Ok(())
}

fn recover_import_commit(
    registry: &mut Registry,
    task: &TaskRecord,
    journal: &v1_commit::CommitJournal,
    files: &[ManifestFile],
) -> Result<(), RegistryError> {
    if !snapshot_valid(&journal.final_path, files) {
        return Err(RegistryError::InvalidData(
            "published managed import snapshot failed recovery verification".to_owned(),
        ));
    }
    let input = registry.task_input(&task.task_id)?;
    let TaskInput::Import {
        name,
        label,
        ownership: Ownership::Managed,
        storage_root,
        ..
    } = input
    else {
        return Err(RegistryError::InvalidData(
            "managed import journal has incompatible task input".to_owned(),
        ));
    };
    let digest =
        content_digest(files).map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    let requested = ModelIdentity::LocalManaged {
        name: name.clone(),
        content_digest: digest.clone(),
        storage_root: storage_root.clone(),
    };
    let existing = registry.model_by_identity(&requested)?;
    let model_id = existing
        .as_ref()
        .map_or_else(|| journal.model_id.clone(), |model| model.model_id.clone());
    if model_id != journal.model_id {
        return Err(RegistryError::InvalidData(
            "managed import journal model identity changed".to_owned(),
        ));
    }
    let identity = if let Some(existing) = &existing {
        local_identity_from_record(existing, &digest)
            .map_err(|error| RegistryError::InvalidData(error.message))?
    } else {
        requested
    };
    let model = NewModel {
        model_id,
        identity,
        final_path: canonical_or_registry(journal.final_path.clone())?,
        label,
        state: ModelState::Ready,
        created_at: now_timestamp(),
    };
    registry.complete_import_snapshot(
        &task.task_id,
        task.state_version,
        &model,
        &now_timestamp(),
    )?;
    Ok(())
}

fn canonical_or_registry(path: PathBuf) -> Result<CanonicalPath, RegistryError> {
    CanonicalPath::new(path).map_err(|error| RegistryError::InvalidData(error.to_string()))
}

fn canonical_or_internal(path: impl Into<PathBuf>) -> Result<CanonicalPath, CliError> {
    CanonicalPath::new(path).map_err(domain_error)
}

#[allow(clippy::needless_pass_by_value)]
fn registry_error(error: RegistryError) -> CliError {
    cli_error(error.code(), error.to_string())
}

fn remove_registry_error(error: RegistryError) -> CliError {
    if let RegistryError::RemovalTaskConflict { task_id, .. } = &error {
        let task_id = task_id.clone();
        let watch = format!("modelship task --task-id {task_id} --watch");
        let cancel = format!("modelship task --task-id {task_id} --cancel");
        let mut value = registry_error(error);
        value.action = Some(watch.clone());
        value.details.insert("task_id".to_owned(), json!(&task_id));
        value
            .details
            .insert("alternative_actions".to_owned(), json!([watch, cancel]));
        return value;
    }
    registry_error(error)
}

fn domain_error(error: impl std::fmt::Display) -> CliError {
    cli_error(ErrorCode::InvalidArgument, error.to_string())
}

fn cli_error(code: ErrorCode, message: impl Into<String>) -> CliError {
    CliError {
        code,
        message: message.into(),
        retryable: code.default_retryable(),
        action: None,
        details: BTreeMap::<String, Value>::new(),
    }
}

fn default_home() -> Result<PathBuf, V1DaemonError> {
    env::var_os("MODELSHIP_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".modelship")))
        .ok_or(V1DaemonError::HomeUnavailable)
}

fn prepare_private_paths(paths: &V1DaemonPaths) -> Result<(), V1DaemonError> {
    fs::create_dir_all(paths.home.join("logs"))
        .map_err(|source| io_error("create v1 daemon home", &paths.home, source))?;
    set_mode(&paths.home, 0o700)?;
    set_mode(&paths.home.join("logs"), 0o700)?;
    let _log = open_private_file(&paths.log, true)?;
    Ok(())
}

fn open_private_file(path: &Path, append: bool) -> Result<File, V1DaemonError> {
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true).mode(0o600);
    if append {
        options.append(true);
    }
    let file = options
        .open(path)
        .map_err(|source| io_error("open private v1 control file", path, source))?;
    set_mode(path, 0o600)?;
    Ok(file)
}

fn set_mode(path: &Path, mode: u32) -> Result<(), V1DaemonError> {
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .map_err(|source| io_error("set private v1 permissions", path, source))
}

fn append_log(path: &Path, message: &str) -> Result<(), V1DaemonError> {
    let mut file = open_private_file(path, true)?;
    writeln!(file, "{} {message}", now_timestamp())
        .map_err(|source| io_error("write v1 daemon log", path, source))
}

fn io_error(operation: &'static str, path: &Path, source: io::Error) -> V1DaemonError {
    V1DaemonError::Io {
        operation,
        path: path.to_path_buf(),
        source,
    }
}

fn fake_step_duration() -> Duration {
    env::var("MODELSHIP_V1_FAKE_STEP_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map_or(DEFAULT_FAKE_STEP, Duration::from_millis)
}

fn test_post_resolve_delay() -> Duration {
    env::var("MODELSHIP_V1_TEST_POST_RESOLVE_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map_or(Duration::ZERO, Duration::from_millis)
}

fn now_timestamp() -> String {
    let value = OffsetDateTime::now_utc();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        value.year(),
        u8::from(value.month()),
        value.day(),
        value.hour(),
        value.minute(),
        value.second(),
        value.millisecond()
    )
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use modelship_core::v1::registry::{ModelshipReceiveInput, UnboundImportListInput};
    use tempfile::TempDir;

    use super::*;

    fn test_state(directory: &TempDir) -> Arc<State> {
        let paths = V1DaemonPaths::new(directory.path().to_path_buf());
        let remote = RemoteServer::new(paths.home.clone());
        let managed_object_locks = remote.managed_object_locks();
        let staging_locks = remote.staging_locks();
        let changed = remote.changed();
        Arc::new(State {
            registry: Arc::new(Mutex::new(Registry::open(&paths.registry).unwrap())),
            remote,
            live_file_metrics: Mutex::new(BTreeMap::new()),
            task_stops: Mutex::new(BTreeMap::new()),
            task_commit_locks: Mutex::new(BTreeMap::new()),
            managed_object_locks,
            staging_locks,
            paths,
            changed,
            fake_step: Duration::from_millis(1),
            fake_pull: true,
            post_resolve_delay: Duration::ZERO,
            submission: Mutex::new(()),
            source_changes: Mutex::new(()),
            accepting_submissions: AtomicBool::new(true),
            resolution_flights: Mutex::new(BTreeMap::new()),
            instance_id: "test-instance".to_owned(),
        })
    }

    async fn create_terminal_managed_import(
        state: &Arc<State>,
        directory: &TempDir,
        task_id: &str,
        parent_task_id: Option<TaskId>,
        status: TaskStatus,
        retryable: bool,
        finished_at: &str,
    ) -> (TaskRecord, PathBuf) {
        assert!(matches!(status, TaskStatus::Failed | TaskStatus::Canceled));
        let storage = directory.path().join("models");
        fs::create_dir_all(&storage).unwrap();
        let storage = CanonicalPath::new(storage.canonicalize().unwrap()).unwrap();
        let task = NewTask {
            task_id: task_id.parse().unwrap(),
            kind: TaskKind::Import,
            model_id: None,
            parent_task_id,
            import_ownership: Some(Ownership::Managed),
            created_at: "2020-01-01T00:00:00.000Z".to_owned(),
        };
        let input = TaskInput::Import {
            source_path: CanonicalPath::new(directory.path().join("source")).unwrap(),
            name: local_model_name("fixture").unwrap(),
            label: None,
            ownership: Ownership::Managed,
            storage_root: storage.clone(),
            replace: false,
        };
        let terminal = {
            let mut registry = state.registry.lock().await;
            registry.create_task_with_input(&task, &input).unwrap();
            registry
                .transition_task(
                    &task.task_id,
                    &TaskTransition {
                        expected_status: TaskStatus::Queued,
                        expected_version: 0,
                        next_status: status,
                        changed_at: finished_at.to_owned(),
                        error_code: (status == TaskStatus::Failed)
                            .then_some(ErrorCode::NetworkError),
                        error_message: (status == TaskStatus::Failed)
                            .then_some("fixture failure".to_owned()),
                        error_retryable: (status == TaskStatus::Failed).then_some(retryable),
                        error_action: None,
                    },
                )
                .unwrap()
        };
        let staging = storage
            .as_path()
            .join(".modelship-staging-v1")
            .join(task.task_id.as_str());
        fs::create_dir_all(staging.join("import")).unwrap();
        fs::write(staging.join("import/weights.bin"), b"payload").unwrap();
        (terminal, staging)
    }

    #[tokio::test]
    async fn task_delete_removes_managed_staging_and_replays_committed_result() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (task, staging) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            None,
            TaskStatus::Failed,
            false,
            "2026-09-01T00:00:00.000Z",
        )
        .await;

        let preview = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task.task_id.clone(),
                dry_run: true,
                expected_state_version: None,
            },
        )
        .await
        .unwrap();
        let IpcResult::Document(preview) = preview else {
            panic!("task delete preview returned a non-document");
        };
        let OutputDocument::TaskDeletePlan(preview) = *preview else {
            panic!("task delete preview returned the wrong document");
        };
        assert!(preview.data.blocking_reasons.is_empty());
        assert_eq!(preview.data.staging_action, StagingAction::Deleted);

        let deleted = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task.task_id.clone(),
                dry_run: false,
                expected_state_version: Some(task.state_version),
            },
        )
        .await
        .unwrap();
        let IpcResult::Document(deleted) = deleted else {
            panic!("task delete returned a non-document");
        };
        let OutputDocument::TaskDeleted(deleted) = *deleted else {
            panic!("task delete returned the wrong document");
        };
        assert!(deleted.data.changed);
        assert_eq!(deleted.data.staging_action, StagingAction::Deleted);
        assert_eq!(deleted.data.staging_bytes_deleted, 7);
        assert!(!staging.exists());

        let replay = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task.task_id,
                dry_run: true,
                expected_state_version: None,
            },
        )
        .await
        .unwrap();
        let IpcResult::Document(replay) = replay else {
            panic!("task delete replay returned a non-document");
        };
        let OutputDocument::TaskDeleted(replay) = *replay else {
            panic!("task delete replay returned the wrong document");
        };
        assert!(!replay.data.changed);
        assert_eq!(replay.data.staging_bytes_deleted, 7);
    }

    async fn deletion_ready_snapshot(
        state: &Arc<State>,
        directory: &TempDir,
        revision: &str,
    ) -> (ModelRecord, TaskInput) {
        deletion_ready_snapshot_from_source(state, directory, revision, RemoteSource::Huggingface)
            .await
    }

    #[allow(clippy::too_many_lines)]
    async fn deletion_ready_snapshot_from_source(
        state: &Arc<State>,
        directory: &TempDir,
        revision: &str,
        source: RemoteSource,
    ) -> (ModelRecord, TaskInput) {
        let root = CanonicalPath::new(directory.path().join("models")).unwrap();
        let model = NewModel {
            model_id: ModelId::new(),
            identity: ModelIdentity::remote(source, "Acme", "Fixture", revision, root.clone())
                .unwrap(),
            final_path: CanonicalPath::new(root.as_path().join(revision)).unwrap(),
            label: None,
            state: ModelState::Pending,
            created_at: now_timestamp(),
        };
        let task = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: now_timestamp(),
        };
        let input = TaskInput::Pull {
            model: format!("{}:Acme/Fixture@{revision}", source.as_str())
                .parse()
                .unwrap(),
            source,
            resolved_revision: revision.to_owned(),
            storage_root: root,
            staging_key: new_staging_key(&task.task_id),
            replace: false,
        };
        let file = ManifestFile {
            relative_path: "weights.bin".to_owned(),
            size_bytes: Some(7),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(format!("{:x}", Sha256::digest(b"payload"))),
            source_etag: None,
        };
        fs::create_dir_all(model.final_path.as_path()).unwrap();
        fs::write(model.final_path.as_path().join("weights.bin"), b"payload").unwrap();
        assert!(snapshot_valid(
            model.final_path.as_path(),
            std::slice::from_ref(&file)
        ));
        let mut registry = state.registry.lock().await;
        registry
            .create_remote_pull_with_manifest(
                &model,
                &task,
                &input,
                &[file],
                &[SourceAttempt::pending(1, source, false)],
            )
            .unwrap();
        let mut current = registry.task(&task.task_id).unwrap();
        for next_status in [TaskStatus::Downloading, TaskStatus::Verifying] {
            current = registry
                .transition_task(
                    &task.task_id,
                    &TaskTransition {
                        expected_status: current.status,
                        expected_version: current.state_version,
                        next_status,
                        changed_at: now_timestamp(),
                        error_code: None,
                        error_message: None,
                        error_retryable: None,
                        error_action: None,
                    },
                )
                .unwrap();
        }
        registry
            .update_current_source_attempt(
                &task.task_id,
                SourceAttemptStatus::Running,
                &now_timestamp(),
                None,
            )
            .unwrap();
        let verified = registry
            .seal_pull_verification(&task.task_id, current.state_version, &now_timestamp())
            .unwrap();
        registry
            .complete_pull(&task.task_id, verified.state_version, &now_timestamp())
            .unwrap();
        (registry.model(&model.model_id).unwrap(), input)
    }

    fn push_cancel_peer(registry: &mut Registry) -> modelship_core::v1::domain::NodeId {
        use modelship_core::v1::contract::EndpointTrustMode;
        use modelship_core::v1::registry::{RemoteEndpointRecord, RemotePeerRecord};

        let public_key = [3_u8; 32];
        let node_id: modelship_core::v1::domain::NodeId =
            format!("node_{:x}", Sha256::digest(public_key))
                .parse()
                .unwrap();
        let now = now_timestamp();
        registry
            .upsert_remote_peer_endpoint(
                &RemotePeerRecord {
                    node_id: node_id.clone(),
                    node_public_key: "03".repeat(32),
                    alias: None,
                    last_observed_ip: Some("127.0.0.1".to_owned()),
                    catalog_generation: 0,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                },
                &RemoteEndpointRecord {
                    endpoint_id: "end_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
                    peer_node_id: node_id.clone(),
                    normalized_url: "https://127.0.0.1:42137".to_owned(),
                    preferred: true,
                    trust_mode: EndpointTrustMode::PinnedSpki,
                    trust_ref: Some("a".repeat(64)),
                    tls_spki_sha256: "a".repeat(64),
                    last_verified_ip: Some("127.0.0.1".to_owned()),
                    verified_at: now,
                },
            )
            .unwrap();
        node_id
    }

    #[tokio::test]
    async fn p36_queued_hub_push_cancel_needs_no_source_digest_or_export() {
        for source in [RemoteSource::Huggingface, RemoteSource::Modelscope] {
            let directory = TempDir::new().unwrap();
            let state = test_state(&directory);
            let (model, _) =
                deletion_ready_snapshot_from_source(&state, &directory, "hub-push-cancel", source)
                    .await;
            assert!(model.content_digest.is_none());
            let task = NewTask {
                task_id: TaskId::new(),
                kind: TaskKind::Push,
                model_id: Some(model.model_id.clone()),
                parent_task_id: None,
                import_ownership: None,
                created_at: now_timestamp(),
            };
            {
                let mut registry = state.registry.lock().await;
                let peer = push_cancel_peer(&mut registry);
                registry
                    .create_modelship_push_task(
                        &task,
                        &TaskInput::ModelshipPush(Box::new(ModelshipPushInput {
                            remote_peer_id: peer,
                            source_model_id: model.model_id.clone(),
                            storage_root: model.canonical_storage_root.clone().unwrap(),
                            staging_key: new_staging_key(&task.task_id),
                            operation_id: OperationId::new(),
                            idempotency_key: task.task_id.to_string(),
                            preparation_generation: 1,
                        })),
                    )
                    .unwrap();
            }
            for changed in [true, false] {
                let IpcResult::Document(document) = cancel_task(
                    &state,
                    &RequestId::new(),
                    ExactTaskParams {
                        task_id: task.task_id.clone(),
                    },
                )
                .await
                .unwrap() else {
                    panic!("expected cancel document");
                };
                let OutputDocument::TaskAction(action) = *document else {
                    panic!("expected task action");
                };
                assert_eq!(action.data.changed, changed);
                assert_eq!(action.data.task.status, TaskStatus::Canceled);
            }
            let registry = state.registry.lock().await;
            assert!(
                registry
                    .push_export_for_task(&task.task_id)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(registry.model(&model.model_id).unwrap(), model);
        }
    }

    async fn deletion_terminal_pull(
        state: &Arc<State>,
        model_id: &ModelId,
        mut input: TaskInput,
    ) -> TaskRecord {
        let task = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Pull,
            model_id: Some(model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: now_timestamp(),
        };
        if let TaskInput::Pull {
            replace,
            staging_key,
            ..
        } = &mut input
        {
            *replace = true;
            *staging_key = new_staging_key(&task.task_id);
        }
        {
            let mut registry = state.registry.lock().await;
            let files = registry.model_files(model_id).unwrap();
            registry
                .create_pull_task_with_manifest(
                    &task,
                    &input,
                    &files,
                    &[SourceAttempt::pending(1, RemoteSource::Huggingface, false)],
                )
                .unwrap();
        }
        deletion_finish_task(state, &task.task_id, TaskStatus::Failed).await
    }

    async fn deletion_finish_task(
        state: &Arc<State>,
        task_id: &TaskId,
        status: TaskStatus,
    ) -> TaskRecord {
        state
            .registry
            .lock()
            .await
            .transition_task(
                task_id,
                &TaskTransition {
                    expected_status: TaskStatus::Queued,
                    expected_version: 0,
                    next_status: status,
                    changed_at: now_timestamp(),
                    error_code: (status == TaskStatus::Failed).then_some(ErrorCode::NetworkError),
                    error_message: (status == TaskStatus::Failed)
                        .then_some("fixture failure".to_owned()),
                    error_retryable: (status == TaskStatus::Failed).then_some(true),
                    error_action: None,
                },
            )
            .unwrap()
    }

    async fn prepare_deletion_test_intent(
        state: &Arc<State>,
        plan: &TaskDeletionPlan,
        digest: &str,
    ) -> TaskDeleteIntent {
        state
            .registry
            .lock()
            .await
            .prepare_delete_intent(&NewTaskDeleteIntent {
                intent_id: DeleteIntentId::new(),
                operation: DeleteOperation::TaskDelete,
                task_id: Some(plan.task.task_id.clone()),
                storage_root: plan.staging.as_ref().map(|item| item.storage_root.clone()),
                staging_key: plan.staging.as_ref().map(|item| item.staging_key.clone()),
                staging_path: plan.staging.as_ref().map(|item| item.staging_path.clone()),
                task_state: Some(plan.task.status),
                task_state_version: Some(plan.task.state_version),
                staging_existed: plan.staging_existed,
                staging_action: plan.staging_action,
                model_registration: Some(plan.model_registration),
                plan_digest: digest.to_owned(),
                created_at: now_timestamp(),
            })
            .unwrap()
    }

    fn receive_delete_input(
        request: &modelship_core::v1::registry::CreateTransfer,
    ) -> ModelshipReceiveInput {
        ModelshipReceiveInput {
            remote_peer_id: request.owner_node_id.clone(),
            name: request.name.clone(),
            content_digest: request.content_digest.clone(),
            storage_root: request.canonical_storage_root.clone(),
            staging_key: format!("receive-{}", request.operation_id),
            operation_id: request.operation_id.clone(),
            transfer_id: request.transfer_id.clone(),
            source_endpoint: None,
            source_ip: "127.0.0.1".to_owned(),
            remote_origin: None,
        }
    }

    async fn receive_delete_fixture(
        state: &Arc<State>,
        directory: &TempDir,
    ) -> (modelship_core::v1::registry::TransferRecord, PathBuf) {
        use modelship_core::v1::domain::TransferId;
        use modelship_core::v1::registry::CreateTransfer;
        use modelship_core::v1::remote_manifest::{
            ContentDigestBuilder, RemoteManifestFile, RemoteManifestPage,
        };

        let file = RemoteManifestFile {
            file_index: 0,
            relative_path: "weights.bin".to_owned(),
            size_bytes: 7,
            sha256: format!("{:x}", Sha256::digest(b"payload")),
        };
        let mut digest = ContentDigestBuilder::new();
        digest.push(&file).unwrap();
        let mut registry = state.registry.lock().await;
        let request = CreateTransfer {
            transfer_id: TransferId::new(),
            operation_id: OperationId::new(),
            owner_node_id: push_cancel_peer(&mut registry),
            bound_session_id: "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            idempotency_key: "receive-delete".to_owned(),
            name: local_model_name("Receive-Delete").unwrap(),
            content_digest: digest.finish(1, 7, None).unwrap(),
            total_files: 1,
            total_size_bytes: 7,
            canonical_storage_root: CanonicalPath::new(directory.path()).unwrap(),
            reserved_payload_bytes: 7,
            reserved_metadata_bytes: 1024 * 1024,
            expires_at: "2100-01-01T00:00:00.000Z".to_owned(),
            created_at: now_timestamp(),
        };
        let input = receive_delete_input(&request);
        let mut page = RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: request.transfer_id.to_string(),
            page_index: 0,
            final_page: true,
            total_files: 1,
            total_size_bytes: 7,
            content_digest: request.content_digest.clone(),
            page_digest: String::new(),
            items: vec![file.clone()],
        };
        page.page_digest = page.computed_page_digest().unwrap();
        registry.create_or_get_transfer(&request).unwrap();
        registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &request.owner_node_id,
                &request.bound_session_id,
                &page,
                &input,
                &now_timestamp(),
            )
            .unwrap();
        crate::v1_receive::persist_receive_origin(&input.storage_root, &input.staging_key, None)
            .unwrap();
        let snapshot =
            crate::v1_receive::ensure_receive_staging(&input.storage_root, &input.staging_key)
                .unwrap();
        fs::write(snapshot.join("weights.bin"), b"payload").unwrap();
        File::open(snapshot.join("weights.bin"))
            .unwrap()
            .sync_all()
            .unwrap();
        registry
            .acknowledge_transfer_chunk(
                &request.transfer_id,
                &request.owner_node_id,
                &request.bound_session_id,
                0,
                0,
                7,
                &file.sha256,
                &now_timestamp(),
            )
            .unwrap();
        let transfer = registry.transfer(&request.transfer_id).unwrap().unwrap();
        (transfer, snapshot)
    }

    #[tokio::test]
    async fn p36_legacy_files_deleted_receive_intents_recover_without_foreign_key_failure() {
        for failed_intent in [false, true] {
            let directory = TempDir::new().unwrap();
            let state = test_state(&directory);
            let (transfer, _) = receive_delete_fixture(&state, &directory).await;
            state
                .registry
                .lock()
                .await
                .cancel_transfer(
                    &transfer.transfer_id,
                    &transfer.owner_node_id,
                    &transfer.bound_session_id,
                    &now_timestamp(),
                )
                .unwrap();
            let task_id = transfer.current_receive_task_id.as_ref().unwrap();
            let plan = build_task_deletion_plan(&state, task_id, None)
                .await
                .unwrap();
            assert!(plan.blocking_reasons.is_empty());
            let intent = prepare_deletion_test_intent(&state, &plan, &plan.plan_digest).await;
            state
                .registry
                .lock()
                .await
                .mark_delete_intent_deleting(&intent.intent_id, &now_timestamp())
                .unwrap();
            let (action, existed, bytes) = execute_intent_physical_phase(&intent).unwrap();
            state
                .registry
                .lock()
                .await
                .mark_delete_intent_files_deleted(
                    &intent.intent_id,
                    action,
                    existed,
                    bytes,
                    &now_timestamp(),
                )
                .unwrap();
            if failed_intent {
                state
                    .registry
                    .lock()
                    .await
                    .fail_delete_intent(
                        &intent.intent_id,
                        ErrorCode::TaskDeleteFailed,
                        "legacy current receive task reference blocked deletion",
                        &now_timestamp(),
                    )
                    .unwrap();
            }
            drop(state);
            let state = test_state(&directory);
            recover_delete_intents(&state).await.unwrap();
            recover_delete_intents(&state).await.unwrap();
            let mut registry = state.registry.lock().await;
            assert!(matches!(
                registry.task(task_id),
                Err(RegistryError::TaskNotFound(_))
            ));
            assert_eq!(
                registry.delete_intent(&intent.intent_id).unwrap().status,
                DeleteIntentStatus::Committed
            );
            let stored = registry.transfer(&transfer.transfer_id).unwrap().unwrap();
            assert!(stored.current_receive_task_id.is_none());
            assert!(stored.receipt_task_id.is_none());
            assert_eq!(stored.manifest_pages_received, 0);
            assert!(
                registry
                    .transfer_offset_page(&transfer.transfer_id, None, 256)
                    .unwrap()
                    .items
                    .is_empty()
            );
            assert_eq!(
                stored.reserved_payload_bytes,
                transfer.reserved_payload_bytes
            );
            let reclaimed = registry
                .reclaim_transfer(
                    &transfer.transfer_id,
                    &transfer.owner_node_id,
                    &transfer.bound_session_id,
                    false,
                    &now_timestamp(),
                )
                .unwrap();
            assert_eq!(
                reclaimed.transfer.lifecycle_state,
                modelship_core::v1::registry::TransferLifecycleState::AwaitingManifest
            );
            assert_eq!(reclaimed.transfer.manifest_pages_received, 0);
        }
    }

    #[tokio::test]
    async fn p36_failed_decided_receive_is_blocked_before_physical_deletion() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (transfer, snapshot) = receive_delete_fixture(&state, &directory).await;
        let task_id = transfer.current_receive_task_id.as_ref().unwrap();
        {
            let mut registry = state.registry.lock().await;
            registry
                .decide_transfer_commit(
                    &transfer.transfer_id,
                    &transfer.owner_node_id,
                    &transfer.bound_session_id,
                    &now_timestamp(),
                )
                .unwrap();
            registry
                .fail_transfer_commit(
                    &transfer.transfer_id,
                    ErrorCode::IntegrityError,
                    "retained decided failure",
                    false,
                    None,
                    &now_timestamp(),
                )
                .unwrap();
        }
        let plan = build_task_deletion_plan(&state, task_id, None)
            .await
            .unwrap();
        assert_eq!(plan.task.status, TaskStatus::Failed);
        assert!(
            plan.blocking_reasons
                .contains(&TaskDeleteBlockingReason::ModelReferenceConflict)
        );
        let error = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task_id.clone(),
                dry_run: false,
                expected_state_version: Some(plan.task.state_version),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::TaskNotDeletable);
        assert_eq!(fs::read(snapshot.join("weights.bin")).unwrap(), b"payload");
        let registry = state.registry.lock().await;
        assert!(
            registry
                .unfinished_task_delete_intent(task_id)
                .unwrap()
                .is_none()
        );
        assert!(
            registry
                .transfer(&transfer.transfer_id)
                .unwrap()
                .unwrap()
                .commit_decided_at
                .is_some()
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn remove_commits_reject_a_retry_that_finished_after_preview() {
        for status in [TaskStatus::Failed, TaskStatus::Canceled] {
            let directory = TempDir::new().unwrap();
            let state = test_state(&directory);
            let (first, input) = deletion_ready_snapshot(&state, &directory, "rev-a").await;
            let (second, _) = deletion_ready_snapshot(&state, &directory, "rev-b").await;
            let parent = deletion_terminal_pull(&state, &first.model_id, input).await;
            let query = TargetQuery::name_filter(
                &local_model_name("Acme/Fixture").unwrap(),
                Some(ModelSource::Huggingface),
            );
            let (items, digest) =
                build_remove_plan(&*state.registry.lock().await, &query, true).unwrap();
            assert_eq!(items.len(), 2);
            let first_plan = items
                .iter()
                .find(|item| item.model_id == first.model_id)
                .unwrap();
            retry_task(
                &state,
                ExactRetryParams {
                    task_id: parent.task_id,
                    fresh: true,
                    background: true,
                },
            )
            .await
            .unwrap();
            let retry_id = state
                .registry
                .lock()
                .await
                .model(&first.model_id)
                .unwrap()
                .latest_task_id
                .unwrap();
            deletion_finish_task(&state, &retry_id, status).await;
            assert!(!state.registry.lock().await.has_active_tasks().unwrap());
            for request in [
                RemoveCommitRequest::One {
                    model_id: first.model_id.clone(),
                    expected_state_version: first_plan.expected_state_version,
                },
                RemoveCommitRequest::All {
                    query: query.clone(),
                    plan_digest: digest.clone(),
                },
            ] {
                assert_eq!(
                    remove_models(&state, &RequestId::new(), request)
                        .await
                        .unwrap_err()
                        .code,
                    ErrorCode::StateConflict
                );
            }
            for original in [&first, &second] {
                let registry = state.registry.lock().await;
                let model = registry.model(&original.model_id).unwrap();
                assert_eq!(model.state, ModelState::Ready);
                assert!(model.removed_at.is_none());
                assert!(snapshot_valid(
                    model.final_path.as_path(),
                    &registry.model_files(&model.model_id).unwrap()
                ));
            }
            let (_, digest) =
                build_remove_plan(&*state.registry.lock().await, &query, true).unwrap();
            remove_models(
                &state,
                &RequestId::new(),
                RemoveCommitRequest::All {
                    query,
                    plan_digest: digest,
                },
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn task_delete_rejects_latest_changes_before_and_after_files_deleted() {
        for files_deleted in [false, true] {
            let directory = TempDir::new().unwrap();
            let state = test_state(&directory);
            let (model, input) = deletion_ready_snapshot(&state, &directory, "rev-a").await;
            let task = deletion_terminal_pull(&state, &model.model_id, input.clone()).await;
            let initial = build_task_deletion_plan(&state, &task.task_id, None)
                .await
                .unwrap();
            let staging = initial.staging.as_ref().unwrap();
            fs::create_dir_all(staging.staging_path.as_path().join("huggingface")).unwrap();
            fs::write(
                staging
                    .staging_path
                    .as_path()
                    .join("huggingface/weights.bin"),
                b"partial",
            )
            .unwrap();
            let plan = build_task_deletion_plan(&state, &task.task_id, None)
                .await
                .unwrap();
            let mut intent = prepare_deletion_test_intent(&state, &plan, &plan.plan_digest).await;
            let _staging = lock_staging(&state, staging).await;
            if files_deleted {
                state
                    .registry
                    .lock()
                    .await
                    .mark_delete_intent_deleting(&intent.intent_id, &now_timestamp())
                    .unwrap();
                let (action, existed, bytes) = execute_intent_physical_phase(&intent).unwrap();
                intent = state
                    .registry
                    .lock()
                    .await
                    .mark_delete_intent_files_deleted(
                        &intent.intent_id,
                        action,
                        existed,
                        bytes,
                        &now_timestamp(),
                    )
                    .unwrap();
            }
            let latest = deletion_terminal_pull(&state, &model.model_id, input).await;
            let changed = build_task_deletion_plan(&state, &task.task_id, Some(staging))
                .await
                .unwrap();
            assert_eq!(plan.model_registration, ModelRegistrationAction::Kept);
            assert_eq!(changed.model_registration, ModelRegistrationAction::Kept);
            assert_ne!(changed.plan_digest, plan.plan_digest);
            assert_eq!(
                execute_task_delete_intent(&state, intent.clone(), Some(&plan))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::StateConflict
            );
            let registry = state.registry.lock().await;
            assert_eq!(registry.task(&task.task_id).unwrap(), task);
            assert_eq!(
                registry.model(&model.model_id).unwrap().latest_task_id,
                Some(latest.task_id)
            );
            assert_eq!(
                registry
                    .delete_intent(&intent.intent_id)
                    .unwrap()
                    .plan_digest,
                intent.plan_digest
            );
            assert_eq!(staging.staging_path.as_path().exists(), !files_deleted);
            assert!(snapshot_valid(
                model.final_path.as_path(),
                &registry.model_files(&model.model_id).unwrap()
            ));
        }
    }

    #[tokio::test]
    async fn task_delete_preserves_ready_snapshot_and_restores_completed_latest() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (model, input) = deletion_ready_snapshot(&state, &directory, "rev-a").await;
        let task = deletion_terminal_pull(&state, &model.model_id, input).await;
        let result = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task.task_id.clone(),
                dry_run: false,
                expected_state_version: Some(task.state_version),
            },
        )
        .await
        .unwrap();
        let IpcResult::Document(document) = result else {
            panic!("expected document");
        };
        let OutputDocument::TaskDeleted(deleted) = *document else {
            panic!("expected task_deleted");
        };
        assert!(deleted.data.changed);
        assert_eq!(
            deleted.data.model_registration,
            ModelRegistrationAction::Kept
        );
        let registry = state.registry.lock().await;
        assert!(matches!(
            registry.task(&task.task_id),
            Err(RegistryError::TaskNotFound(_))
        ));
        let after = registry.model(&model.model_id).unwrap();
        assert_eq!(after.state, ModelState::Ready);
        assert_eq!(after.latest_task_id, model.latest_task_id);
        assert!(after.state_version > model.state_version);
        assert!(snapshot_valid(
            model.final_path.as_path(),
            &registry.model_files(&model.model_id).unwrap()
        ));
    }

    // Pre-B7 digest for these fixtures, which have no children or staging peers.
    fn deletion_legacy_digest(plan: &TaskDeletionPlan) -> String {
        let mut digest = Sha256::new();
        digest_frame(&mut digest, "task", plan.task.task_id.as_str());
        digest_frame(&mut digest, "state", plan.task.status.as_str());
        digest_frame(&mut digest, "version", &plan.task.state_version.to_string());
        digest_frame(
            &mut digest,
            "model",
            plan.task.model_id.as_ref().map_or("", ModelId::as_str),
        );
        digest_frame(
            &mut digest,
            "registration",
            plan.model_registration.as_str(),
        );
        if let Some(staging) = &plan.staging {
            digest_frame(&mut digest, "root", staging.storage_root.as_str());
            digest_frame(&mut digest, "key", &staging.staging_key);
            digest_frame(&mut digest, "path", staging.staging_path.as_str());
        } else {
            digest_frame(&mut digest, "staging", "none");
        }
        format!("{:x}", digest.finalize())
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn startup_preserves_unfinished_legacy_task_delete_intents() {
        for stage in [
            DeleteIntentStatus::Prepared,
            DeleteIntentStatus::DeletingFiles,
            DeleteIntentStatus::FilesDeleted,
            DeleteIntentStatus::Failed,
        ] {
            let directory = TempDir::new().unwrap();
            let state = test_state(&directory);
            let (model, input) = deletion_ready_snapshot(&state, &directory, "rev-a").await;
            let task = deletion_terminal_pull(&state, &model.model_id, input).await;
            let initial = build_task_deletion_plan(&state, &task.task_id, None)
                .await
                .unwrap();
            let staging = initial.staging.as_ref().unwrap().staging_path.clone();
            fs::create_dir_all(staging.as_path().join("huggingface")).unwrap();
            fs::write(
                staging.as_path().join("huggingface/weights.bin"),
                b"partial",
            )
            .unwrap();
            let plan = build_task_deletion_plan(&state, &task.task_id, None)
                .await
                .unwrap();
            let legacy_digest = deletion_legacy_digest(&plan);
            assert_ne!(legacy_digest, plan.plan_digest);
            let mut intent = prepare_deletion_test_intent(&state, &plan, &legacy_digest).await;
            if stage != DeleteIntentStatus::Prepared {
                intent = state
                    .registry
                    .lock()
                    .await
                    .mark_delete_intent_deleting(&intent.intent_id, &now_timestamp())
                    .unwrap();
            }
            if stage == DeleteIntentStatus::FilesDeleted {
                let (action, existed, bytes) = execute_intent_physical_phase(&intent).unwrap();
                intent = state
                    .registry
                    .lock()
                    .await
                    .mark_delete_intent_files_deleted(
                        &intent.intent_id,
                        action,
                        existed,
                        bytes,
                        &now_timestamp(),
                    )
                    .unwrap();
            } else if stage == DeleteIntentStatus::Failed {
                intent = state
                    .registry
                    .lock()
                    .await
                    .fail_delete_intent(
                        &intent.intent_id,
                        ErrorCode::TaskDeleteFailed,
                        "old failure",
                        &now_timestamp(),
                    )
                    .unwrap();
            }
            assert_eq!(intent.status, stage);
            let model_before = state.registry.lock().await.model(&model.model_id).unwrap();
            drop(state);
            let restarted = test_state(&directory);
            // Recovery and an explicit retry must both preserve the old proof.
            for _ in 0..2 {
                recover_delete_intents(&restarted).await.unwrap();
                let error = delete_task(
                    &restarted,
                    TaskDeleteParams {
                        task_id: task.task_id.clone(),
                        dry_run: false,
                        expected_state_version: Some(task.state_version),
                    },
                )
                .await
                .unwrap_err();
                assert_eq!(error.code, ErrorCode::StateConflict);
                let registry = restarted.registry.lock().await;
                let recovered = registry.delete_intent(&intent.intent_id).unwrap();
                assert_eq!(recovered.status, DeleteIntentStatus::Failed);
                assert_eq!(recovered.last_error_code.as_deref(), Some("STATE_CONFLICT"));
                assert_eq!(recovered.plan_digest, legacy_digest);
                assert_eq!(recovered.attempts, intent.attempts);
                assert_eq!(
                    recovered.staging_bytes_deleted,
                    intent.staging_bytes_deleted
                );
                assert_eq!(registry.task(&task.task_id).unwrap(), task);
                assert_eq!(registry.model(&model.model_id).unwrap(), model_before);
                assert_eq!(
                    staging.as_path().exists(),
                    stage != DeleteIntentStatus::FilesDeleted
                );
                assert!(snapshot_valid(
                    model.final_path.as_path(),
                    &registry.model_files(&model.model_id).unwrap()
                ));
            }
        }
    }

    #[tokio::test]
    async fn committed_legacy_task_delete_intent_still_replays() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (model, input) = deletion_ready_snapshot(&state, &directory, "rev-a").await;
        let task = deletion_terminal_pull(&state, &model.model_id, input).await;
        let plan = build_task_deletion_plan(&state, &task.task_id, None)
            .await
            .unwrap();
        let digest = deletion_legacy_digest(&plan);
        let intent = prepare_deletion_test_intent(&state, &plan, &digest).await;
        {
            let mut registry = state.registry.lock().await;
            registry
                .mark_delete_intent_deleting(&intent.intent_id, &now_timestamp())
                .unwrap();
            registry
                .mark_delete_intent_files_deleted(
                    &intent.intent_id,
                    StagingAction::AlreadyAbsent,
                    false,
                    0,
                    &now_timestamp(),
                )
                .unwrap();
            registry
                .commit_task_delete(
                    &intent.intent_id,
                    &digest,
                    plan.model_latest_task_id.as_ref(),
                    &now_timestamp(),
                )
                .unwrap();
        }
        drop(state);
        let restarted = test_state(&directory);
        recover_delete_intents(&restarted).await.unwrap();
        let result = delete_task(
            &restarted,
            TaskDeleteParams {
                task_id: task.task_id.clone(),
                dry_run: true,
                expected_state_version: None,
            },
        )
        .await
        .unwrap();
        let IpcResult::Document(document) = result else {
            panic!("expected document");
        };
        let OutputDocument::TaskDeleted(deleted) = *document else {
            panic!("expected task_deleted");
        };
        assert!(!deleted.data.changed);
        let registry = restarted.registry.lock().await;
        assert_eq!(
            registry
                .delete_intent(&intent.intent_id)
                .unwrap()
                .plan_digest,
            digest
        );
        assert_eq!(
            registry.model(&model.model_id).unwrap().latest_task_id,
            model.latest_task_id
        );
        assert!(snapshot_valid(
            model.final_path.as_path(),
            &registry.model_files(&model.model_id).unwrap()
        ));
    }

    #[tokio::test]
    async fn task_delete_retries_after_a_physical_permission_failure() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (task, staging) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            None,
            TaskStatus::Failed,
            false,
            "2026-09-01T00:00:00.000Z",
        )
        .await;
        fs::set_permissions(&staging, fs::Permissions::from_mode(0o500)).unwrap();

        let error = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task.task_id.clone(),
                dry_run: false,
                expected_state_version: Some(task.state_version),
            },
        )
        .await
        .unwrap_err();

        assert_eq!(error.code, ErrorCode::TaskDeleteFailed);
        assert!(staging.exists());
        let failed_intent = state
            .registry
            .lock()
            .await
            .unfinished_task_delete_intent(&task.task_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed_intent.status, DeleteIntentStatus::Failed);
        assert_eq!(failed_intent.attempts, 1);
        assert_eq!(
            failed_intent.last_error_code.as_deref(),
            Some(ErrorCode::TaskDeleteFailed.as_str())
        );
        assert_eq!(
            state
                .registry
                .lock()
                .await
                .task(&task.task_id)
                .unwrap()
                .status,
            TaskStatus::Failed
        );

        fs::set_permissions(&staging, fs::Permissions::from_mode(0o700)).unwrap();
        let deleted = delete_task(
            &state,
            TaskDeleteParams {
                task_id: task.task_id.clone(),
                dry_run: false,
                expected_state_version: Some(task.state_version),
            },
        )
        .await
        .unwrap();
        let IpcResult::Document(deleted) = deleted else {
            panic!("retried task delete returned a non-document");
        };
        let OutputDocument::TaskDeleted(deleted) = *deleted else {
            panic!("retried task delete returned the wrong document");
        };
        assert!(deleted.data.changed);
        assert_eq!(deleted.data.staging_action, StagingAction::Deleted);
        assert!(!staging.exists());
        assert!(
            state
                .registry
                .lock()
                .await
                .committed_task_delete_intent(&task.task_id)
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn task_delete_accepts_canceled_and_rejects_completed() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (canceled, staging) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            None,
            TaskStatus::Canceled,
            false,
            "2026-09-01T00:00:00.000Z",
        )
        .await;
        delete_task(
            &state,
            TaskDeleteParams {
                task_id: canceled.task_id.clone(),
                dry_run: false,
                expected_state_version: Some(canceled.state_version),
            },
        )
        .await
        .unwrap();
        assert!(!staging.exists());

        let storage = CanonicalPath::new(directory.path().join("models")).unwrap();
        let model_id: ModelId = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        let task_id: TaskId = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();
        let input = TaskInput::Pull {
            model: "modelscope:Acme/Completed@main".parse().unwrap(),
            source: RemoteSource::Modelscope,
            resolved_revision: "abc123".to_owned(),
            storage_root: storage.clone(),
            staging_key: "stg_01ARZ3NDEKTSV4RRFFQ69G5FAW".to_owned(),
            replace: false,
        };
        let completed = {
            let mut registry = state.registry.lock().await;
            registry
                .create_remote_pull_with_input(
                    &NewModel {
                        model_id: model_id.clone(),
                        identity: ModelIdentity::Remote {
                            source: RemoteSource::Modelscope,
                            namespace: "Acme".to_owned(),
                            repository: "Completed".to_owned(),
                            resolved_revision: "abc123".to_owned(),
                            storage_root: storage.clone(),
                        },
                        final_path: CanonicalPath::new(storage.as_path().join("completed"))
                            .unwrap(),
                        label: None,
                        state: ModelState::Pending,
                        created_at: "2026-09-01T00:00:00.000Z".to_owned(),
                    },
                    &NewTask {
                        task_id: task_id.clone(),
                        kind: TaskKind::Pull,
                        model_id: Some(model_id),
                        parent_task_id: None,
                        import_ownership: None,
                        created_at: "2026-09-01T00:00:00.000Z".to_owned(),
                    },
                    &input,
                )
                .unwrap();
            let mut task = registry.task(&task_id).unwrap();
            for next_status in [
                TaskStatus::Resolving,
                TaskStatus::Verifying,
                TaskStatus::Completed,
            ] {
                task = registry
                    .transition_task(
                        &task_id,
                        &TaskTransition {
                            expected_status: task.status,
                            expected_version: task.state_version,
                            next_status,
                            changed_at: "2026-09-01T00:00:01.000Z".to_owned(),
                            error_code: None,
                            error_message: None,
                            error_retryable: None,
                            error_action: None,
                        },
                    )
                    .unwrap();
            }
            task
        };
        let plan = build_task_deletion_plan(&state, &completed.task_id, None)
            .await
            .unwrap();
        assert_eq!(
            plan.blocking_reasons,
            [TaskDeleteBlockingReason::StateNotTerminal]
        );
        let error = delete_task(
            &state,
            TaskDeleteParams {
                task_id: completed.task_id,
                dry_run: false,
                expected_state_version: Some(completed.state_version),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::TaskNotDeletable);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn startup_recovery_completes_each_unfinished_task_delete_phase() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let cases = [
            ("prepared", "FAV"),
            ("deleting_files", "FAW"),
            ("deleted_before_checkpoint", "FAX"),
            ("files_deleted", "FAY"),
            ("failed", "FAZ"),
        ];
        let mut task_ids = Vec::new();
        for (stage, suffix) in cases {
            let task_id = format!("tsk_01ARZ3NDEKTSV4RRFFQ69G5{suffix}");
            let intent_id = format!("del_01ARZ3NDEKTSV4RRFFQ69G5{suffix}");
            let (task, staging) = create_terminal_managed_import(
                &state,
                &directory,
                &task_id,
                None,
                TaskStatus::Failed,
                false,
                "2020-01-01T00:00:00.000Z",
            )
            .await;
            let plan = build_task_deletion_plan(&state, &task.task_id, None)
                .await
                .unwrap();
            let mut intent = state
                .registry
                .lock()
                .await
                .prepare_delete_intent(&NewTaskDeleteIntent {
                    intent_id: intent_id.parse().unwrap(),
                    operation: DeleteOperation::TaskDelete,
                    task_id: Some(task.task_id.clone()),
                    storage_root: plan.staging.as_ref().map(|item| item.storage_root.clone()),
                    staging_key: plan.staging.as_ref().map(|item| item.staging_key.clone()),
                    staging_path: plan.staging.as_ref().map(|item| item.staging_path.clone()),
                    task_state: Some(task.status),
                    task_state_version: Some(task.state_version),
                    staging_existed: plan.staging_existed,
                    staging_action: plan.staging_action,
                    model_registration: Some(plan.model_registration),
                    plan_digest: plan.plan_digest,
                    created_at: "2026-09-02T00:00:00.000Z".to_owned(),
                })
                .unwrap();
            if stage != "prepared" {
                intent = state
                    .registry
                    .lock()
                    .await
                    .mark_delete_intent_deleting(&intent.intent_id, "2026-09-02T00:00:01.000Z")
                    .unwrap();
            }
            if stage == "deleted_before_checkpoint" {
                fs::remove_dir_all(&staging).unwrap();
            } else if stage == "files_deleted" {
                fs::remove_dir_all(&staging).unwrap();
                intent = state
                    .registry
                    .lock()
                    .await
                    .mark_delete_intent_files_deleted(
                        &intent.intent_id,
                        StagingAction::Deleted,
                        true,
                        7,
                        "2026-09-02T00:00:02.000Z",
                    )
                    .unwrap();
            } else if stage == "failed" {
                intent = state
                    .registry
                    .lock()
                    .await
                    .fail_delete_intent(
                        &intent.intent_id,
                        ErrorCode::TaskDeleteFailed,
                        "injected failure",
                        "2026-09-02T00:00:02.000Z",
                    )
                    .unwrap();
            }
            assert_ne!(intent.status, DeleteIntentStatus::Committed);
            task_ids.push((task.task_id, staging));
        }

        recover_delete_intents(&state).await.unwrap();

        let registry = state.registry.lock().await;
        assert!(registry.unfinished_delete_intents().unwrap().is_empty());
        for (task_id, staging) in task_ids {
            assert!(!staging.exists());
            assert!(matches!(
                registry.task(&task_id),
                Err(RegistryError::TaskNotFound(_))
            ));
            assert!(
                registry
                    .committed_task_delete_intent(&task_id)
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn task_delete_rejects_active_parent_and_symlink_targets() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let active_id: TaskId = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        {
            let mut registry = state.registry.lock().await;
            registry
                .create_task_with_input(
                    &NewTask {
                        task_id: active_id.clone(),
                        kind: TaskKind::Import,
                        model_id: None,
                        parent_task_id: None,
                        import_ownership: Some(Ownership::External),
                        created_at: "2026-09-01T00:00:00.000Z".to_owned(),
                    },
                    &TaskInput::Import {
                        source_path: CanonicalPath::new(directory.path().join("source")).unwrap(),
                        name: local_model_name("active").unwrap(),
                        label: None,
                        ownership: Ownership::External,
                        storage_root: CanonicalPath::new(directory.path()).unwrap(),
                        replace: false,
                    },
                )
                .unwrap();
        }
        let IpcResult::Document(active) = delete_task(
            &state,
            TaskDeleteParams {
                task_id: active_id,
                dry_run: true,
                expected_state_version: None,
            },
        )
        .await
        .unwrap() else {
            panic!("active preview returned a non-document");
        };
        let OutputDocument::TaskDeletePlan(active) = *active else {
            panic!("active preview returned the wrong document");
        };
        assert_eq!(
            active.data.blocking_reasons,
            [TaskDeleteBlockingReason::StateNotTerminal]
        );

        let (failed, staging) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            None,
            TaskStatus::Failed,
            false,
            "2026-09-01T00:00:00.000Z",
        )
        .await;
        fs::remove_dir_all(&staging).unwrap();
        let outside = directory.path().join("outside");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("keep"), b"keep").unwrap();
        std::os::unix::fs::symlink(&outside, &staging).unwrap();
        let error = delete_task(
            &state,
            TaskDeleteParams {
                task_id: failed.task_id,
                dry_run: true,
                expected_state_version: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
        assert_eq!(fs::read(outside.join("keep")).unwrap(), b"keep");
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn task_delete_preserves_shared_staging_then_deletes_the_last_reference() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let storage_path = directory.path().join("models");
        fs::create_dir_all(&storage_path).unwrap();
        let storage = CanonicalPath::new(storage_path.canonicalize().unwrap()).unwrap();
        let model_id = ModelId::new();
        let parent_id: TaskId = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        let child_id: TaskId = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();
        let staging_key = "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned();
        let input = TaskInput::Pull {
            model: "modelscope:Acme/Fixture@main".parse().unwrap(),
            source: RemoteSource::Modelscope,
            resolved_revision: "abc123".to_owned(),
            storage_root: storage.clone(),
            staging_key: staging_key.clone(),
            replace: false,
        };
        let parent = NewTask {
            task_id: parent_id.clone(),
            kind: TaskKind::Pull,
            model_id: Some(model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: "2026-08-31T00:00:00.000Z".to_owned(),
        };
        let child = NewTask {
            task_id: child_id.clone(),
            kind: TaskKind::Pull,
            model_id: Some(model_id.clone()),
            parent_task_id: Some(parent_id.clone()),
            import_ownership: None,
            created_at: "2026-09-01T00:00:00.000Z".to_owned(),
        };
        let fail = |task: &TaskRecord| TaskTransition {
            expected_status: task.status,
            expected_version: task.state_version,
            next_status: TaskStatus::Failed,
            changed_at: "2026-09-01T00:00:00.000Z".to_owned(),
            error_code: Some(ErrorCode::NetworkError),
            error_message: Some("fixture failure".to_owned()),
            error_retryable: Some(false),
            error_action: None,
        };
        let (parent, child) = {
            let mut registry = state.registry.lock().await;
            registry
                .create_remote_pull_with_input(
                    &NewModel {
                        model_id,
                        identity: ModelIdentity::Remote {
                            source: RemoteSource::Modelscope,
                            namespace: "Acme".to_owned(),
                            repository: "Fixture".to_owned(),
                            resolved_revision: "abc123".to_owned(),
                            storage_root: storage.clone(),
                        },
                        final_path: CanonicalPath::new(storage.as_path().join("final")).unwrap(),
                        label: None,
                        state: ModelState::Pending,
                        created_at: "2026-08-31T00:00:00.000Z".to_owned(),
                    },
                    &parent,
                    &input,
                )
                .unwrap();
            let queued_parent = registry.task(&parent_id).unwrap();
            let failed_parent = registry
                .transition_task(&parent_id, &fail(&queued_parent))
                .unwrap();
            registry.create_task_with_input(&child, &input).unwrap();
            let queued_child = registry.task(&child_id).unwrap();
            let failed_child = registry
                .transition_task(&child_id, &fail(&queued_child))
                .unwrap();
            (failed_parent, failed_child)
        };
        let staging = storage
            .as_path()
            .join(".modelship-staging-v1")
            .join(&staging_key);
        fs::create_dir_all(staging.join("modelscope/snapshot")).unwrap();
        fs::write(staging.join("modelscope/snapshot/weights.bin"), b"payload").unwrap();

        let parent_preview = build_task_deletion_plan(&state, &parent.task_id, None)
            .await
            .unwrap();
        assert!(
            parent_preview
                .blocking_reasons
                .contains(&TaskDeleteBlockingReason::HasChildren)
        );
        let child_preview = build_task_deletion_plan(&state, &child.task_id, None)
            .await
            .unwrap();
        assert_eq!(child_preview.staging_action, StagingAction::PreservedShared);
        delete_task(
            &state,
            TaskDeleteParams {
                task_id: child.task_id,
                dry_run: false,
                expected_state_version: Some(child.state_version),
            },
        )
        .await
        .unwrap();
        assert!(staging.exists());

        let parent_preview = build_task_deletion_plan(&state, &parent.task_id, None)
            .await
            .unwrap();
        assert!(parent_preview.blocking_reasons.is_empty());
        assert_eq!(parent_preview.staging_action, StagingAction::Deleted);
        delete_task(
            &state,
            TaskDeleteParams {
                task_id: parent.task_id,
                dry_run: false,
                expected_state_version: Some(parent.state_version),
            },
        )
        .await
        .unwrap();
        assert!(!staging.exists());
    }

    #[tokio::test]
    async fn staging_gc_deletes_only_old_known_nonretryable_groups() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (task, staging) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            None,
            TaskStatus::Failed,
            false,
            "2020-01-01T00:00:00.000Z",
        )
        .await;
        let (_, recent) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            None,
            TaskStatus::Failed,
            false,
            &now_timestamp(),
        )
        .await;
        let (_, retryable) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            None,
            TaskStatus::Failed,
            true,
            "2020-01-01T00:00:00.000Z",
        )
        .await;
        let (_, unknown_top_level) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAY",
            None,
            TaskStatus::Failed,
            false,
            "2020-01-01T00:00:00.000Z",
        )
        .await;
        fs::create_dir_all(unknown_top_level.join("unexpected")).unwrap();
        let (_, symlink_top_level) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
            None,
            TaskStatus::Failed,
            false,
            "2020-01-01T00:00:00.000Z",
        )
        .await;
        let symlink_target = directory.path().join("gc-symlink-target");
        fs::create_dir_all(&symlink_target).unwrap();
        fs::write(symlink_target.join("keep"), b"keep").unwrap();
        fs::remove_dir_all(symlink_top_level.join("import")).unwrap();
        symlink(&symlink_target, symlink_top_level.join("import")).unwrap();
        let unknown = staging
            .parent()
            .unwrap()
            .join("unknown_01ARZ3NDEKTSV4RRFFQ69G5FAV");
        fs::create_dir_all(&unknown).unwrap();
        fs::write(unknown.join("keep"), b"keep").unwrap();
        let legacy = staging
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".modelship-staging/legacy");
        fs::create_dir_all(&legacy).unwrap();
        fs::write(legacy.join("keep"), b"keep").unwrap();

        run_staging_gc(&state).await.unwrap();

        assert!(!staging.exists());
        assert!(recent.exists());
        assert!(retryable.exists());
        assert!(unknown_top_level.exists());
        assert!(symlink_top_level.exists());
        assert_eq!(fs::read(symlink_target.join("keep")).unwrap(), b"keep");
        assert!(unknown.exists());
        assert!(legacy.exists());
        assert_eq!(
            state
                .registry
                .lock()
                .await
                .task(&task.task_id)
                .unwrap()
                .status,
            TaskStatus::Failed
        );
        assert!(
            state
                .registry
                .lock()
                .await
                .unfinished_delete_intents()
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn staging_gc_revalidates_a_canceled_task_after_retry_creation() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (task, staging) = create_terminal_managed_import(
            &state,
            &directory,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            None,
            TaskStatus::Canceled,
            false,
            "2020-01-01T00:00:00.000Z",
        )
        .await;
        let (groups, _, _, tasks) = staging_gc_snapshot(&state).await.unwrap();
        let group = groups
            .into_values()
            .find(|group| {
                group
                    .tasks
                    .iter()
                    .any(|(item, _)| item.task_id == task.task_id)
            })
            .unwrap();
        assert!(staging_gc_group_eligible(
            &group,
            &tasks,
            OffsetDateTime::now_utc()
        ));
        let intent = state
            .registry
            .lock()
            .await
            .prepare_delete_intent(&NewTaskDeleteIntent {
                intent_id: "del_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
                operation: DeleteOperation::StagingGc,
                task_id: None,
                storage_root: Some(group.identity.storage_root.clone()),
                staging_key: Some(group.identity.staging_key.clone()),
                staging_path: Some(group.identity.staging_path.clone()),
                task_state: None,
                task_state_version: None,
                staging_existed: true,
                staging_action: StagingAction::Deleted,
                model_registration: None,
                plan_digest: staging_gc_plan_digest(&group),
                created_at: "2026-09-02T00:00:00.000Z".to_owned(),
            })
            .unwrap();

        retry_task(
            &state,
            ExactRetryParams {
                task_id: task.task_id,
                fresh: false,
                background: true,
            },
        )
        .await
        .unwrap();
        let identity = intent_staging_identity(&intent).unwrap();
        let _staging = lock_staging(&state, &identity).await;
        let error = execute_staging_gc_intent(&state, intent).await.unwrap_err();

        assert_eq!(error.code, ErrorCode::StateConflict);
        assert!(staging.exists());
    }

    #[tokio::test]
    async fn import_rejects_a_forged_name_normalization_before_filesystem_work() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let request = serde_json::from_value::<ImportRequest>(json!({
            "source_path": "/path/does/not/need/to/exist",
            "recursive": false,
            "name": {"display": "Qwen/Qwen3", "normalized": "forged"},
            "label": null,
            "copy": false,
            "storage_root": null,
            "background": true,
            "replace": false
        }))
        .unwrap();

        let error = submit_import(&state, &RequestId::new(), request)
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::IpcProtocolError);
        assert!(error.message.contains("normalization"));
        assert!(!state.registry.lock().await.has_active_tasks().unwrap());
    }

    #[tokio::test]
    async fn shutdown_recheck_sees_a_submission_that_already_held_the_gate() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let submission = state.submission.lock().await;
        let shutdown_state = Arc::clone(&state);
        let shutdown =
            tokio::spawn(async move { prepare_v1_daemon_shutdown(&shutdown_state).await });
        while state.accepting_submissions.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }

        let task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Import,
            model_id: None,
            parent_task_id: None,
            import_ownership: Some(Ownership::External),
            created_at: "2026-08-28T00:00:00.000Z".to_owned(),
        };
        let input = TaskInput::Import {
            source_path: CanonicalPath::new("/imports/fixture").unwrap(),
            name: local_model_name("fixture").unwrap(),
            label: None,
            ownership: Ownership::External,
            storage_root: CanonicalPath::new("/imports/fixture").unwrap(),
            replace: false,
        };
        state
            .registry
            .lock()
            .await
            .create_task_with_input(&task, &input)
            .unwrap();
        drop(submission);

        assert!(!shutdown.await.unwrap().unwrap());
        assert!(state.accepting_submissions.load(Ordering::Acquire));
        assert!(state.registry.lock().await.has_active_tasks().unwrap());
    }

    #[test]
    fn remove_plan_propagates_missing_task_input_as_an_internal_error() {
        let directory = TempDir::new().unwrap();
        let registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let missing_task_id: TaskId = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();

        let error = remove_requested_revision(&registry, Some(&missing_task_id)).unwrap_err();

        assert_eq!(error.code, ErrorCode::InternalError);
        assert!(error.message.contains("has no input"));
    }

    #[test]
    fn remove_active_task_conflict_has_exact_executable_actions() {
        let model_id: ModelId = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        let task_id: TaskId = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();

        let error = remove_registry_error(RegistryError::RemovalTaskConflict {
            model_id,
            task_id: task_id.clone(),
        });

        let watch = format!("modelship task --task-id {task_id} --watch");
        let cancel = format!("modelship task --task-id {task_id} --cancel");
        assert_eq!(error.code, ErrorCode::StateConflict);
        assert_eq!(error.action.as_deref(), Some(watch.as_str()));
        assert_eq!(error.details["task_id"], task_id.as_str());
        assert_eq!(error.details["alternative_actions"], json!([watch, cancel]));
    }

    #[test]
    fn short_remove_plan_resolves_full_ids_without_switching_after_registry_growth() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let first = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            identity: ModelIdentity::remote(
                RemoteSource::Huggingface,
                "Acme",
                "First",
                "revision-a",
                CanonicalPath::new("/models").unwrap(),
            )
            .unwrap(),
            final_path: CanonicalPath::new("/models/first").unwrap(),
            label: None,
            state: ModelState::Ready,
            created_at: "2026-09-03T00:00:00.000Z".to_owned(),
        };
        registry.create_model(&first).unwrap();
        let short = TargetQuery::model_id_filter("mdl_01ARZ3NDEKTS".parse().unwrap());
        let (initial, _) = build_remove_plan(&registry, &short, false).unwrap();
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].model_id, first.model_id);

        let second = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            identity: ModelIdentity::remote(
                RemoteSource::Huggingface,
                "Acme",
                "Second",
                "revision-b",
                CanonicalPath::new("/models").unwrap(),
            )
            .unwrap(),
            final_path: CanonicalPath::new("/models/second").unwrap(),
            label: None,
            state: ModelState::Ready,
            created_at: "2026-09-03T00:00:01.000Z".to_owned(),
        };
        registry.create_model(&second).unwrap();
        let ambiguous = build_remove_plan(&registry, &short, false).unwrap_err();
        assert_eq!(ambiguous.code, ErrorCode::TargetAmbiguous);
        assert_eq!(ambiguous.details["candidate_count"], 2);
        assert_eq!(
            ambiguous.details["candidate_ids"],
            json!([first.model_id, second.model_id])
        );
        assert_eq!(
            ambiguous.details["alternative_actions"],
            json!([
                format!("modelship remove --model-id {}", first.model_id),
                format!("modelship remove --model-id {}", second.model_id)
            ])
        );

        let selected = RemovalCandidate {
            model_id: initial[0].model_id.clone(),
            expected_version: initial[0].expected_state_version,
        };
        registry
            .remove_models_atomically(&[selected], "2026-09-03T00:00:02.000Z")
            .unwrap();
        let (after_growth, _) = build_remove_plan(&registry, &short, false).unwrap();
        assert_eq!(after_growth.len(), 1);
        assert_eq!(after_growth[0].model_id, second.model_id);

        let exact_removed = TargetQuery::model_id_filter(first.model_id.as_str().parse().unwrap());
        let (replay, _) = build_remove_plan(&registry, &exact_removed, false).unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].model_id, first.model_id);
        assert!(!replay[0].changed);
    }

    #[test]
    fn list_query_validation_recomputes_search_input_and_rejects_split_sources() {
        let query = TargetQuery::universal_discovery("Qwen", Some(ModelSource::Local));
        let valid = ListRequest {
            query: Some(query.clone()),
            state: ModelListState::All,
            source: Some(ModelSource::Local),
            limit: Some(20),
            cursor: None,
        };
        validate_model_list_query(&valid).unwrap();

        let mut split = valid.clone();
        split.source = None;
        assert_eq!(
            validate_model_list_query(&split).unwrap_err().code,
            ErrorCode::IpcProtocolError
        );

        let invalid_task = TaskListRequest {
            state: TaskListState::All,
            kind: None,
            query: Some(TargetQuery::universal("\u{3164}")),
            limit: Some(20),
            cursor: None,
        };
        assert_eq!(
            validate_task_list_query(&invalid_task).unwrap_err().code,
            ErrorCode::IpcProtocolError
        );
    }

    #[test]
    fn query_resolver_prefetches_contains_candidates_for_show_and_task_actions() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            identity: ModelIdentity::remote(
                RemoteSource::Huggingface,
                "Qwen",
                "Qwen3-0.6B",
                "revision",
                CanonicalPath::new("/models").unwrap(),
            )
            .unwrap(),
            final_path: CanonicalPath::new("/models/huggingface/Qwen/Qwen3-0.6B/revision").unwrap(),
            label: None,
            state: ModelState::Pending,
            created_at: "2026-09-01T00:00:00.000Z".to_owned(),
        };
        let task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: "2026-09-01T00:00:00.000Z".to_owned(),
        };
        let input = TaskInput::Pull {
            model: "huggingface:Qwen/Qwen3-0.6B@main".parse().unwrap(),
            source: RemoteSource::Huggingface,
            resolved_revision: "revision".to_owned(),
            storage_root: CanonicalPath::new("/models").unwrap(),
            staging_key: "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            replace: false,
        };
        registry
            .create_remote_pull_with_input(&model, &task, &input)
            .unwrap();

        let query = TargetQuery::universal("qWEN3-0.6b");
        let resolver = query_resolver(&registry, &query).unwrap();
        let show = resolver
            .candidate_page_query(&query, ResolveAction::Show, None, 20, None)
            .unwrap();
        assert_eq!(show.items.len(), 1);
        assert_eq!(show.items[0].model_id.as_ref(), Some(&model.model_id));
        let watch = resolver
            .candidate_page_query(&query, ResolveAction::TaskWatch, None, 20, None)
            .unwrap();
        assert_eq!(watch.items.len(), 1);
        assert_eq!(watch.items[0].task_id.as_ref(), Some(&task.task_id));

        let local_only = TargetQuery::universal_discovery("Qwen3-0.6B", Some(ModelSource::Local));
        let error = query_resolver(&registry, &local_only)
            .unwrap()
            .candidate_page_query(&local_only, ResolveAction::Show, None, 20, None)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::ModelNotFound);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn p36_peer_task_name_source_queries_match_exact_id_actions_before_model_binding() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let task_id = TaskId::new();
        {
            let mut registry = state.registry.lock().await;
            let peer = push_cancel_peer(&mut registry);
            let task = NewTask {
                task_id: task_id.clone(),
                kind: TaskKind::Pull,
                model_id: None,
                parent_task_id: None,
                import_ownership: None,
                created_at: now_timestamp(),
            };
            let input = TaskInput::ModelshipPull(Box::new(ModelshipPullInput {
                remote_peer_id: peer,
                remote_model_id: ModelId::new(),
                name: local_model_name("Peer-Straße-模型").unwrap(),
                expected_content_digest: None,
                storage_root: CanonicalPath::new(directory.path().join("models")).unwrap(),
                staging_key: new_staging_key(&task_id),
                operation_id: OperationId::new(),
                source_endpoint: "https://127.0.0.1:42137".to_owned(),
                source_ip: "127.0.0.1".to_owned(),
                remote_origin: None,
                replace: false,
                preparation_generation: 1,
            }));
            registry.create_modelship_pull_task(&task, &input).unwrap();
        }
        let request_id = RequestId::parse("req_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let queries = [
            TargetQuery::universal_discovery("ＳＴＲＡＳＳＥ", Some(ModelSource::Modelship)),
            TargetQuery::name_filter(
                &local_model_name("PEER-STRASSE-模型").unwrap(),
                Some(ModelSource::Modelship),
            ),
            TargetQuery::task_id_filter(task_id.as_str().parse().unwrap()),
        ];
        for query in &queries {
            for action in [ResolveAction::TaskWatch, ResolveAction::TaskCancel] {
                let result = dispatch(
                    &state,
                    &request_id,
                    IpcMethod::TargetsResolve(modelship_core::v1::ipc::ResolveParams {
                        query: query.clone(),
                        action,
                        cursor: None,
                        limit: 1,
                        expected_set_digest: None,
                    }),
                )
                .await
                .unwrap();
                let IpcResult::Candidates(page) = result else {
                    panic!("expected candidates")
                };
                assert_eq!(page.total_count, 1);
                assert_eq!(page.items[0].task_id.as_ref(), Some(&task_id));
            }
            let result = list_tasks(
                &state,
                TaskListRequest {
                    query: Some(query.clone()),
                    state: TaskListState::All,
                    kind: None,
                    limit: Some(1),
                    cursor: None,
                },
            )
            .await
            .unwrap();
            let IpcResult::Document(document) = result else {
                panic!("expected task list")
            };
            let OutputDocument::TaskList(list) = *document else {
                panic!("expected task list")
            };
            assert_eq!(list.data.items.len(), 1);
            assert_eq!(list.data.items[0].task_id, task_id);
        }
        cancel_task(
            &state,
            &request_id,
            ExactTaskParams {
                task_id: task_id.clone(),
            },
        )
        .await
        .unwrap();
        for query in &queries {
            let result = dispatch(
                &state,
                &request_id,
                IpcMethod::TargetsResolve(modelship_core::v1::ipc::ResolveParams {
                    query: query.clone(),
                    action: ResolveAction::TaskRetry,
                    cursor: None,
                    limit: 1,
                    expected_set_digest: None,
                }),
            )
            .await
            .unwrap();
            let IpcResult::Candidates(page) = result else {
                panic!("expected retry candidates")
            };
            assert_eq!(page.total_count, 1);
            let selected = page.items[0].task_id.clone().unwrap();
            assert_eq!(selected, task_id);
            let error = retry_task(
                &state,
                ExactRetryParams {
                    task_id: selected,
                    fresh: false,
                    background: true,
                },
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, ErrorCode::AuthRequired);
        }
        assert_eq!(
            state.registry.lock().await.task(&task_id).unwrap().status,
            TaskStatus::Canceled
        );
        assert!(
            state
                .registry
                .lock()
                .await
                .task_children(&task_id)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn shutdown_refuses_unknown_protocol_without_negotiation_or_signal() {
        let directory = TempDir::new().unwrap();
        let paths = V1DaemonPaths::new(directory.path().to_path_buf());
        let listener = UnixListener::bind(&paths.socket).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let request = read_json_frame::<_, IpcRequest>(&mut reader)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(request.protocol_version, IPC_PROTOCOL_VERSION);
            let mut response = IpcResponse::error(
                request.request_id,
                cli_error(ErrorCode::ProtocolVersionMismatch, "unsupported protocol"),
            );
            response.protocol_version = IPC_PROTOCOL_VERSION - 1;
            write_json_frame(reader.get_mut(), &response).await.unwrap();
            // A compatibility retry would make the shutdown client wait for a second response.
            assert!(
                timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
        });
        let error = shutdown_v1_daemon(Some(directory.path().to_path_buf()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("protocol version mismatch"));
        server.await.unwrap();
    }

    fn list_request(state: ModelListState) -> ListRequest {
        ListRequest {
            query: None,
            state,
            source: None,
            limit: None,
            cursor: None,
        }
    }

    fn list_task(id: &str, model_id: Option<&str>, status: TaskStatus) -> TaskRecord {
        TaskRecord {
            task_id: id.parse().unwrap(),
            kind: if model_id.is_some() {
                TaskKind::Pull
            } else {
                TaskKind::Import
            },
            model_id: model_id.map(|value| value.parse().unwrap()),
            parent_task_id: None,
            import_ownership: model_id.is_none().then_some(Ownership::External),
            remote_peer_id: None,
            remote_model_id: None,
            remote_task_id: None,
            operation_id: None,
            remote_commit_status: None,
            remote_cancel_pending: false,
            progress_phase: None,
            status,
            state_version: 0,
            bytes_total: Some(4),
            bytes_completed: 0,
            files_total: Some(1),
            files_completed: 0,
            current_file: None,
            speed_bytes_per_second: None,
            eta_seconds: None,
            error_code: None,
            error_message: None,
            error_retryable: None,
            error_action: None,
            created_at: "2026-08-21T00:00:00.000Z".to_owned(),
            updated_at: "2026-08-21T00:00:01.000Z".to_owned(),
            started_at: None,
            heartbeat_at: None,
            finished_at: None,
        }
    }

    fn removed_model(latest_task_id: &str) -> ModelRecord {
        ModelRecord {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            source: ModelSource::Huggingface,
            ownership: Ownership::Managed,
            namespace: Some("Acme".to_owned()),
            repository: Some("Fixture".to_owned()),
            display_name: "Acme/Fixture".to_owned(),
            normalized_name: None,
            resolved_revision: "revision".to_owned(),
            content_digest: None,
            canonical_storage_root: Some(CanonicalPath::new("/models").unwrap()),
            canonical_source_path: None,
            final_path: CanonicalPath::new("/models/fixture").unwrap(),
            label: None,
            source_peer_id: None,
            source_ip_at_transfer: None,
            source_endpoint: None,
            remote_origin: None,
            state: ModelState::Ready,
            state_version: 0,
            latest_task_id: Some(latest_task_id.parse().unwrap()),
            file_count: Some(1),
            size_bytes: Some(4),
            created_at: "2026-08-21T00:00:00.000Z".to_owned(),
            updated_at: "2026-08-21T00:00:01.000Z".to_owned(),
            ready_at: Some("2026-08-21T00:00:01.000Z".to_owned()),
            removed_at: Some("2026-08-21T00:00:02.000Z".to_owned()),
            superseded_at: None,
        }
    }

    fn pull_input() -> TaskInput {
        TaskInput::Pull {
            model: "modelscope:Qwen/Qwen3@main".parse().unwrap(),
            source: RemoteSource::Modelscope,
            resolved_revision: "revision".to_owned(),
            storage_root: CanonicalPath::new("/models").unwrap(),
            staging_key: "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            replace: false,
        }
    }

    fn task_file(
        relative_path: &str,
        status: FileStatus,
        bytes_completed: u64,
    ) -> TaskFileProgress {
        TaskFileProgress {
            manifest: ManifestFile {
                relative_path: relative_path.to_owned(),
                size_bytes: Some(100),
                checksum_kind: ChecksumKind::None,
                checksum_value: None,
                source_etag: None,
            },
            status,
            bytes_completed,
        }
    }

    #[test]
    fn remove_success_preflight_rejects_an_oversized_response() {
        let item = RemovedModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            retained_path: CanonicalPath::new(format!("/models/{}", "x".repeat(512))).unwrap(),
            removed_at: "2026-08-21T00:00:02.000Z".to_owned(),
            path_existed: true,
            files_deleted: False,
            changed: true,
        };
        let result = models_removed_result(vec![item; MAX_CANDIDATES]);
        let request_id = RequestId::parse("req_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        assert_eq!(
            ensure_success_response_fits(&request_id, &result)
                .unwrap_err()
                .code,
            ErrorCode::IpcFrameTooLarge
        );
    }

    #[test]
    fn oversized_ambiguity_remains_a_bounded_target_ambiguous_error() {
        let mut error = cli_error(
            ErrorCode::TargetAmbiguous,
            "short ID matched more than one resource; increase the ID length",
        );
        error.action = Some("modelship task".to_owned());
        error
            .details
            .insert("selector".to_owned(), json!("tsk_01ARZ3NDEKTS"));
        error
            .details
            .insert("action".to_owned(), json!("task_retry"));
        error
            .details
            .insert("candidate_count".to_owned(), json!(MAX_CANDIDATES));
        error.details.insert(
            "candidates".to_owned(),
            json!(["x".repeat(modelship_core::v1::ipc::MAX_FRAME_LENGTH)]),
        );
        error.details.insert(
            "alternative_actions".to_owned(),
            json!(["modelship task --task-id tsk_ --retry".repeat(50_000)]),
        );
        let request_id = RequestId::parse("req_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();

        let response = bounded_error_response(request_id, error);

        assert!(encode_json_frame(&response).is_ok());
        let IpcResponseBody::Error { error } = response.body else {
            panic!("expected an error response");
        };
        assert_eq!(error.code, ErrorCode::TargetAmbiguous);
        assert_eq!(error.details["candidate_count"], MAX_CANDIDATES);
        assert_eq!(error.details["response_truncated"], true);
        assert!(!error.details.contains_key("candidates"));
        assert!(!error.details.contains_key("alternative_actions"));
    }

    #[test]
    fn storage_root_rejects_existing_symlink_ancestor() {
        let directory = TempDir::new().unwrap();
        let target = directory.path().join("target");
        let link = directory.path().join("link");
        fs::create_dir(&target).unwrap();
        symlink(&target, &link).unwrap();

        let error = prepare_storage_root(&link.join("models")).unwrap_err();
        assert_eq!(error.code, ErrorCode::SymlinkNotAllowed);
    }

    #[test]
    fn storage_root_rejects_existing_unwritable_directory() {
        let directory = TempDir::new().unwrap();
        let storage = directory.path().join("storage");
        fs::create_dir_all(storage.join(".modelship-staging-v1")).unwrap();
        fs::set_permissions(&storage, fs::Permissions::from_mode(0o555)).unwrap();

        let error = prepare_storage_root(&storage).unwrap_err();
        fs::set_permissions(&storage, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(error.code, ErrorCode::PathNotWritable);
    }

    #[test]
    fn model_list_hides_removed_history_and_synthesizes_unbound_imports() {
        let terminal_id = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let terminal = list_task(
            terminal_id,
            Some("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            TaskStatus::Completed,
        );
        let model = removed_model(terminal_id);
        assert!(!model_matches_list(
            &model,
            std::slice::from_ref(&terminal),
            &list_request(ModelListState::All)
        ));

        let active_id = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let active = list_task(active_id, None, TaskStatus::Resolving);
        let input = TaskInput::Import {
            source_path: CanonicalPath::new("/imports/fixture").unwrap(),
            name: local_model_name("fixture").unwrap(),
            label: None,
            ownership: Ownership::External,
            storage_root: CanonicalPath::new("/imports/fixture").unwrap(),
            replace: false,
        };
        let request = list_request(ModelListState::All);
        assert!(unbound_import_matches_list(&active, &input, &request));
        let list_input = UnboundImportListInput {
            name: "fixture".to_owned(),
            label: None,
            ownership: Ownership::External,
            storage_root: CanonicalPath::new("/imports/fixture").unwrap(),
        };
        let summary = unbound_import_list_item(&active, &list_input).unwrap();
        assert!(summary.model_id.is_none());
        assert_eq!(summary.latest_task_id.as_str(), active_id);
        assert_eq!(summary.state, ModelAvailability::Pending);
    }

    #[test]
    fn model_list_state_tracks_snapshot_availability_not_task_status() {
        let task_id = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let mut model = removed_model(task_id);
        model.removed_at = None;

        for status in [
            TaskStatus::Resolving,
            TaskStatus::Failed,
            TaskStatus::Canceled,
        ] {
            let task = list_task(task_id, Some(model.model_id.as_str()), status);
            assert_eq!(
                model_list_item(&model, &task, Some("main".to_owned())).state,
                ModelAvailability::Ready
            );
            assert!(model_matches_list(
                &model,
                std::slice::from_ref(&task),
                &list_request(ModelListState::Ready)
            ));
            assert!(!model_matches_list(
                &model,
                std::slice::from_ref(&task),
                &list_request(ModelListState::Pending)
            ));
        }

        let active = list_task(
            task_id,
            Some(model.model_id.as_str()),
            TaskStatus::Resolving,
        );
        model.state = ModelState::Pending;
        assert_eq!(
            model_list_item(&model, &active, Some("main".to_owned())).state,
            ModelAvailability::Pending
        );

        let failed = list_task(task_id, Some(model.model_id.as_str()), TaskStatus::Canceled);
        model.state = ModelState::Failed;
        assert_eq!(
            model_list_item(&model, &failed, Some("main".to_owned())).state,
            ModelAvailability::Missing
        );

        let mut removed = removed_model(task_id);
        removed.latest_task_id = Some(task_id.parse().unwrap());
        assert_eq!(
            model_list_item(&removed, &active, Some("main".to_owned())).state,
            ModelAvailability::Pending
        );
    }

    fn create_pagination_snapshot(
        registry: &mut Registry,
        suffix: &str,
        source: RemoteSource,
        revision: &str,
        size: u64,
        completed_at: &str,
    ) -> (NewModel, NewTask, TaskInput, ManifestFile) {
        let root = CanonicalPath::new("/models").unwrap();
        let model = NewModel {
            model_id: format!("mdl_01ARZ3NDEKTSV4RRFFQ69G5{suffix}")
                .parse()
                .unwrap(),
            identity: ModelIdentity::remote(source, "Acme", "Fixture", revision, root.clone())
                .unwrap(),
            final_path: CanonicalPath::new(format!("/models/{source}/Acme/Fixture/{revision}"))
                .unwrap(),
            label: None,
            state: ModelState::Pending,
            created_at: completed_at.to_owned(),
        };
        let task = NewTask {
            task_id: format!("tsk_01ARZ3NDEKTSV4RRFFQ69G5{suffix}")
                .parse()
                .unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: completed_at.to_owned(),
        };
        let requested = if revision == "rev-a" {
            "main"
        } else {
            revision
        };
        let input = TaskInput::Pull {
            model: format!("{source}:Acme/Fixture@{requested}")
                .parse()
                .unwrap(),
            source,
            resolved_revision: revision.to_owned(),
            storage_root: root,
            staging_key: format!("stg_01ARZ3NDEKTSV4RRFFQ69G5{suffix}"),
            replace: false,
        };
        let file = ManifestFile {
            relative_path: "weights.bin".to_owned(),
            size_bytes: Some(size),
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some("a".repeat(64)),
            source_etag: None,
        };
        registry
            .create_remote_pull_with_manifest(
                &model,
                &task,
                &input,
                std::slice::from_ref(&file),
                &[SourceAttempt::pending(1, source, false)],
            )
            .unwrap();
        let mut current = registry.task(&task.task_id).unwrap();
        for next_status in [TaskStatus::Downloading, TaskStatus::Verifying] {
            current = registry
                .transition_task(
                    &task.task_id,
                    &TaskTransition {
                        expected_status: current.status,
                        expected_version: current.state_version,
                        next_status,
                        changed_at: completed_at.to_owned(),
                        error_code: None,
                        error_message: None,
                        error_retryable: None,
                        error_action: None,
                    },
                )
                .unwrap();
        }
        registry
            .update_current_source_attempt(
                &task.task_id,
                SourceAttemptStatus::Running,
                completed_at,
                None,
            )
            .unwrap();
        let verified = registry
            .seal_pull_verification(&task.task_id, current.state_version, completed_at)
            .unwrap();
        registry
            .complete_pull(&task.task_id, verified.state_version, completed_at)
            .unwrap();
        (model, task, input, file)
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn ready_replacement_progress_uses_one_key_across_sql_dto_and_cursor() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let (older, newer, replacement) = {
            let mut registry = state.registry.lock().await;
            let (older, task, mut input, file) = create_pagination_snapshot(
                &mut registry,
                "FAV",
                RemoteSource::Huggingface,
                "rev-a",
                100,
                "2026-09-14T00:00:00.000Z",
            );
            let (newer, _, _, _) = create_pagination_snapshot(
                &mut registry,
                "FAW",
                RemoteSource::Huggingface,
                "rev-b",
                200,
                "2026-09-14T00:00:04.000Z",
            );
            if let TaskInput::Pull {
                replace,
                staging_key,
                ..
            } = &mut input
            {
                *replace = true;
                *staging_key = "stg_01ARZ3NDEKTSV4RRFFQ69G5FAX".to_owned();
            }
            let replacement = NewTask {
                task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX".parse().unwrap(),
                created_at: "2026-09-14T00:00:01.000Z".to_owned(),
                ..task
            };
            registry
                .create_pull_task_with_manifest(
                    &replacement,
                    &input,
                    &[file],
                    &[SourceAttempt::pending(1, RemoteSource::Huggingface, false)],
                )
                .unwrap();
            let downloading = registry
                .transition_task(
                    &replacement.task_id,
                    &TaskTransition {
                        expected_status: TaskStatus::Queued,
                        expected_version: 0,
                        next_status: TaskStatus::Downloading,
                        changed_at: replacement.created_at.clone(),
                        error_code: None,
                        error_message: None,
                        error_retryable: None,
                        error_action: None,
                    },
                )
                .unwrap();
            registry
                .record_task_progress(
                    &replacement.task_id,
                    &TaskProgressUpdate {
                        expected_status: downloading.status,
                        expected_version: downloading.state_version,
                        bytes_total: Some(100),
                        bytes_completed: 50,
                        files_total: Some(1),
                        files_completed: 0,
                        current_file: None,
                        speed_bytes_per_second: None,
                        eta_seconds: None,
                        files: Vec::new(),
                        changed_at: "2026-09-14T00:00:09.000Z".to_owned(),
                    },
                )
                .unwrap();
            assert_eq!(
                registry.model(&older.model_id).unwrap().updated_at,
                replacement.created_at
            );
            (older, newer, replacement)
        };
        for availability in [ModelListState::Ready, ModelListState::All] {
            let mut request = list_request(availability);
            request.limit = Some(1);
            let mut ids = Vec::new();
            let mut cursors = BTreeSet::new();
            for index in 0..2 {
                let IpcResult::Document(document) =
                    list_models(&state, request.clone()).await.unwrap()
                else {
                    panic!("expected model list document");
                };
                let OutputDocument::ModelList(page) = *document else {
                    panic!("expected model list envelope");
                };
                assert_eq!(page.data.items.len(), 1);
                let item = &page.data.items[0];
                assert_eq!(item.state, ModelAvailability::Ready);
                ids.push(item.model_id.clone().unwrap());
                if index == 0 {
                    assert_eq!(item.model_id.as_ref(), Some(&older.model_id));
                    assert_eq!(item.latest_task_id, replacement.task_id);
                    assert_eq!(item.updated_at, "2026-09-14T00:00:09.000Z");
                    let next = page.data.next_cursor.as_ref().unwrap();
                    assert!(cursors.insert(next.clone()));
                } else {
                    assert!(page.data.next_cursor.is_none());
                }
                request.cursor = page.data.next_cursor;
            }
            assert_eq!(ids, vec![older.model_id.clone(), newer.model_id.clone()]);
        }
    }

    #[tokio::test]
    async fn model_list_rejects_inconsistent_state_cursor_groups_as_input_errors() {
        let directory = TempDir::new().unwrap();
        let daemon = test_state(&directory);
        for state in [
            ModelListState::Ready,
            ModelListState::Pending,
            ModelListState::Missing,
            ModelListState::All,
        ] {
            let request = list_request(state);
            let filter = cursor_filter(&(request.clone(), None::<String>), |value| {
                value.0.cursor = None;
                value.0.limit = None;
            })
            .unwrap();
            for group in ["0", "1", "2", "3", "bad", ""] {
                let position = CursorPosition {
                    group: group.to_owned(),
                    updated_at: "2026-09-14T00:00:00.000Z".to_owned(),
                    identifier: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
                };
                let valid = match state {
                    ModelListState::Pending => group == "0",
                    ModelListState::Missing => group == "1",
                    ModelListState::Ready => group == "2",
                    ModelListState::All => matches!(group, "0" | "1" | "2"),
                };
                assert_eq!(model_registry_position(&position, state).is_ok(), valid);
                if !valid {
                    let mut invalid = request.clone();
                    invalid.cursor = Some(
                        encode_bound_cursor("models.list.availability.v2", &filter, &position)
                            .unwrap(),
                    );
                    let error = list_models(&daemon, invalid).await.unwrap_err();
                    assert_eq!(error.code, ErrorCode::InvalidCursor, "{state:?}/{group}");
                    assert_eq!(error.code.shell_exit_code(), 2);
                }
            }
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn all_revision_groups_match_sql_memory_and_complete_remove_plans() {
        let directory = TempDir::new().unwrap();
        let state = test_state(&directory);
        let now = "2026-09-14T00:00:00.000Z";
        let mut registry = state.registry.lock().await;
        for (suffix, source, revision, size, removed, superseded) in [
            ("FAV", RemoteSource::Huggingface, "rev-a", 10, false, false),
            ("FAW", RemoteSource::Huggingface, "rev-b", 20, true, false),
            ("FAX", RemoteSource::Modelscope, "rev-a", 30, false, false),
            ("FAY", RemoteSource::Modelscope, "rev-b", 40, false, false),
            (
                "FAZ",
                RemoteSource::Huggingface,
                "old-rev",
                500,
                false,
                true,
            ),
        ] {
            let (model, _, _, _) =
                create_pagination_snapshot(&mut registry, suffix, source, revision, size, now);
            let version = registry.model(&model.model_id).unwrap().state_version;
            if removed {
                registry
                    .mark_removed(&model.model_id, version, now)
                    .unwrap();
            }
            if superseded {
                registry
                    .mark_superseded(&model.model_id, version, now)
                    .unwrap();
            }
        }
        for (suffix, name, checksum) in [
            ("FB0", "Acme/Fixture", 'a'),
            ("FB1", "ＡＣＭＥ/Ｆｉｘｔｕｒｅ", 'b'),
        ] {
            let path = CanonicalPath::new(format!("/imports/{suffix}")).unwrap();
            registry
                .create_model(&NewModel {
                    model_id: format!("mdl_01ARZ3NDEKTSV4RRFFQ69G5{suffix}")
                        .parse()
                        .unwrap(),
                    identity: ModelIdentity::LocalExternal {
                        name: local_model_name(name).unwrap(),
                        content_digest: checksum.to_string().repeat(64).parse().unwrap(),
                        source_path: path.clone(),
                    },
                    final_path: path,
                    label: None,
                    state: ModelState::Ready,
                    created_at: now.to_owned(),
                })
                .unwrap();
        }
        let memory = resolver_from_rows(modelship_core::v1::registry::TargetResolutionRows {
            models: registry.models().unwrap(),
            tasks: registry.tasks_with_inputs().unwrap(),
        });
        drop(registry);
        for (raw, source, group_count) in [
            ("Acme/Fixture@rev-a", None, 2),
            ("Acme/Fixture@main", None, 2),
            ("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", None, 1),
            ("mdl_01ARZ3NDEKTS", None, 3),
            ("mdl_01ARZ3NDEKTSV4RRFFQ69G5FB0", None, 1),
            ("Acme/Fixture", None, 3),
            ("Acme/Fixture@rev-a", Some(ModelSource::Modelscope), 1),
        ] {
            let query = TargetQuery::universal_discovery(raw, source);
            let expected = memory.remove_group_page(&query, None, 20, None).unwrap();
            let result = dispatch(
                &state,
                &RequestId::parse("req_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
                IpcMethod::TargetsResolve(modelship_core::v1::ipc::ResolveParams {
                    query: query.clone(),
                    action: ResolveAction::RemoveGroup,
                    cursor: None,
                    limit: 20,
                    expected_set_digest: None,
                }),
            )
            .await
            .unwrap();
            let IpcResult::RemoveGroups(page) = result else {
                panic!("expected source groups");
            };
            assert_eq!(page, expected, "{raw}/{source:?}");
            assert_eq!(page.total_count, group_count);
            let registry = state.registry.lock().await;
            for group in page.items {
                let (plan, _) = build_remove_plan(&registry, &group.query, true).unwrap();
                assert_eq!(group.registration_count, 2);
                assert_eq!(group.registration_count, plan.len());
                assert_eq!(
                    group.ready_count,
                    plan.iter().filter(|item| item.changed).count()
                );
                assert_eq!(
                    group.removed_count,
                    plan.iter().filter(|item| !item.changed).count()
                );
                assert_eq!(
                    group.total_size_bytes,
                    plan.iter()
                        .map(|item| item.size_bytes.unwrap_or(0))
                        .sum::<u64>()
                );
                assert_eq!(
                    group.total_size_bytes,
                    match group.source {
                        ModelSource::Huggingface => 30,
                        ModelSource::Modelscope => 70,
                        ModelSource::Local | ModelSource::Modelship => 0,
                    }
                );
                assert!(plan.iter().all(|item| item.source == group.source));
            }
        }
    }

    #[test]
    fn model_list_v2_rejects_v1_cursor_method_binding() {
        let request = list_request(ModelListState::All);
        let filter = cursor_filter(&request, |value| {
            value.cursor = None;
            value.limit = None;
        })
        .unwrap();
        let cursor = encode_bound_cursor(
            "models.list",
            &filter,
            &CursorPosition {
                group: "0".to_owned(),
                updated_at: "2026-08-25T00:00:00.000Z".to_owned(),
                identifier: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            },
        )
        .unwrap();
        let error =
            decode_position(Some(&cursor), "models.list.availability.v2", &filter).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidCursor);
    }

    #[test]
    fn live_file_metrics_preserve_distinct_concurrent_transfer_rates() {
        let mut task = list_task(
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            Some("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            TaskStatus::Downloading,
        );
        task.bytes_total = Some(200);
        task.bytes_completed = 75;
        task.files_total = Some(2);
        task.current_file = Some("model-00002.safetensors".to_owned());
        task.speed_bytes_per_second = Some(30);
        task.eta_seconds = Some(5);
        let files = [
            task_file("model-00001.safetensors", FileStatus::Downloading, 50),
            task_file("model-00002.safetensors", FileStatus::Downloading, 25),
        ];
        let metrics = BTreeMap::from([
            (
                "model-00001.safetensors".to_owned(),
                FileTransferMetrics {
                    speed_bytes_per_second: Some(10),
                    eta_seconds: Some(30),
                },
            ),
            (
                "model-00002.safetensors".to_owned(),
                FileTransferMetrics {
                    speed_bytes_per_second: Some(20),
                    eta_seconds: Some(15),
                },
            ),
        ]);
        let mut document = task_document(&task, &pull_input(), None, &files);

        merge_live_file_metrics(&mut document, &metrics);

        let detail = document_task_detail_mut(&mut document).unwrap();
        assert_eq!(detail.progress.speed_bytes_per_second, Some(30));
        assert_eq!(detail.progress.eta_seconds, Some(5));
        assert_eq!(detail.files[0].speed_bytes_per_second, Some(10));
        assert_eq!(detail.files[0].eta_seconds, Some(30));
        assert_eq!(detail.files[1].speed_bytes_per_second, Some(20));
        assert_eq!(detail.files[1].eta_seconds, Some(15));
    }

    #[test]
    fn live_file_metrics_are_hidden_after_downloading() {
        let mut task = list_task(
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            Some("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            TaskStatus::Verifying,
        );
        task.files_total = Some(1);
        let files = [task_file("model.safetensors", FileStatus::Downloading, 50)];
        let metrics = BTreeMap::from([(
            "model.safetensors".to_owned(),
            FileTransferMetrics {
                speed_bytes_per_second: Some(10),
                eta_seconds: Some(5),
            },
        )]);

        for status in [TaskStatus::Verifying, TaskStatus::Completed] {
            task.status = status;
            let mut document = task_document(&task, &pull_input(), None, &files);
            merge_live_file_metrics(&mut document, &metrics);
            let detail = document_task_detail_mut(&mut document).unwrap();
            assert_eq!(detail.files[0].speed_bytes_per_second, None);
            assert_eq!(detail.files[0].eta_seconds, None);
        }
    }

    #[test]
    fn download_progress_buffer_keeps_only_latest_file_values() {
        let mut task = list_task(
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            Some("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            TaskStatus::Downloading,
        );
        task.bytes_total = Some(200);
        task.files_total = Some(2);
        let files = [
            task_file("first.bin", FileStatus::Pending, 0),
            task_file("second.bin", FileStatus::Pending, 0),
        ];
        let mut progress = DownloadProgressBuffer::new(&task, &files);

        progress.update_file(task_file("first.bin", FileStatus::Downloading, 10));
        progress.update_file(task_file("first.bin", FileStatus::Downloading, 20));
        progress.update_file(task_file("first.bin", FileStatus::Retrying, 0));
        progress.update_file(task_file("second.bin", FileStatus::Completed, 100));
        progress.update_aggregate(DownloadAggregateProgress {
            bytes_total: Some(200),
            bytes_completed: 120,
            files_total: Some(2),
            files_completed: 1,
            current_file: Some("first.bin".to_owned()),
            speed_bytes_per_second: Some(50),
            eta_seconds: Some(2),
        });
        progress.update_aggregate(DownloadAggregateProgress {
            bytes_total: Some(200),
            bytes_completed: 1,
            files_total: Some(2),
            files_completed: 0,
            current_file: Some("first.bin".to_owned()),
            speed_bytes_per_second: None,
            eta_seconds: None,
        });

        assert!(progress.has_changes());
        assert_eq!(progress.file_updates.len(), 2);
        assert_eq!(progress.file_updates["first.bin"].bytes_completed, 20);
        progress.mark_persisted();
        assert!(!progress.has_changes());
    }

    #[tokio::test]
    async fn task_stop_signal_does_not_poll_registry() {
        let (sender, mut receiver) = watch::channel(None);
        sender.send_replace(Some(TaskStatus::Canceled));

        assert_eq!(
            wait_for_task_stop_signal(&mut receiver).await.unwrap(),
            TaskStatus::Canceled
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn blocked_worker_delivery_cancels_and_reaps_before_returning() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let (mut child, request) = crate::worker_frames::stopped_worker_request().await;
        let (sender, mut stop) = watch::channel(None);
        {
            let mut delivery = std::pin::pin!(deliver_worker_request_or_stop(
                &mut child, &request, &mut stop,
            ));
            poll_fn(|cx| {
                assert!(delivery.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            sender.send_replace(Some(TaskStatus::Canceled));
            assert_eq!(
                timeout(Duration::from_secs(5), &mut delivery)
                    .await
                    .unwrap()
                    .unwrap(),
                Some(TaskStatus::Canceled)
            );
        }
        assert!(child.id().is_none());
        assert!(child.try_wait().unwrap().is_some());
    }
}
