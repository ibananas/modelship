use std::collections::{BTreeMap, HashMap};
use std::env;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration as StdDuration;

use fs2::FileExt;
use modelship_core::config::{ConfigError, ConfigStore};
use modelship_core::domain::{
    ChecksumKind, ErrorCode, FileProgressStatus, ModelId, ModelListStatus, ModelRef, ModelSource,
    TaskId, TaskStatus,
};
use modelship_core::ipc::{
    DisplayIdsParams, IPC_PROTOCOL_VERSION, ImportStatus, ImportSubmitParams, IpcMethod,
    IpcRequest, IpcResponse, IpcResponseKind, MAX_FRAME_LENGTH, ModelDisplayId, ModelInfoParams,
    ModelRemoveParams, ModelResolveParams, ModelsListParams, PullConfirmParams, PullSubmitParams,
    RemovedModelRegistration, SubmittedImport, TaskDisplayId, TaskFileProgress, TaskIdParams,
    TaskResolveParams, TaskRetryParams, read_json_frame, write_json_frame,
};
use modelship_core::output::{ModelInfoDocument, ModelListDocument, TaskInfoDocument};
use modelship_core::registry::{
    NewImportTask, NewModelFile, NewModelTask, NewTask, Registry, RegistryError,
    SourceAttemptStatus, SourceAttemptUpdate, TaskDetails, TaskProgress, TaskRecord,
    TaskTransition,
};
use modelship_core::worker_protocol::{
    WORKER_PROTOCOL_VERSION, WorkerEvent, WorkerEventKind, WorkerFile, WorkerOperation,
    WorkerRequest,
};
use nix::sys::signal::{Signal, killpg};
use nix::sys::statvfs::statvfs;
use nix::unistd::{Pid, Uid, setsid};
use serde::{Deserialize, Serialize};
use serde_json::json;
use signal_hook::consts::signal::SIGTERM;
use thiserror::Error;
use time::{Duration, OffsetDateTime};
use tokio::io::{AsyncBufRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, Semaphore, mpsc, watch};
use tokio::time::{Instant, interval, sleep, timeout};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use ulid::Ulid;

mod commit;
mod import;
pub mod v1;
mod v1_commit;
mod v1_export;
mod v1_import;
mod v1_receive;
mod v1_remote;
mod v1_storage;
mod worker_frames;

use commit::CommitError;

const SOCKET_NAME: &str = "daemon.sock";
const LOCK_NAME: &str = "daemon.lock";
const DATABASE_NAME: &str = "models.db";
const LOG_DIRECTORY: &str = "logs";
const LOG_FILE: &str = "modelshipd.log";
const MAX_LOG_BYTES: u64 = 10 * 1024 * 1024;
const MODEL_LIST_PAGE_SIZE: u32 = 256;
const RESOLUTION_PAGE_SIZE: u32 = 64;
const DISPLAY_ID_BATCH_SIZE: usize = 2_048;
const RESOLUTION_FRAME_HEADROOM: usize = 4 * 1024;
const PLAN_LIFETIME: StdDuration = StdDuration::from_secs(300);
const CANCEL_GRACE_PERIOD: StdDuration = StdDuration::from_secs(5);
const DAEMON_SHUTDOWN_TIMEOUT: StdDuration = StdDuration::from_secs(10);
const MIN_UPGRADE_IPC_PROTOCOL_VERSION: u32 = 1;
const FILE_PROGRESS_SNAPSHOT_EVENT: &str = "file_progress_snapshot";
const WATCH_SNAPSHOT_INTERVAL: StdDuration = StdDuration::from_millis(200);

#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("cannot determine ModelShip home")]
    HomeUnavailable,
    #[error("{operation} failed for {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    #[error("configuration failed: {0}")]
    Config(#[from] ConfigError),
    #[error("registry failed: {0}")]
    Registry(#[from] RegistryError),
    #[error("failed to create detached daemon session: {0}")]
    Detach(nix::Error),
    #[error("fake worker failed: {0}")]
    FakeWorker(String),
    #[error("cannot stop the running daemon: {0}")]
    Shutdown(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonOutcome {
    Stopped,
    AlreadyRunning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonShutdownOutcome {
    NotRunning,
    Stopped,
}

#[derive(Debug, Clone)]
pub struct FakeWorkerArgs {
    pub destination: PathBuf,
    pub daemon_lock: PathBuf,
    pub daemon_instance: String,
}

#[derive(Debug, Clone)]
struct DaemonPaths {
    home: PathBuf,
    socket: PathBuf,
    lock: PathBuf,
    database: PathBuf,
    log_directory: PathBuf,
    log_file: PathBuf,
}

impl DaemonPaths {
    fn discover(home: Option<PathBuf>) -> Result<Self, DaemonError> {
        let home = match home {
            Some(home) => home,
            None => ConfigStore::discover()?.home().to_path_buf(),
        };
        Ok(Self {
            socket: home.join(SOCKET_NAME),
            lock: home.join(LOCK_NAME),
            database: home.join(DATABASE_NAME),
            log_directory: home.join(LOG_DIRECTORY),
            log_file: home.join(LOG_DIRECTORY).join(LOG_FILE),
            home,
        })
    }

    fn prepare(&self) -> Result<(), DaemonError> {
        create_private_directory(&self.home)?;
        create_private_directory(&self.log_directory)
    }
}

#[derive(Debug, Clone)]
struct FakeSettings {
    total_bytes: u64,
    step_bytes: u64,
    interval: StdDuration,
    fail_at_bytes: Option<u64>,
    crash_at_bytes: Option<u64>,
    ignore_sigterm: bool,
}

impl FakeSettings {
    fn from_environment() -> Self {
        Self {
            total_bytes: env_u64("MODELSHIP_FAKE_TOTAL_BYTES").unwrap_or(1_048_576),
            step_bytes: env_u64("MODELSHIP_FAKE_STEP_BYTES")
                .unwrap_or(65_536)
                .max(1),
            interval: StdDuration::from_millis(
                env_u64("MODELSHIP_FAKE_INTERVAL_MS").unwrap_or(100),
            ),
            fail_at_bytes: env_u64("MODELSHIP_FAKE_FAIL_AT_BYTES"),
            crash_at_bytes: env_u64("MODELSHIP_FAKE_CRASH_AT_BYTES"),
            ignore_sigterm: env::var_os("MODELSHIP_FAKE_IGNORE_SIGTERM").is_some(),
        }
    }
}

#[derive(Debug, Clone)]
struct PendingPlan {
    model_id: ModelId,
    model_ref: ModelRef,
    source: ModelSource,
    requested_sources: Vec<ModelSource>,
    resolved_revision: String,
    final_path: PathBuf,
    files: Vec<NewModelFile>,
    expires_at: Instant,
}

#[derive(Debug)]
struct ExistingTaskRequest {
    model_id: ModelId,
    source: ModelSource,
    requested_revision: Option<String>,
    requested_sources: Vec<ModelSource>,
    resolved_revision: String,
    final_path: PathBuf,
    files: Option<Vec<NewModelFile>>,
    parent_task_id: Option<TaskId>,
}

#[derive(Debug)]
struct State {
    registry: Mutex<Registry>,
    paths: DaemonPaths,
    instance_id: String,
    running: Mutex<HashMap<TaskId, watch::Sender<bool>>>,
    snapshot_submission_locks: Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>,
    model_task_locks: Mutex<HashMap<ModelId, Arc<Mutex<()>>>>,
    live_progress: Mutex<HashMap<TaskId, LiveProgress>>,
    plans: Mutex<HashMap<String, PendingPlan>>,
    resolve_slots: Semaphore,
    scheduler_notify: Notify,
    task_notify: Notify,
    shutdown_notify: Notify,
    shutting_down: AtomicBool,
}

#[derive(Debug, Clone)]
struct LiveProgress {
    bytes_total: Option<i64>,
    bytes_downloaded: i64,
    files_total: Option<i64>,
    files_downloaded: i64,
    current_file: Option<String>,
    speed_bytes_per_second: Option<i64>,
    eta_seconds: Option<i64>,
    files: BTreeMap<String, TaskFileProgress>,
}

impl LiveProgress {
    fn from_task(task: &TaskRecord) -> Self {
        Self {
            bytes_total: task.bytes_total,
            bytes_downloaded: task.bytes_downloaded,
            files_total: task.files_total,
            files_downloaded: task.files_downloaded,
            current_file: task.current_file.clone(),
            speed_bytes_per_second: task.speed_bytes_per_second,
            eta_seconds: task.eta_seconds,
            files: BTreeMap::new(),
        }
    }

    fn update_from_task(&mut self, task: &TaskRecord) {
        self.bytes_total = task.bytes_total;
        self.bytes_downloaded = task.bytes_downloaded;
        self.files_total = task.files_total;
        self.files_downloaded = task.files_downloaded;
        self.current_file.clone_from(&task.current_file);
        self.speed_bytes_per_second = task.speed_bytes_per_second;
        self.eta_seconds = task.eta_seconds;
    }

    fn apply_to(&self, task: &mut TaskRecord) {
        task.bytes_total = self.bytes_total;
        task.bytes_downloaded = self.bytes_downloaded;
        task.files_total = self.files_total;
        task.files_downloaded = self.files_downloaded;
        task.current_file.clone_from(&self.current_file);
        task.speed_bytes_per_second = self.speed_bytes_per_second;
        task.eta_seconds = self.eta_seconds;
    }
}

impl State {
    fn notify_task_change(&self) {
        self.task_notify.notify_waiters();
    }

    async fn snapshot_submission_lock(&self, final_path: &Path) -> Arc<Mutex<()>> {
        Arc::clone(
            self.snapshot_submission_locks
                .lock()
                .await
                .entry(final_path.to_path_buf())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    async fn model_task_lock(&self, model_id: &ModelId) -> Arc<Mutex<()>> {
        Arc::clone(
            self.model_task_locks
                .lock()
                .await
                .entry(model_id.clone())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum FakeEvent {
    Progress {
        bytes_downloaded: u64,
        bytes_total: u64,
        current_file: String,
    },
    Completed {
        bytes_downloaded: u64,
        bytes_total: u64,
    },
    Error {
        code: String,
        message: String,
    },
}

#[derive(Debug, Clone)]
struct ResolvedSource {
    source: ModelSource,
    revision: String,
    files: Vec<WorkerFile>,
    total_bytes: Option<u64>,
}

#[derive(Debug, Clone)]
struct ResolutionFailure {
    source: ModelSource,
    error: WorkerFailure,
}

#[derive(Debug, Clone, Error)]
#[error("{message}")]
struct WorkerFailure {
    code: ErrorCode,
    message: String,
    retryable: bool,
    retry_after_seconds: Option<u64>,
    action: Option<String>,
}

/// Runs the local daemon until a shutdown request or process signal is received.
///
/// # Errors
///
/// Returns an error when bootstrap, Registry, socket, or recovery initialization fails.
pub async fn run_daemon(
    home: Option<PathBuf>,
    detach_session: bool,
) -> Result<DaemonOutcome, DaemonError> {
    if detach_session {
        setsid().map_err(DaemonError::Detach)?;
    }
    let paths = DaemonPaths::discover(home)?;
    paths.prepare()?;
    let instance_id = Ulid::new().to_string();
    let Some(_lock) = acquire_daemon_lock(&paths.lock, &instance_id)? else {
        return Ok(DaemonOutcome::AlreadyRunning);
    };
    initialize_logging(&paths.log_file)?;
    if paths.socket.exists() {
        fs::remove_file(&paths.socket).map_err(|source| DaemonError::Io {
            operation: "remove stale daemon socket",
            path: paths.socket.clone(),
            source,
        })?;
    }
    let registry = Registry::open(&paths.database)?;
    let state = Arc::new(State {
        registry: Mutex::new(registry),
        paths: paths.clone(),
        instance_id,
        running: Mutex::new(HashMap::new()),
        snapshot_submission_locks: Mutex::new(HashMap::new()),
        model_task_locks: Mutex::new(HashMap::new()),
        live_progress: Mutex::new(HashMap::new()),
        plans: Mutex::new(HashMap::new()),
        resolve_slots: Semaphore::new(2),
        scheduler_notify: Notify::new(),
        task_notify: Notify::new(),
        shutdown_notify: Notify::new(),
        shutting_down: AtomicBool::new(false),
    });
    recover_commit_journals(&state).await?;
    recover_stale(&state).await?;
    let listener = UnixListener::bind(&paths.socket).map_err(|source| DaemonError::Io {
        operation: "bind daemon socket",
        path: paths.socket.clone(),
        source,
    })?;
    fs::set_permissions(&paths.socket, fs::Permissions::from_mode(0o600)).map_err(|source| {
        DaemonError::Io {
            operation: "set daemon socket permissions",
            path: paths.socket.clone(),
            source,
        }
    })?;
    info!(socket = %paths.socket.display(), "daemon ready");

    let scheduler = tokio::spawn(scheduler_loop(Arc::clone(&state)));
    state.scheduler_notify.notify_one();
    let signal_state = Arc::clone(&state);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            request_shutdown(&signal_state);
        }
    });

    loop {
        if state.shutting_down.load(Ordering::SeqCst) {
            break;
        }
        tokio::select! {
            () = state.shutdown_notify.notified() => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _address)) => {
                        let connection_state = Arc::clone(&state);
                        tokio::spawn(async move {
                            if let Err(error) = handle_connection(stream, connection_state).await {
                                warn!(%error, "IPC connection failed");
                            }
                        });
                    }
                    Err(error) => warn!(%error, "failed to accept IPC connection"),
                }
            }
        }
    }
    state.scheduler_notify.notify_waiters();
    let running = state.running.lock().await;
    for sender in running.values() {
        let _ = sender.send(true);
    }
    drop(running);
    let _ = timeout(CANCEL_GRACE_PERIOD + StdDuration::from_secs(1), scheduler).await;
    drop(listener);
    if paths.socket.exists() {
        fs::remove_file(&paths.socket).map_err(|source| DaemonError::Io {
            operation: "remove daemon socket",
            path: paths.socket.clone(),
            source,
        })?;
    }
    info!("daemon stopped");
    Ok(DaemonOutcome::Stopped)
}

/// Stops the daemon associated with `home` without starting a new instance.
///
/// This is used by the offline installer before it replaces the daemon and
/// worker as one release unit. Active tasks must finish or be canceled first.
///
/// # Errors
///
/// Returns an error when the daemon cannot be queried, has active tasks, or
/// does not release its instance lock within the shutdown timeout.
pub async fn shutdown_daemon(home: Option<PathBuf>) -> Result<DaemonShutdownOutcome, DaemonError> {
    let paths = DaemonPaths::discover(home)?;
    let Some((protocol_version, response)) = request_existing_daemon(
        &paths,
        IpcMethod::ModelsList(ModelsListParams {
            status: ModelListStatus::Active,
            offset: 0,
            limit: Some(1),
        }),
    )
    .await?
    else {
        return Ok(DaemonShutdownOutcome::NotRunning);
    };
    match response {
        IpcResponseKind::ModelsList { document, .. } if document.models.is_empty() => {}
        IpcResponseKind::ModelsList { .. } => {
            return Err(DaemonError::Shutdown(
                "active tasks are still running; wait for them or cancel them before installing or uninstalling"
                    .to_owned(),
            ));
        }
        IpcResponseKind::Error { error } => {
            return Err(DaemonError::Shutdown(error.to_string()));
        }
        other => {
            return Err(DaemonError::Shutdown(format!(
                "unexpected active-task response: {other:?}"
            )));
        }
    }

    let Some(response) =
        send_existing_daemon_request(&paths, protocol_version, IpcMethod::DaemonShutdown).await?
    else {
        return Ok(DaemonShutdownOutcome::Stopped);
    };
    if response.protocol_version != protocol_version {
        return Err(DaemonError::Shutdown(format!(
            "daemon IPC protocol version mismatch: requested {protocol_version}, received {}",
            response.protocol_version
        )));
    }
    match response {
        IpcResponse {
            response: IpcResponseKind::Acknowledged,
            ..
        } => {}
        IpcResponse {
            response: IpcResponseKind::Error { error },
            ..
        } => {
            return Err(DaemonError::Shutdown(error.to_string()));
        }
        IpcResponse {
            response: other, ..
        } => {
            return Err(DaemonError::Shutdown(format!(
                "unexpected shutdown response: {other:?}"
            )));
        }
    }

    let started = Instant::now();
    while !daemon_lock_is_free(&paths.lock)? {
        if started.elapsed() >= DAEMON_SHUTDOWN_TIMEOUT {
            return Err(DaemonError::Shutdown(format!(
                "daemon did not release {} within {} seconds",
                paths.lock.display(),
                DAEMON_SHUTDOWN_TIMEOUT.as_secs()
            )));
        }
        sleep(StdDuration::from_millis(50)).await;
    }
    Ok(DaemonShutdownOutcome::Stopped)
}

async fn request_existing_daemon(
    paths: &DaemonPaths,
    method: IpcMethod,
) -> Result<Option<(u32, IpcResponseKind)>, DaemonError> {
    let Some(response) =
        send_existing_daemon_request(paths, IPC_PROTOCOL_VERSION, method.clone()).await?
    else {
        return Ok(None);
    };
    if response.protocol_version == IPC_PROTOCOL_VERSION {
        return Ok(Some((IPC_PROTOCOL_VERSION, response.response)));
    }
    if !is_upgrade_protocol_mismatch(&response) {
        return Err(DaemonError::Shutdown(format!(
            "daemon IPC protocol version mismatch: requested {IPC_PROTOCOL_VERSION}, received {}",
            response.protocol_version
        )));
    }
    let upgrade_protocol_version = response.protocol_version;

    let Some(response) =
        send_existing_daemon_request(paths, upgrade_protocol_version, method).await?
    else {
        return Ok(None);
    };
    if response.protocol_version != upgrade_protocol_version {
        return Err(DaemonError::Shutdown(format!(
            "upgrade daemon IPC protocol version mismatch: requested {upgrade_protocol_version}, received {}",
            response.protocol_version
        )));
    }
    Ok(Some((upgrade_protocol_version, response.response)))
}

fn is_upgrade_protocol_mismatch(response: &IpcResponse) -> bool {
    (MIN_UPGRADE_IPC_PROTOCOL_VERSION..IPC_PROTOCOL_VERSION).contains(&response.protocol_version)
        && matches!(
            response.response,
            IpcResponseKind::Error { ref error }
                if error.code == ErrorCode::ProtocolVersionMismatch
        )
}

async fn send_existing_daemon_request(
    paths: &DaemonPaths,
    protocol_version: u32,
    method: IpcMethod,
) -> Result<Option<IpcResponse>, DaemonError> {
    let Some(stream) = connect_existing_daemon(paths).await? else {
        return Ok(None);
    };
    let request_id = modelship_core::domain::RequestId::new();
    let request = IpcRequest {
        protocol_version,
        request_id: request_id.clone(),
        method,
    };
    let (read_half, mut write_half) = stream.into_split();
    write_json_frame(&mut write_half, &request)
        .await
        .map_err(|error| DaemonError::Shutdown(error.to_string()))?;
    let response = timeout(
        DAEMON_SHUTDOWN_TIMEOUT,
        read_json_frame::<_, IpcResponse>(&mut BufReader::new(read_half)),
    )
    .await
    .map_err(|_| DaemonError::Shutdown("daemon IPC response timed out".to_owned()))?
    .map_err(|error| DaemonError::Shutdown(error.to_string()))?
    .ok_or_else(|| DaemonError::Shutdown("daemon closed without a response".to_owned()))?;
    if response.request_id != request_id {
        return Err(DaemonError::Shutdown(
            "daemon IPC response request ID mismatch".to_owned(),
        ));
    }
    Ok(Some(response))
}

async fn connect_existing_daemon(paths: &DaemonPaths) -> Result<Option<UnixStream>, DaemonError> {
    let started = Instant::now();
    loop {
        if daemon_lock_is_free(&paths.lock)? {
            return Ok(None);
        }
        match UnixStream::connect(&paths.socket).await {
            Ok(stream) => return Ok(Some(stream)),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) && started.elapsed() < DAEMON_SHUTDOWN_TIMEOUT =>
            {
                sleep(StdDuration::from_millis(50)).await;
            }
            Err(source) => {
                return Err(DaemonError::Io {
                    operation: "connect to daemon socket",
                    path: paths.socket.clone(),
                    source,
                });
            }
        }
    }
}

fn daemon_lock_is_free(path: &Path) -> Result<bool, DaemonError> {
    let lock = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(lock) => lock,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(source) => {
            return Err(DaemonError::Io {
                operation: "open daemon lock for shutdown",
                path: path.to_path_buf(),
                source,
            });
        }
    };
    match lock.try_lock_exclusive() {
        Ok(()) => {
            FileExt::unlock(&lock).map_err(|source| DaemonError::Io {
                operation: "unlock daemon shutdown probe",
                path: path.to_path_buf(),
                source,
            })?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(source) => Err(DaemonError::Io {
            operation: "inspect daemon lock for shutdown",
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn request_shutdown(state: &State) {
    state.shutting_down.store(true, Ordering::SeqCst);
    // `notify_waiters` drops notifications sent before the select branch is
    // subscribed. A stored permit closes that check→subscribe race.
    state.shutdown_notify.notify_one();
}

async fn handle_connection(stream: UnixStream, state: Arc<State>) -> Result<(), String> {
    let peer = stream.peer_cred().map_err(|error| error.to_string())?;
    if peer.uid() != Uid::effective().as_raw() {
        return Err("rejected IPC connection from another user".to_owned());
    }
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let request = match read_json_frame::<_, IpcRequest>(&mut reader).await {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(error) => {
            let response = IpcResponse::error(
                modelship_core::domain::RequestId::new(),
                ErrorCode::InvalidArgument,
                error.to_string(),
                false,
                None,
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
            ErrorCode::ProtocolVersionMismatch,
            format!(
                "unsupported IPC protocol version {}; expected {IPC_PROTOCOL_VERSION}",
                request.protocol_version
            ),
            false,
            Some("Upgrade ModelShip CLI and daemon together.".to_owned()),
        );
        write_json_frame(&mut write_half, &response)
            .await
            .map_err(|error| error.to_string())?;
        return Ok(());
    }
    if let IpcMethod::TaskWatch(params) = request.method {
        return watch_task(
            request.request_id,
            params,
            &mut reader,
            &mut write_half,
            &state,
        )
        .await;
    }
    let response = route_request(request.request_id.clone(), request.method, &state).await;
    write_json_frame(&mut write_half, &response)
        .await
        .map_err(|error| error.to_string())
}

async fn route_request(
    request_id: modelship_core::domain::RequestId,
    method: IpcMethod,
    state: &Arc<State>,
) -> IpcResponse {
    let result = match method {
        IpcMethod::DaemonHealth => Ok(IpcResponseKind::Health {
            daemon_version: env!("CARGO_PKG_VERSION").to_owned(),
            daemon_pid: std::process::id(),
        }),
        IpcMethod::DaemonShutdown => {
            request_shutdown(state);
            Ok(IpcResponseKind::Acknowledged)
        }
        IpcMethod::PullSubmit(params) => submit_pull(state, params).await,
        IpcMethod::PullConfirm(params) => confirm_pull(state, params).await,
        IpcMethod::ImportSubmit(params) => submit_import(state, params).await,
        IpcMethod::ModelsList(params) => list_models(state, params).await,
        IpcMethod::ModelsResolve(params) => resolve_models(state, params).await,
        IpcMethod::ModelInfo(params) => model_info(state, params).await,
        IpcMethod::ModelRemove(params) => remove_model(state, params).await,
        IpcMethod::TasksResolve(params) => resolve_tasks(state, params).await,
        IpcMethod::IdsDisplay(params) => display_ids(state, params).await,
        IpcMethod::TaskInfo(params) => task_info(state, params).await,
        IpcMethod::TaskCancel(params) => cancel_task(state, params).await,
        IpcMethod::TaskRetry(params) => retry_task(state, params).await,
        IpcMethod::TaskWatch(_) => unreachable!("watch is handled before routing"),
    };
    match result {
        Ok(response) => IpcResponse::new(request_id, response),
        Err(error) => error_response(request_id, &error),
    }
}

async fn display_ids(
    state: &State,
    params: DisplayIdsParams,
) -> Result<IpcResponseKind, RequestError> {
    if params.model_ids.len() > DISPLAY_ID_BATCH_SIZE
        || params.task_ids.len() > DISPLAY_ID_BATCH_SIZE
    {
        return Err(invalid(format!(
            "display ID batches may contain at most {DISPLAY_ID_BATCH_SIZE} IDs of each type"
        )));
    }
    let registry = state.registry.lock().await;
    let model_display_ids = registry.display_model_ids(&params.model_ids)?;
    let task_display_ids = registry.display_task_ids(&params.task_ids)?;
    Ok(IpcResponseKind::DisplayIds {
        model_ids: params
            .model_ids
            .into_iter()
            .zip(model_display_ids)
            .map(|(model_id, display_id)| ModelDisplayId {
                model_id,
                display_id,
            })
            .collect(),
        task_ids: params
            .task_ids
            .into_iter()
            .zip(task_display_ids)
            .map(|(task_id, display_id)| TaskDisplayId {
                task_id,
                display_id,
            })
            .collect(),
    })
}

#[derive(Debug, Error)]
enum RequestError {
    #[error("{message}")]
    User { code: ErrorCode, message: String },
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("local filesystem operation failed: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Worker(#[from] WorkerFailure),
    #[error(transparent)]
    Import(#[from] import::ImportError),
}

fn invalid(message: impl Into<String>) -> RequestError {
    RequestError::User {
        code: ErrorCode::InvalidArgument,
        message: message.into(),
    }
}

fn error_response(
    request_id: modelship_core::domain::RequestId,
    error: &RequestError,
) -> IpcResponse {
    let (code, action) = match &error {
        RequestError::User { code, .. } => (*code, None),
        RequestError::Registry(RegistryError::ModelActive(task_id)) => (
            ErrorCode::StateConflict,
            Some(format!(
                "Wait for the task or run modelship task cancel {task_id}, then retry."
            )),
        ),
        RequestError::Registry(error) => (
            error.code(),
            Some("Inspect the Registry and daemon log before retrying.".to_owned()),
        ),
        RequestError::Config(error) => (error.code(), None),
        RequestError::Io(_) => (ErrorCode::PathNotWritable, None),
        RequestError::Worker(error) => (error.code, error.action.clone()),
        RequestError::Import(import::ImportError::Invalid(_)) => (ErrorCode::InvalidArgument, None),
        RequestError::Import(import::ImportError::Canceled) => (ErrorCode::WorkerCrashed, None),
        RequestError::Import(import::ImportError::Io { .. }) => (
            ErrorCode::IntegrityError,
            Some("Check that the model directory is readable and unchanged.".to_owned()),
        ),
    };
    let retryable = matches!(error, RequestError::Worker(error) if error.retryable);
    IpcResponse::error(request_id, code, error.to_string(), retryable, action)
}

#[allow(clippy::too_many_lines)]
async fn submit_import(
    state: &Arc<State>,
    params: ImportSubmitParams,
) -> Result<IpcResponseKind, RequestError> {
    if params.source != ModelSource::Local {
        return Err(invalid("model import only supports --source local"));
    }
    if params.assume_yes && !params.force {
        return Err(invalid("--yes requires --force"));
    }
    if params.force && !params.assume_yes {
        return Err(invalid(
            "non-interactive import replacement requires --force --yes",
        ));
    }
    if params.recursive && params.model.is_some() {
        return Err(invalid("--model cannot be used with --recursive"));
    }
    if params.copy && params.storage_root.is_none() {
        return Err(invalid("--copy requires a storage root"));
    }
    let root = params.path.clone();
    let recursive = params.recursive;
    let candidates = tokio::task::spawn_blocking(move || import::discover(&root, recursive))
        .await
        .map_err(|error| invalid(format!("import scanner stopped unexpectedly: {error}")))??;
    let storage_root = if params.copy {
        let requested = params
            .storage_root
            .as_ref()
            .expect("validated storage root");
        fs::create_dir_all(requested)?;
        Some(requested.canonicalize()?)
    } else {
        None
    };
    let mut imports = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let candidate = candidate.canonicalize()?;
        if candidate.to_str().is_none() {
            return Err(invalid(format!(
                "model directory path is not valid UTF-8: {}",
                candidate.display()
            )));
        }
        let name = local_model_name(params.model.as_deref(), &candidate)?;
        let model_ref = local_model_ref(&name, params.revision.as_deref())?;
        let task_id = TaskId::new_import();
        let (model_storage_root, provisional_final_path, lock_path) =
            if let Some(root) = &storage_root {
                let model_root = root.join("local").join(&name);
                (
                    root.clone(),
                    model_root.join(format!("pending-{}", task_id.as_str())),
                    model_root,
                )
            } else {
                let parent = candidate.parent().ok_or_else(|| {
                    invalid(format!(
                        "model directory has no parent: {}",
                        candidate.display()
                    ))
                })?;
                (parent.to_path_buf(), candidate.clone(), candidate.clone())
            };
        let snapshot_lock = state.snapshot_submission_lock(&lock_path).await;
        let _snapshot_guard = snapshot_lock.lock().await;
        let existing = if params.copy {
            state.registry.lock().await.find_local_model(&model_ref)?
        } else {
            state
                .registry
                .lock()
                .await
                .find_local_import(&model_ref, &candidate)?
        };
        let model_id = existing
            .as_ref()
            .map_or_else(ModelId::new, |model| model.model_id.clone());
        state
            .registry
            .lock()
            .await
            .create_import_task(&NewImportTask {
                model_id: model_id.clone(),
                existing_model_id: existing.as_ref().map(|model| model.model_id.clone()),
                task_id: task_id.clone(),
                model_ref,
                source_path: candidate.clone(),
                copy_mode: params.copy,
                force_replace: params.force && params.assume_yes,
                storage_root: model_storage_root,
                provisional_final_path,
                created_at: now_timestamp(),
            })?;
        state.notify_task_change();
        state.scheduler_notify.notify_one();
        imports.push(SubmittedImport {
            model_id,
            task_id,
            model: name,
            source_path: candidate,
            status: if existing.is_some() {
                ImportStatus::Updated
            } else {
                ImportStatus::Created
            },
        });
    }
    Ok(IpcResponseKind::ImportSubmitted { imports })
}

fn local_model_name(explicit: Option<&str>, path: &Path) -> Result<String, RequestError> {
    let raw = explicit.map_or_else(
        || {
            path.file_name()
                .and_then(OsStr::to_str)
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("cannot infer model name from {}", path.display())))
        },
        |value| Ok(value.strip_prefix("local/").unwrap_or(value).to_owned()),
    )?;
    if raw.contains('/') || raw.contains('@') {
        return Err(invalid(
            "local model name must be one path component without '/' or '@'",
        ));
    }
    let parsed: ModelRef = format!("local/{raw}")
        .parse()
        .map_err(|error: modelship_core::domain::DomainError| invalid(error.to_string()))?;
    Ok(parsed.repository)
}

fn local_model_ref(name: &str, revision: Option<&str>) -> Result<ModelRef, RequestError> {
    let value = revision.map_or_else(
        || format!("local/{name}"),
        |revision| format!("local/{name}@{revision}"),
    );
    value
        .parse()
        .map_err(|error: modelship_core::domain::DomainError| invalid(error.to_string()))
}

fn publish_import_copy(
    storage_root: &Path,
    name: &str,
    revision: &str,
    source: &Path,
    files: &[NewModelFile],
) -> Result<(PathBuf, PathBuf, bool), RequestError> {
    let final_path = storage_root.join("local").join(name).join(revision);
    if final_path == source {
        return Ok((final_path, storage_root.to_path_buf(), false));
    }
    if final_path.exists() {
        commit::verify_snapshot(&final_path, files).map_err(commit_failure)?;
        return Ok((final_path, storage_root.to_path_buf(), false));
    }
    let staging_root = storage_root
        .join(".modelship-staging")
        .join(format!("stg_{}", Ulid::new()));
    let staging = staging_root.join("local").join("snapshot");
    let publish = (|| {
        import::copy_snapshot(source, &staging, files)?;
        commit::verify_snapshot(&staging, files).map_err(commit_failure)?;
        let parent = final_path
            .parent()
            .ok_or_else(|| invalid("managed import path has no parent"))?;
        fs::create_dir_all(parent)?;
        fs::rename(&staging, &final_path)?;
        Ok::<(), RequestError>(())
    })();
    let _ = fs::remove_dir_all(&staging_root);
    publish?;
    Ok((final_path, storage_root.to_path_buf(), true))
}

#[allow(clippy::too_many_lines)]
async fn submit_pull(
    state: &Arc<State>,
    params: PullSubmitParams,
) -> Result<IpcResponseKind, RequestError> {
    validate_pull_options(params.assume_yes, params.force)?;
    if params.source == Some(ModelSource::Local) {
        return Err(invalid("model pull does not support --source local"));
    }
    let model_ref = parse_pull_model_ref(&params.model_ref, params.revision)?;
    fs::create_dir_all(&params.storage_root)?;
    let storage_root = params.storage_root.canonicalize()?;
    let config = ConfigStore::from_home(state.paths.home.clone()).load()?;
    let requested_sources = params
        .source
        .map_or(config.pull.sources, |source| vec![source]);
    let explicit_source = params.source.is_some();
    let (resolved, resolution_failures) =
        resolve_sources(state, &model_ref, &requested_sources, explicit_source).await?;
    let source = resolved.source;
    let resolved_revision = resolved.revision.clone();
    let final_path = storage_root
        .join(source.to_string())
        .join(&model_ref.namespace)
        .join(&model_ref.repository)
        .join(&resolved_revision);
    let snapshot_submission_lock = state.snapshot_submission_lock(&final_path).await;
    let _snapshot_submission_guard = snapshot_submission_lock.lock().await;
    let manifest = registry_manifest(&resolved.files, resolved.total_bytes, false)?;

    let existing = state.registry.lock().await.find_snapshot(
        source,
        &model_ref,
        &resolved_revision,
        &final_path,
    )?;
    if let Some(model) = existing {
        let current = state
            .registry
            .lock()
            .await
            .task_details(&model.latest_task_id)?;
        if current.task.status.is_active() {
            if current.task.requested_revision != model_ref.revision
                || current.task.requested_sources != requested_sources
            {
                return Err(RegistryError::StateConflict(current.task.task_id).into());
            }
            return Ok(IpcResponseKind::PullSubmitted {
                model_id: model.model_id,
                task_id: current.task.task_id,
            });
        }
        let snapshot_available = model.verification_status
            == modelship_core::domain::VerificationStatus::Verified
            && final_path.is_dir();
        let restored_task_id = state
            .registry
            .lock()
            .await
            .model_details(&model.model_id)?
            .tasks
            .iter()
            .find(|task| {
                task.status == TaskStatus::Completed
                    && task.current_source == Some(source)
                    && task.resolved_revision == resolved_revision
                    && task.final_path == final_path
            })
            .map(|task| task.task_id.clone());
        if model.removed_at.is_some()
            && snapshot_available
            && !(params.force && params.assume_yes)
            && let Some(restored_task_id) = restored_task_id
        {
            state
                .registry
                .lock()
                .await
                .restore_model_registration(&model.model_id, &now_timestamp())?;
            state.notify_task_change();
            return Ok(IpcResponseKind::PullSubmitted {
                model_id: model.model_id,
                task_id: restored_task_id,
            });
        }
        if snapshot_available && !(params.force && params.assume_yes) {
            let plan_token = format!("plan_{}", Ulid::new());
            state.plans.lock().await.insert(
                plan_token.clone(),
                PendingPlan {
                    model_id: model.model_id.clone(),
                    model_ref,
                    source,
                    requested_sources,
                    resolved_revision,
                    final_path: final_path.clone(),
                    files: manifest,
                    expires_at: Instant::now() + PLAN_LIFETIME,
                },
            );
            return Ok(IpcResponseKind::ConfirmationRequired {
                model_id: model.model_id,
                final_path,
                plan_token,
                expires_in_seconds: PLAN_LIFETIME.as_secs(),
            });
        }
        return create_existing_model_task(
            state,
            ExistingTaskRequest {
                model_id: model.model_id,
                source,
                requested_revision: model_ref.revision,
                requested_sources,
                resolved_revision,
                final_path,
                files: Some(manifest),
                parent_task_id: None,
            },
        )
        .await;
    }
    create_new_model_task(
        state,
        model_ref,
        resolved_revision,
        requested_sources,
        source,
        storage_root,
        final_path,
        resolved.files,
        resolved.total_bytes,
        resolution_failures,
    )
    .await
}

fn validate_pull_options(assume_yes: bool, force: bool) -> Result<(), RequestError> {
    if assume_yes && !force {
        return Err(invalid("--yes requires --force"));
    }
    Ok(())
}

async fn confirm_pull(
    state: &Arc<State>,
    params: PullConfirmParams,
) -> Result<IpcResponseKind, RequestError> {
    let plan = state
        .plans
        .lock()
        .await
        .remove(&params.plan_token)
        .ok_or_else(|| RequestError::User {
            code: ErrorCode::PullPlanExpired,
            message: "pull confirmation plan was not found or already used".to_owned(),
        })?;
    if Instant::now() > plan.expires_at {
        return Err(RequestError::User {
            code: ErrorCode::PullPlanExpired,
            message: "pull confirmation plan expired".to_owned(),
        });
    }
    let current = state.registry.lock().await.find_snapshot(
        plan.source,
        &plan.model_ref,
        &plan.resolved_revision,
        &plan.final_path,
    )?;
    if current.as_ref().map(|model| &model.model_id) != Some(&plan.model_id) {
        return Err(RequestError::User {
            code: ErrorCode::PullPlanExpired,
            message: "pull target changed after confirmation was requested".to_owned(),
        });
    }
    create_existing_model_task(
        state,
        ExistingTaskRequest {
            model_id: plan.model_id,
            source: plan.source,
            requested_revision: plan.model_ref.revision,
            requested_sources: plan.requested_sources,
            resolved_revision: plan.resolved_revision,
            final_path: plan.final_path,
            files: Some(plan.files),
            parent_task_id: None,
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn create_new_model_task(
    state: &Arc<State>,
    model_ref: ModelRef,
    resolved_revision: String,
    requested_sources: Vec<ModelSource>,
    source: ModelSource,
    storage_root: PathBuf,
    final_path: PathBuf,
    files: Vec<WorkerFile>,
    total_bytes: Option<u64>,
    resolution_failures: Vec<ResolutionFailure>,
) -> Result<IpcResponseKind, RequestError> {
    let model_id = ModelId::new();
    let task_id = TaskId::new();
    let staging_key = format!("stg_{}", Ulid::new());
    let temp_path = staging_path(&storage_root, &staging_key, source);
    let created_at = now_timestamp();
    let manifest = registry_manifest(&files, total_bytes, false)?;
    let mut registry = state.registry.lock().await;
    registry.create_model_with_task(&NewModelTask {
        model_id: model_id.clone(),
        task_id: task_id.clone(),
        model_ref,
        resolved_revision,
        requested_sources,
        actual_source: source,
        storage_root,
        final_path,
        staging_key,
        temp_path: Some(temp_path),
        files: manifest,
        created_at: created_at.clone(),
    })?;
    for (index, failure) in resolution_failures.iter().enumerate() {
        registry.update_source_attempt(
            &task_id,
            &SourceAttemptUpdate {
                attempt_number: i64::try_from(index + 1)
                    .map_err(|_| invalid("too many source attempts"))?,
                source: failure.source,
                status: SourceAttemptStatus::Failed,
                started_at: Some(created_at.clone()),
                finished_at: Some(created_at.clone()),
                error_code: Some(failure.error.code),
                error_message: Some(failure.error.message.clone()),
                fallback: true,
            },
        )?;
    }
    let selected_attempt = i64::try_from(resolution_failures.len() + 1)
        .map_err(|_| invalid("too many source attempts"))?;
    registry.update_source_attempt(
        &task_id,
        &SourceAttemptUpdate {
            attempt_number: selected_attempt,
            source,
            status: SourceAttemptStatus::Pending,
            started_at: None,
            finished_at: None,
            error_code: None,
            error_message: None,
            fallback: !resolution_failures.is_empty(),
        },
    )?;
    registry.append_event(
        &task_id,
        "source_selected",
        &json!({
            "source": source,
            "attempt_number": selected_attempt,
            "fallback": !resolution_failures.is_empty(),
        }),
        &created_at,
    )?;
    drop(registry);
    state.notify_task_change();
    state.scheduler_notify.notify_one();
    Ok(IpcResponseKind::PullSubmitted { model_id, task_id })
}

async fn resolve_sources(
    state: &Arc<State>,
    model_ref: &ModelRef,
    requested_sources: &[ModelSource],
    explicit_source: bool,
) -> Result<(ResolvedSource, Vec<ResolutionFailure>), RequestError> {
    if use_fake_worker() {
        let settings = FakeSettings::from_environment();
        let revision = model_ref
            .revision
            .clone()
            .unwrap_or_else(|| "fake-main".to_owned());
        validate_resolved_revision(&revision)?;
        return Ok((
            ResolvedSource {
                source: requested_sources[0],
                revision,
                files: vec![WorkerFile {
                    relative_path: "payload.bin".to_owned(),
                    size_bytes: Some(settings.total_bytes),
                    checksum_kind: ChecksumKind::None,
                    checksum_value: None,
                    source_etag: None,
                }],
                total_bytes: Some(settings.total_bytes),
            },
            Vec::new(),
        ));
    }
    let _permit = state
        .resolve_slots
        .acquire()
        .await
        .map_err(|_| WorkerFailure {
            code: ErrorCode::WorkerStartFailed,
            message: "resolve worker pool is shutting down".to_owned(),
            retryable: false,
            retry_after_seconds: None,
            action: Some("Restart the ModelShip daemon and retry.".to_owned()),
        })?;
    let mut failures = Vec::new();
    for (index, source) in requested_sources.iter().copied().enumerate() {
        match resolve_source_with_retries(state, source, model_ref).await {
            Ok(resolved) => return Ok((resolved, failures)),
            Err(error) => {
                let has_fallback = !explicit_source && index + 1 < requested_sources.len();
                if !has_fallback || !allows_fallback(error.code) {
                    return Err(error.into());
                }
                failures.push(ResolutionFailure { source, error });
            }
        }
    }
    Err(WorkerFailure {
        code: ErrorCode::ModelNotFound,
        message: "model was not found in configured sources".to_owned(),
        retryable: false,
        retry_after_seconds: None,
        action: Some("Check the model reference or specify --source.".to_owned()),
    }
    .into())
}

async fn resolve_source_with_retries(
    state: &State,
    source: ModelSource,
    model_ref: &ModelRef,
) -> Result<ResolvedSource, WorkerFailure> {
    let delays = retry_delays();
    for default_delay in delays {
        match resolve_source_once(state, source, model_ref).await {
            Ok(resolved) => return Ok(resolved),
            Err(error) if error.retryable => {
                let delay = error
                    .retry_after_seconds
                    .map_or(default_delay, StdDuration::from_secs);
                sleep(delay).await;
            }
            Err(error) => return Err(error),
        }
    }
    resolve_source_once(state, source, model_ref).await
}

async fn resolve_source_once(
    state: &State,
    source: ModelSource,
    model_ref: &ModelRef,
) -> Result<ResolvedSource, WorkerFailure> {
    let request_id = format!("req_{}", Ulid::new());
    let request = WorkerRequest {
        protocol_version: WORKER_PROTOCOL_VERSION,
        request_id: request_id.clone(),
        operation: WorkerOperation::Resolve {
            source,
            namespace: model_ref.namespace.clone(),
            repository: model_ref.repository.clone(),
            revision: model_ref.revision.clone(),
        },
    };
    let mut child = spawn_python_worker(state, &request).await?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| worker_protocol_failure("worker stdout was not captured"))?;
    let mut reader = BufReader::new(stdout);
    let mut expected_sequence = 0;
    let mut ready = false;
    let result = loop {
        match read_json_frame::<_, WorkerEvent>(&mut reader).await {
            Ok(Some(event)) => {
                validate_worker_event(&event, &request_id, expected_sequence)?;
                expected_sequence += 1;
                match event.event {
                    WorkerEventKind::Ready { .. } if !ready => ready = true,
                    WorkerEventKind::Resolved {
                        revision,
                        files,
                        total_bytes,
                    } if ready => {
                        if files.is_empty() {
                            break Err(worker_protocol_failure(
                                "resolve worker returned an empty revision or manifest",
                            ));
                        }
                        validate_resolved_revision(&revision)?;
                        break Ok(ResolvedSource {
                            source,
                            revision,
                            files,
                            total_bytes,
                        });
                    }
                    WorkerEventKind::Error {
                        code,
                        message,
                        retryable,
                        retry_after_seconds,
                        action,
                    } => {
                        break Err(WorkerFailure {
                            code,
                            message,
                            retryable,
                            retry_after_seconds,
                            action,
                        });
                    }
                    _ => {
                        break Err(worker_protocol_failure(
                            "resolve worker emitted an event in an invalid order",
                        ));
                    }
                }
            }
            Ok(None) => break Err(worker_crashed("resolve worker closed without a result")),
            Err(error) => break Err(worker_protocol_failure(error.to_string())),
        }
    };
    if result.is_err() {
        terminate_worker(&mut child).await;
    } else {
        let status = child
            .wait()
            .await
            .map_err(|error| worker_crashed(error.to_string()))?;
        if !status.success() {
            return Err(worker_crashed(format!(
                "resolve worker exited with {status}"
            )));
        }
    }
    result
}

async fn spawn_python_worker(
    state: &State,
    request: &WorkerRequest,
) -> Result<Child, WorkerFailure> {
    let mut child = start_python_worker(state)?;
    if let Err(error) = deliver_python_worker_request(&mut child, request).await {
        terminate_worker(&mut child).await;
        return Err(error);
    }
    Ok(child)
}

fn start_python_worker(state: &State) -> Result<Child, WorkerFailure> {
    let executable = worker_python_executable();
    let mut command = Command::new(executable);
    command
        .args(["-m", "modelship_worker"])
        .env("PYTHONUNBUFFERED", "1")
        .env("HF_HUB_DISABLE_XET", "1")
        .env("MODELSHIP_DAEMON_LOCK", &state.paths.lock)
        .env("MODELSHIP_DAEMON_INSTANCE", &state.instance_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    command.process_group(0).kill_on_drop(true);
    command.spawn().map_err(|error| WorkerFailure {
        code: ErrorCode::WorkerStartFailed,
        message: format!("failed to start Python worker: {error}"),
        retryable: false,
        retry_after_seconds: None,
        action: Some(
            "Install the worker from requirements.lock or set MODELSHIP_WORKER_PYTHON.".to_owned(),
        ),
    })
}

async fn deliver_python_worker_request(
    child: &mut Child,
    request: &WorkerRequest,
) -> Result<(), WorkerFailure> {
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| worker_protocol_failure("worker stdin was not captured"))?;
    let mut frame =
        serde_json::to_vec(request).map_err(|error| worker_protocol_failure(error.to_string()))?;
    frame.push(b'\n');
    timeout(StdDuration::from_secs(10), stdin.write_all(&frame))
        .await
        .map_err(|_| worker_crashed("worker request write timed out"))?
        .map_err(|error| worker_crashed(error.to_string()))?;
    timeout(StdDuration::from_secs(10), stdin.shutdown())
        .await
        .map_err(|_| worker_crashed("worker request shutdown timed out"))?
        .map_err(|error| worker_crashed(error.to_string()))?;
    Ok(())
}

async fn deliver_python_worker_request_or_cancel(
    child: &mut Child,
    request: &WorkerRequest,
    cancel: &mut watch::Receiver<bool>,
) -> Result<bool, WorkerFailure> {
    let result = if *cancel.borrow() {
        Ok(true)
    } else {
        tokio::select! {
            biased;
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    Ok(true)
                } else {
                    Err(worker_protocol_failure("task cancellation control closed"))
                }
            }
            delivered = deliver_python_worker_request(child, request) => delivered.map(|()| false),
        }
    };
    if !matches!(result, Ok(false)) {
        terminate_worker(child).await;
    }
    result
}

pub(crate) fn worker_python_executable() -> std::ffi::OsString {
    resolve_worker_python(
        env::var_os("MODELSHIP_WORKER_PYTHON"),
        env::current_exe().ok().as_deref(),
    )
}

fn resolve_worker_python(
    explicit: Option<std::ffi::OsString>,
    daemon: Option<&Path>,
) -> std::ffi::OsString {
    if let Some(executable) = explicit {
        return executable;
    }
    if let Some(bin_directory) = daemon.and_then(Path::parent) {
        let installed = bin_directory.join("../lib/modelship/venv/bin/python3");
        if installed.is_file() {
            return installed.into_os_string();
        }
    }
    "python3".into()
}

fn validate_worker_event(
    event: &WorkerEvent,
    request_id: &str,
    expected_sequence: u64,
) -> Result<(), WorkerFailure> {
    if event.protocol_version != WORKER_PROTOCOL_VERSION {
        return Err(worker_protocol_failure(format!(
            "worker protocol version {} does not match daemon version {}",
            event.protocol_version, WORKER_PROTOCOL_VERSION
        )));
    }
    if event.request_id != request_id || event.sequence != expected_sequence {
        return Err(worker_protocol_failure(
            "worker event request ID or sequence mismatch",
        ));
    }
    Ok(())
}

fn worker_protocol_failure(message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        code: ErrorCode::WorkerProtocolError,
        message: message.into(),
        retryable: false,
        retry_after_seconds: None,
        action: Some(
            "Restart ModelShip after an upgrade; reinstall matching daemon and worker files if the error persists."
                .to_owned(),
        ),
    }
}

fn validate_resolved_revision(revision: &str) -> Result<(), WorkerFailure> {
    if matches!(
        Path::new(revision).components().collect::<Vec<_>>().as_slice(),
        [std::path::Component::Normal(component)] if *component == OsStr::new(revision)
    ) {
        Ok(())
    } else {
        Err(worker_protocol_failure(
            "resolve worker returned an unsafe resolved revision",
        ))
    }
}

fn worker_crashed(message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        code: ErrorCode::WorkerCrashed,
        message: message.into(),
        retryable: true,
        retry_after_seconds: None,
        action: Some("Inspect the daemon log and retry the task.".to_owned()),
    }
}

fn allows_fallback(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::ModelNotFound
            | ErrorCode::RevisionNotFound
            | ErrorCode::NetworkError
            | ErrorCode::RateLimited
            | ErrorCode::ServerError
    )
}

fn retry_delays() -> [StdDuration; 3] {
    retry_delays_from(env::var("MODELSHIP_RETRY_DELAYS_MS").ok().as_deref())
}

fn retry_delays_from(value: Option<&str>) -> [StdDuration; 3] {
    let configured = value
        .and_then(|value| {
            value
                .split(',')
                .map(str::parse::<u64>)
                .collect::<Result<Vec<_>, _>>()
                .ok()
        })
        .filter(|values| values.len() == 3);
    let values = configured.unwrap_or_else(|| vec![2_000, 5_000, 10_000]);
    values
        .try_into()
        .map(|values: [u64; 3]| values.map(StdDuration::from_millis))
        .unwrap_or([
            StdDuration::from_secs(2),
            StdDuration::from_secs(5),
            StdDuration::from_secs(10),
        ])
}

fn use_fake_worker() -> bool {
    env::var_os("MODELSHIP_USE_FAKE_WORKER").is_some()
}

fn worker_file_to_registry(
    file: &WorkerFile,
    verified: bool,
) -> Result<NewModelFile, RequestError> {
    let size = file.size_bytes.ok_or_else(|| {
        RequestError::Worker(WorkerFailure {
            code: ErrorCode::IntegrityError,
            message: format!("source manifest has no size for {}", file.relative_path),
            retryable: false,
            retry_after_seconds: None,
            action: Some(
                "Report the source metadata incompatibility and choose another source.".to_owned(),
            ),
        })
    })?;
    Ok(NewModelFile {
        relative_path: file.relative_path.clone(),
        size_bytes: i64::try_from(size).map_err(|_| invalid("manifest file size overflow"))?,
        checksum_kind: file.checksum_kind,
        checksum_value: file.checksum_value.clone(),
        source_etag: file.source_etag.clone(),
        verified,
    })
}

fn registry_manifest(
    files: &[WorkerFile],
    expected_total: Option<u64>,
    verified: bool,
) -> Result<Vec<NewModelFile>, RequestError> {
    let manifest = files
        .iter()
        .map(|file| worker_file_to_registry(file, verified))
        .collect::<Result<Vec<_>, _>>()?;
    let total = manifest.iter().try_fold(0_u64, |sum, file| {
        let size = u64::try_from(file.size_bytes).map_err(|_| invalid("negative manifest size"))?;
        sum.checked_add(size)
            .ok_or_else(|| invalid("manifest total size overflow"))
    })?;
    if expected_total.is_some_and(|expected| expected != total) {
        return Err(WorkerFailure {
            code: ErrorCode::IntegrityError,
            message: "source manifest total does not match its file sizes".to_owned(),
            retryable: false,
            retry_after_seconds: None,
            action: Some("Choose another source or report the source metadata issue.".to_owned()),
        }
        .into());
    }
    Ok(manifest)
}

async fn create_existing_model_task(
    state: &Arc<State>,
    input: ExistingTaskRequest,
) -> Result<IpcResponseKind, RequestError> {
    let ExistingTaskRequest {
        model_id,
        source,
        requested_revision,
        requested_sources,
        resolved_revision,
        final_path,
        files,
        parent_task_id,
    } = input;
    let model_task_lock = state.model_task_lock(&model_id).await;
    let _model_task_guard = model_task_lock.lock().await;
    let model = state.registry.lock().await.model_details(&model_id)?.model;
    let task_id = TaskId::new();
    let staging_key = format!("stg_{}", Ulid::new());
    let temp_path = staging_path(&model.storage_root, &staging_key, source);
    state
        .registry
        .lock()
        .await
        .create_task_for_model(&NewTask {
            task_id: task_id.clone(),
            model_id: model_id.clone(),
            parent_task_id,
            staging_key,
            source,
            requested_revision,
            requested_sources,
            temp_path: Some(temp_path),
            resolved_revision,
            final_path,
            files,
            created_at: now_timestamp(),
        })?;
    state.notify_task_change();
    state.scheduler_notify.notify_one();
    Ok(IpcResponseKind::PullSubmitted { model_id, task_id })
}

fn parse_pull_model_ref(value: &str, revision: Option<String>) -> Result<ModelRef, RequestError> {
    let mut model_ref = ModelRef::from_str(value).map_err(|error| RequestError::User {
        code: ErrorCode::InvalidModelRef,
        message: error.to_string(),
    })?;
    if let Some(revision) = revision {
        if model_ref.revision.is_some() {
            return Err(invalid(
                "revision must be provided either in the model reference or with --revision",
            ));
        }
        model_ref = ModelRef::from_str(&format!(
            "{}/{}@{revision}",
            model_ref.namespace, model_ref.repository
        ))
        .map_err(|error| RequestError::User {
            code: ErrorCode::InvalidModelRef,
            message: error.to_string(),
        })?;
    }
    Ok(model_ref)
}

fn staging_path(storage_root: &Path, staging_key: &str, source: ModelSource) -> PathBuf {
    storage_root
        .join(".modelship-staging")
        .join(staging_key)
        .join(source.to_string())
        .join("snapshot")
}

fn validated_staging_root(storage_root: &Path, staging_key: &str) -> Result<PathBuf, RequestError> {
    let key_path = Path::new(staging_key);
    if !staging_key.starts_with("stg_")
        || staging_key.len() <= 4
        || !matches!(
            key_path.components().collect::<Vec<_>>().as_slice(),
            [std::path::Component::Normal(_)]
        )
    {
        return Err(commit_failure(CommitError::UnsafePath(
            storage_root.join(".modelship-staging").join(staging_key),
        )));
    }
    Ok(storage_root.join(".modelship-staging").join(staging_key))
}

async fn list_models(
    state: &State,
    params: ModelsListParams,
) -> Result<IpcResponseKind, RequestError> {
    let limit = params.limit.unwrap_or(MODEL_LIST_PAGE_SIZE);
    if limit == 0 || limit > MODEL_LIST_PAGE_SIZE {
        return Err(invalid(format!(
            "model list page limit must be between 1 and {MODEL_LIST_PAGE_SIZE}"
        )));
    }
    let fetch_limit = limit
        .checked_add(1)
        .ok_or_else(|| invalid("model list page limit overflow"))?;
    let mut models =
        state
            .registry
            .lock()
            .await
            .list_models_page(params.status, params.offset, fetch_limit)?;
    let limit_usize = usize::try_from(limit)
        .map_err(|_| invalid("model list page limit is not supported on this platform"))?;
    let has_next = models.len() > limit_usize;
    if has_next {
        models.truncate(limit_usize);
    }
    let next_offset = if has_next {
        Some(
            params
                .offset
                .checked_add(u64::from(limit))
                .ok_or_else(|| invalid("model list offset overflow"))?,
        )
    } else {
        None
    };
    Ok(IpcResponseKind::ModelsList {
        document: ModelListDocument::new(models),
        next_offset,
    })
}

async fn resolve_models(
    state: &State,
    params: ModelResolveParams,
) -> Result<IpcResponseKind, RequestError> {
    let limit = resolution_page_limit(params.limit, "model")?;
    let fetch_limit = limit
        .checked_add(1)
        .ok_or_else(|| invalid("model resolution page limit overflow"))?;
    let candidates = state.registry.lock().await.model_candidates(
        &params.selector,
        params.offset,
        fetch_limit,
    )?;
    let (candidates, next_offset) = finish_model_resolution_page(candidates, params.offset, limit)?;
    Ok(IpcResponseKind::ModelCandidates {
        candidates,
        next_offset,
    })
}

async fn resolve_tasks(
    state: &State,
    params: TaskResolveParams,
) -> Result<IpcResponseKind, RequestError> {
    let limit = resolution_page_limit(params.limit, "task")?;
    let fetch_limit = limit
        .checked_add(1)
        .ok_or_else(|| invalid("task resolution page limit overflow"))?;
    let task_ids = state.registry.lock().await.task_id_candidates(
        &params.selector,
        params.offset,
        fetch_limit,
    )?;
    let (task_ids, next_offset) =
        finish_resolution_page(task_ids, params.offset, limit, "task resolution")?;
    Ok(IpcResponseKind::TaskCandidates {
        task_ids,
        next_offset,
    })
}

fn resolution_page_limit(limit: Option<u32>, subject: &str) -> Result<u32, RequestError> {
    let limit = limit.unwrap_or(RESOLUTION_PAGE_SIZE);
    if limit == 0 || limit > RESOLUTION_PAGE_SIZE {
        return Err(invalid(format!(
            "{subject} resolution page limit must be between 1 and {RESOLUTION_PAGE_SIZE}"
        )));
    }
    Ok(limit)
}

fn finish_resolution_page<T>(
    mut candidates: Vec<T>,
    offset: u64,
    limit: u32,
    subject: &str,
) -> Result<(Vec<T>, Option<u64>), RequestError> {
    let limit_usize = usize::try_from(limit).map_err(|_| {
        invalid(format!(
            "{subject} page limit is not supported on this platform"
        ))
    })?;
    let has_next = candidates.len() > limit_usize;
    if has_next {
        candidates.truncate(limit_usize);
    }
    let next_offset = if has_next {
        Some(
            offset
                .checked_add(u64::from(limit))
                .ok_or_else(|| invalid(format!("{subject} offset overflow")))?,
        )
    } else {
        None
    };
    Ok((candidates, next_offset))
}

fn finish_model_resolution_page(
    mut candidates: Vec<modelship_core::registry::ModelCandidate>,
    offset: u64,
    limit: u32,
) -> Result<(Vec<modelship_core::registry::ModelCandidate>, Option<u64>), RequestError> {
    let limit_usize = usize::try_from(limit)
        .map_err(|_| invalid("model resolution page limit is not supported on this platform"))?;
    let mut has_next = candidates.len() > limit_usize;
    if has_next {
        candidates.truncate(limit_usize);
    }

    loop {
        let next_offset = if has_next {
            let count = u64::try_from(candidates.len())
                .map_err(|_| invalid("model resolution page size is too large"))?;
            Some(
                offset
                    .checked_add(count)
                    .ok_or_else(|| invalid("model resolution offset overflow"))?,
            )
        } else {
            None
        };
        let response = IpcResponseKind::ModelCandidates {
            candidates: candidates.clone(),
            next_offset,
        };
        let encoded = serde_json::to_vec(&response).map_err(|error| {
            RegistryError::InvalidData(format!("cannot encode model candidates: {error}"))
        })?;
        if encoded.len() <= MAX_FRAME_LENGTH - RESOLUTION_FRAME_HEADROOM {
            return Ok((candidates, next_offset));
        }
        if candidates.len() <= 1 {
            return Err(RegistryError::InvalidData(
                "one model candidate exceeds the IPC frame limit".to_owned(),
            )
            .into());
        }
        candidates.pop();
        has_next = true;
    }
}

async fn model_info(
    state: &State,
    params: ModelInfoParams,
) -> Result<IpcResponseKind, RequestError> {
    let registry = state.registry.lock().await;
    let model_id = if let Ok(model_id) = ModelId::from_str(&params.model) {
        model_id
    } else {
        let model_ref = ModelRef::from_str(&params.model).map_err(|error| RequestError::User {
            code: ErrorCode::InvalidModelRef,
            message: error.to_string(),
        })?;
        let matches = registry.find_model_ids(&model_ref)?;
        match matches.as_slice() {
            [model_id] => model_id.clone(),
            [] => {
                return Err(RequestError::User {
                    code: ErrorCode::ModelNotFoundLocal,
                    message: format!("local model not found: {model_ref}"),
                });
            }
            _ => {
                return Err(invalid(
                    "model reference matches multiple local models; use model_id",
                ));
            }
        }
    };
    let mut details = registry.model_details(&model_id)?;
    if details.model.removed_at.is_some() {
        return Err(RequestError::User {
            code: ErrorCode::ModelNotFoundLocal,
            message: format!("local model not found: {model_id}"),
        });
    }
    if details.tasks.first().is_some_and(|task| {
        task.current_source == Some(ModelSource::Local) && task.status.is_active()
    }) {
        "calculating".clone_into(&mut details.model.resolved_revision);
        details.content_digest_kind = None;
        details.content_digest = None;
    }
    Ok(IpcResponseKind::ModelInfo {
        document: ModelInfoDocument::new(details),
    })
}

async fn remove_model(
    state: &Arc<State>,
    params: ModelRemoveParams,
) -> Result<IpcResponseKind, RequestError> {
    let model_task_lock = state.model_task_lock(&params.model_id).await;
    let _model_task_guard = model_task_lock.lock().await;
    let removed_at = now_timestamp();
    let model = state.registry.lock().await.remove_model_registration(
        &params.model_id,
        &params.expected_latest_task_id,
        params.expected_state_version,
        &removed_at,
    )?;
    let name = if model.actual_source == ModelSource::Local {
        model.repository.clone()
    } else {
        format!("{}/{}", model.namespace, model.repository)
    };
    let path_existed = model.final_path.exists();
    state.notify_task_change();
    Ok(IpcResponseKind::ModelRemoved {
        model: RemovedModelRegistration {
            model_id: model.model_id,
            model: name,
            source: model.actual_source,
            revision: model.resolved_revision,
            final_path: model.final_path,
            size_bytes: model.size_bytes,
            removed_at,
            path_existed,
            files_deleted: false,
        },
    })
}

async fn task_info(state: &State, params: TaskIdParams) -> Result<IpcResponseKind, RequestError> {
    let details =
        selected_task_details(state, &params.task_id, params.expected_model_id.as_ref()).await?;
    Ok(IpcResponseKind::TaskInfo {
        document: TaskInfoDocument::new(details),
    })
}

fn ensure_expected_latest_task(
    registry: &Registry,
    details: &TaskDetails,
    expected_model_id: Option<&ModelId>,
) -> Result<(), RequestError> {
    let Some(expected_model_id) = expected_model_id else {
        return Ok(());
    };
    if details.task.model_id != *expected_model_id {
        return Err(RegistryError::StateConflict(details.task.task_id.clone()).into());
    }
    let model = registry.model_details(expected_model_id)?.model;
    if model.latest_task_id != details.task.task_id {
        return Err(RegistryError::StateConflict(details.task.task_id.clone()).into());
    }
    Ok(())
}

async fn selected_task_details(
    state: &State,
    task_id: &TaskId,
    expected_model_id: Option<&ModelId>,
) -> Result<TaskDetails, RequestError> {
    let registry = state.registry.lock().await;
    let details = registry.task_details(task_id)?;
    ensure_expected_latest_task(&registry, &details, expected_model_id)?;
    Ok(details)
}

async fn cancel_task(
    state: &Arc<State>,
    params: TaskIdParams,
) -> Result<IpcResponseKind, RequestError> {
    let task_id = params.task_id;
    let expected_model_id = params.expected_model_id;
    loop {
        let details = selected_task_details(state, &task_id, expected_model_id.as_ref()).await?;
        match details.task.status {
            TaskStatus::Canceled => return Ok(task_snapshot_response(details)),
            TaskStatus::Completed | TaskStatus::Failed => {
                return Err(invalid(format!(
                    "cannot cancel task in {} state",
                    details.task.status
                )));
            }
            TaskStatus::Queued => {
                let result =
                    transition(state, &details.task, TaskStatus::Canceled, None, None).await;
                if matches!(result, Err(RegistryError::StateConflict(_))) {
                    continue;
                }
                result?;
                return Ok(task_snapshot_response(
                    selected_task_details(state, &task_id, expected_model_id.as_ref()).await?,
                ));
            }
            TaskStatus::Resolving | TaskStatus::Downloading | TaskStatus::Verifying => {
                let sender = state.running.lock().await.get(&task_id).cloned();
                if let Some(sender) = sender {
                    let _ = sender.send(true);
                    let deadline = Instant::now() + CANCEL_GRACE_PERIOD + StdDuration::from_secs(1);
                    while Instant::now() < deadline {
                        let current =
                            selected_task_details(state, &task_id, expected_model_id.as_ref())
                                .await?;
                        if current.task.status == TaskStatus::Canceled {
                            return Ok(task_snapshot_response(current));
                        }
                        sleep(StdDuration::from_millis(50)).await;
                    }
                    return Err(RequestError::User {
                        code: ErrorCode::DaemonUnavailable,
                        message: "worker cancellation did not finish in time".to_owned(),
                    });
                }
                transition(state, &details.task, TaskStatus::Canceled, None, None).await?;
                return Ok(task_snapshot_response(
                    selected_task_details(state, &task_id, expected_model_id.as_ref()).await?,
                ));
            }
        }
    }
}

async fn retry_task(
    state: &Arc<State>,
    params: TaskRetryParams,
) -> Result<IpcResponseKind, RequestError> {
    let TaskRetryParams {
        task_id: parent_task_id,
        restart,
        expected_model_id,
    } = params;
    let model_id = state
        .registry
        .lock()
        .await
        .task_details(&parent_task_id)?
        .task
        .model_id;
    let model_task_lock = state.model_task_lock(&model_id).await;
    let _model_task_guard = model_task_lock.lock().await;
    let (details, source, model) = {
        let registry = state.registry.lock().await;
        let details = registry.task_details(&parent_task_id)?;
        ensure_expected_latest_task(&registry, &details, expected_model_id.as_ref())?;
        if details.task.status != TaskStatus::Failed {
            return Err(invalid("only failed tasks can be retried"));
        }
        let source = details
            .task
            .current_source
            .ok_or_else(|| invalid("failed task has no source"))?;
        let model_details = registry.model_details(&model_id)?;
        if let Some(active_task) = model_details
            .tasks
            .iter()
            .find(|task| task.status.is_active())
        {
            return Err(RegistryError::StateConflict(active_task.task_id.clone()).into());
        }
        (details, source, model_details.model)
    };
    let staging_key = if restart {
        let unresolved_journal = commit::load_journals(&model.storage_root)
            .map_err(commit_failure)?
            .into_iter()
            .any(|(_, journal)| journal.task_id == parent_task_id);
        if unresolved_journal {
            return Err(commit_failure(CommitError::InvalidJournal {
                path: model.storage_root.join(".modelship-journal"),
                message: "failed task still has an unresolved commit journal".to_owned(),
            }));
        }
        let old_snapshot = staging_path(&model.storage_root, &details.task.staging_key, source);
        if details.task.temp_path.as_deref() != Some(old_snapshot.as_path()) {
            return Err(commit_failure(CommitError::UnsafePath(old_snapshot)));
        }
        let old_root = validated_staging_root(&model.storage_root, &details.task.staging_key)?;
        match old_root.symlink_metadata() {
            Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {
                fs::remove_dir_all(&old_root)?;
            }
            Ok(_) => return Err(commit_failure(CommitError::UnsafePath(old_root))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(RequestError::Io(error)),
        }
        format!("stg_{}", Ulid::new())
    } else {
        details.task.staging_key.clone()
    };
    let task_id = TaskId::new();
    let temp_path = staging_path(&model.storage_root, &staging_key, source);
    state
        .registry
        .lock()
        .await
        .create_task_for_model(&NewTask {
            task_id: task_id.clone(),
            model_id: model_id.clone(),
            parent_task_id: Some(parent_task_id),
            staging_key,
            source,
            requested_revision: details.task.requested_revision,
            requested_sources: details.task.requested_sources,
            temp_path: Some(temp_path),
            resolved_revision: details.task.resolved_revision,
            final_path: details.task.final_path,
            files: None,
            created_at: now_timestamp(),
        })?;
    state.notify_task_change();
    state.scheduler_notify.notify_one();
    Ok(IpcResponseKind::PullSubmitted { model_id, task_id })
}

fn task_snapshot_response(details: TaskDetails) -> IpcResponseKind {
    let last_event_seq = details.events.last().map_or(0, |event| event.event_seq);
    IpcResponseKind::TaskSnapshot {
        task: details,
        files: Vec::new(),
        last_event_seq,
    }
}

async fn load_task_snapshot(
    state: &State,
    task_id: &TaskId,
    expected_model_id: Option<&ModelId>,
) -> Result<(TaskDetails, Vec<TaskFileProgress>), RequestError> {
    let registry = state.registry.lock().await;
    let mut details = registry.task_details(task_id)?;
    ensure_expected_latest_task(&registry, &details, expected_model_id)?;
    let manifest = registry.task_files(task_id)?;
    drop(registry);

    let mut files = restored_file_progress(&details, &manifest)?;
    if details.task.status.is_active()
        && let Some(progress) = state.live_progress.lock().await.get(task_id).cloned()
    {
        progress.apply_to(&mut details.task);
        files = merge_file_progress(&manifest, &files, progress.files.values().cloned())?;
    }
    Ok((details, files))
}

fn restored_file_progress(
    details: &TaskDetails,
    manifest: &[NewModelFile],
) -> Result<Vec<TaskFileProgress>, RegistryError> {
    let completed = details.task.status == TaskStatus::Completed;
    let base = manifest.iter().map(|file| TaskFileProgress {
        relative_path: file.relative_path.clone(),
        bytes_downloaded: if completed { file.size_bytes } else { 0 },
        bytes_total: Some(file.size_bytes),
        status: if completed {
            FileProgressStatus::Completed
        } else {
            FileProgressStatus::Pending
        },
        speed_bytes_per_second: None,
        eta_seconds: None,
    });
    let mut files = merge_file_progress(manifest, &[], base)?;
    if let Some(event) = details
        .events
        .iter()
        .rev()
        .find(|event| event.event_type == FILE_PROGRESS_SNAPSHOT_EVENT)
    {
        let stored = serde_json::from_value::<Vec<TaskFileProgress>>(
            event.payload.get("files").cloned().ok_or_else(|| {
                RegistryError::InvalidData("file progress snapshot has no files".to_owned())
            })?,
        )
        .map_err(|error| {
            RegistryError::InvalidData(format!("invalid file progress snapshot: {error}"))
        })?;
        files = merge_file_progress(manifest, &files, stored)?;
    }
    Ok(files)
}

fn merge_file_progress(
    manifest: &[NewModelFile],
    current: &[TaskFileProgress],
    updates: impl IntoIterator<Item = TaskFileProgress>,
) -> Result<Vec<TaskFileProgress>, RegistryError> {
    let mut merged = current
        .iter()
        .cloned()
        .map(|file| (file.relative_path.clone(), file))
        .collect::<BTreeMap<_, _>>();
    for update in updates {
        let manifest_file = manifest
            .iter()
            .find(|file| file.relative_path == update.relative_path)
            .ok_or_else(|| {
                RegistryError::InvalidData(format!(
                    "file progress references unknown path: {}",
                    update.relative_path
                ))
            })?;
        validate_task_file_progress(&update, manifest_file).map_err(|message| {
            RegistryError::InvalidData(format!("invalid file progress: {message}"))
        })?;
        let update = if let Some(previous) = merged.get(&update.relative_path) {
            let mut merged_update = update;
            if merged_update.bytes_total == previous.bytes_total
                && merged_update.bytes_downloaded < previous.bytes_downloaded
            {
                merged_update.bytes_downloaded = previous.bytes_downloaded;
            }
            merged_update
        } else {
            update
        };
        merged.insert(update.relative_path.clone(), update);
    }
    Ok(manifest
        .iter()
        .filter_map(|file| merged.remove(&file.relative_path))
        .collect())
}

fn validate_task_file_progress(
    progress: &TaskFileProgress,
    manifest: &NewModelFile,
) -> Result<(), String> {
    if progress.bytes_total != Some(manifest.size_bytes) {
        return Err(format!(
            "{} total does not match manifest",
            progress.relative_path
        ));
    }
    if progress.bytes_downloaded < 0 || progress.bytes_downloaded > manifest.size_bytes {
        return Err(format!(
            "{} downloaded bytes are out of range",
            progress.relative_path
        ));
    }
    if matches!(
        progress.status,
        FileProgressStatus::Cached | FileProgressStatus::Completed
    ) && progress.bytes_downloaded != manifest.size_bytes
    {
        return Err(format!(
            "{} is complete but its byte count is incomplete",
            progress.relative_path
        ));
    }
    if progress
        .speed_bytes_per_second
        .is_some_and(|value| value < 0)
        || progress.eta_seconds.is_some_and(|value| value < 0)
    {
        return Err(format!("{} has a negative metric", progress.relative_path));
    }
    Ok(())
}

async fn watch_task<W>(
    request_id: modelship_core::domain::RequestId,
    params: TaskIdParams,
    reader: &mut (impl AsyncBufRead + Unpin),
    writer: &mut W,
    state: &Arc<State>,
) -> Result<(), String>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut last_snapshot = None;
    let mut last_sent = None;
    let mut discarded = [0_u8; 1];
    loop {
        if let Some(sent_at) = last_sent {
            let elapsed = Instant::now().duration_since(sent_at);
            if elapsed < WATCH_SNAPSHOT_INTERVAL {
                sleep(WATCH_SNAPSHOT_INTERVAL - elapsed).await;
            }
        }
        let (details, files) =
            match load_task_snapshot(state, &params.task_id, params.expected_model_id.as_ref())
                .await
            {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    let response = error_response(request_id, &error);
                    write_json_frame(writer, &response)
                        .await
                        .map_err(|write_error| write_error.to_string())?;
                    return Ok(());
                }
            };
        if last_snapshot.as_ref() != Some(&(details.clone(), files.clone())) {
            let terminal = details.task.status.is_terminal();
            let last_event_seq = details.events.last().map_or(0, |event| event.event_seq);
            let response = IpcResponse::new(
                request_id.clone(),
                IpcResponseKind::TaskSnapshot {
                    task: details.clone(),
                    files: files.clone(),
                    last_event_seq,
                },
            );
            write_json_frame(writer, &response)
                .await
                .map_err(|error| error.to_string())?;
            last_sent = Some(Instant::now());
            last_snapshot = Some((details, files));
            if terminal {
                return Ok(());
            }
        }
        tokio::select! {
            read = reader.read(&mut discarded) => {
                match read {
                    Ok(0) => return Ok(()),
                    Ok(_) => {}
                    Err(error) => return Err(error.to_string()),
                }
            }
            () = state.task_notify.notified() => {}
            () = sleep(StdDuration::from_millis(500)) => {}
        }
    }
}

async fn scheduler_loop(state: Arc<State>) {
    loop {
        if state.shutting_down.load(Ordering::SeqCst) {
            break;
        }
        if let Err(error) = recover_stale(&state).await {
            error!(%error, "stale task recovery failed");
        }
        let task = match state.registry.lock().await.next_queued_task() {
            Ok(task) => task,
            Err(error) => {
                error!(%error, "FIFO query failed");
                None
            }
        };
        if let Some(task) = task {
            run_task(Arc::clone(&state), task).await;
            continue;
        }
        tokio::select! {
            () = state.scheduler_notify.notified() => {}
            () = sleep(StdDuration::from_secs(1)) => {}
        }
    }
}

async fn run_task(state: Arc<State>, queued: TaskRecord) {
    let (cancel_sender, mut cancel_receiver) = watch::channel(false);
    state
        .running
        .lock()
        .await
        .insert(queued.task_id.clone(), cancel_sender);
    let result = run_task_inner(&state, &queued, &mut cancel_receiver).await;
    state.running.lock().await.remove(&queued.task_id);
    if let Err(error) = result {
        error!(task_id = %queued.task_id, %error, "task runner failed");
        let details = { state.registry.lock().await.task_details(&queued.task_id) };
        if let Ok(details) = details
            && details.task.status.is_active()
        {
            mark_live_files(&state, &queued.task_id, FileProgressStatus::Failed).await;
            let _ = persist_live_file_progress(&state, &queued.task_id).await;
            if details.task.current_source == Some(ModelSource::Local) || use_fake_worker() {
                let _ = set_source_attempt(
                    &state,
                    &details.task,
                    SourceAttemptStatus::Failed,
                    Some(error.to_string()),
                )
                .await;
            } else {
                let _ = set_current_source_attempt(
                    &state,
                    &details.task,
                    SourceAttemptStatus::Failed,
                    Some(WorkerFailure {
                        code: request_failure_code(&error),
                        message: error.to_string(),
                        retryable: false,
                        retry_after_seconds: None,
                        action: None,
                    }),
                )
                .await;
            }
            let _ = transition(
                &state,
                &details.task,
                TaskStatus::Failed,
                Some(request_failure_code(&error)),
                Some(error.to_string()),
            )
            .await;
        }
    }
    state.live_progress.lock().await.remove(&queued.task_id);
    state.notify_task_change();
}

#[allow(clippy::too_many_lines)]
async fn run_task_inner(
    state: &Arc<State>,
    queued: &TaskRecord,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), RequestError> {
    if queued.current_source == Some(ModelSource::Local) {
        run_import_task_inner(state, queued, cancel).await
    } else if use_fake_worker() {
        run_fake_task_inner(state, queued, cancel).await
    } else {
        run_python_task_inner(state, queued, cancel).await
    }
}

#[allow(clippy::too_many_lines)]
async fn run_import_task_inner(
    state: &Arc<State>,
    queued: &TaskRecord,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), RequestError> {
    let mut task = queued.clone();
    let job = state
        .registry
        .lock()
        .await
        .import_job(&task.task_id)?
        .ok_or_else(|| invalid("local import task has no durable job metadata"))?;
    task.state_version = transition(state, &task, TaskStatus::Resolving, None, None).await?;
    task.status = TaskStatus::Resolving;
    set_source_attempt(state, &task, SourceAttemptStatus::Running, None).await?;
    if *cancel.borrow() {
        set_source_attempt(
            state,
            &task,
            SourceAttemptStatus::Failed,
            Some("task canceled".to_owned()),
        )
        .await?;
        transition(state, &task, TaskStatus::Canceled, None, None).await?;
        return Ok(());
    }
    task.state_version = transition(state, &task, TaskStatus::Verifying, None, None).await?;
    task.status = TaskStatus::Verifying;

    let canceled = Arc::new(AtomicBool::new(false));
    let scan_canceled = Arc::clone(&canceled);
    let scan_path = job.source_path.clone();
    let (progress_sender, mut progress_receiver) = mpsc::unbounded_channel();
    let mut scanner_handle = tokio::task::spawn_blocking(move || {
        import::scan_with_progress(
            &scan_path,
            |progress| {
                let _ = progress_sender.send(progress);
            },
            || scan_canceled.load(Ordering::Relaxed),
        )
    });
    let mut last_persist = Instant::now() - StdDuration::from_secs(1);
    let mut progress_open = true;
    let scan_result = loop {
        tokio::select! {
            result = &mut scanner_handle => {
                break result
                    .map_err(|error| invalid(format!("import scanner stopped unexpectedly: {error}")))?;
            }
            progress = progress_receiver.recv(), if progress_open => {
                if let Some(progress) = progress {
                    task.bytes_total = Some(to_i64(progress.bytes_total, "import total bytes")?);
                    task.bytes_downloaded = to_i64(progress.bytes_hashed, "import hashed bytes")?;
                    task.files_total = Some(i64::try_from(progress.files_total)
                        .map_err(|_| invalid("import file count overflow"))?);
                    task.files_downloaded = i64::try_from(progress.files_hashed)
                        .map_err(|_| invalid("import file count overflow"))?;
                    task.current_file = progress.current_file;
                    publish_live_progress(state, &task).await;
                    if last_persist.elapsed() >= StdDuration::from_secs(1)
                        || task.bytes_total == Some(task.bytes_downloaded)
                    {
                        persist_task_progress(state, &mut task).await?;
                        last_persist = Instant::now();
                    }
                } else {
                    progress_open = false;
                }
            }
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    canceled.store(true, Ordering::Relaxed);
                }
            }
        }
    };
    let scanned = match scan_result {
        Ok(snapshot) => snapshot,
        Err(import::ImportError::Canceled) => {
            set_source_attempt(
                state,
                &task,
                SourceAttemptStatus::Failed,
                Some("task canceled".to_owned()),
            )
            .await?;
            transition(state, &task, TaskStatus::Canceled, None, None).await?;
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    if *cancel.borrow() {
        set_source_attempt(
            state,
            &task,
            SourceAttemptStatus::Failed,
            Some("task canceled".to_owned()),
        )
        .await?;
        transition(state, &task, TaskStatus::Canceled, None, None).await?;
        return Ok(());
    }
    task.bytes_total = Some(to_i64(scanned.size_bytes, "import total bytes")?);
    task.bytes_downloaded = task.bytes_total.unwrap_or(0);
    task.files_total = Some(
        i64::try_from(scanned.files.len()).map_err(|_| invalid("import file count overflow"))?,
    );
    task.files_downloaded = task.files_total.unwrap_or(0);
    task.current_file = None;
    publish_live_progress(state, &task).await;
    persist_task_progress(state, &mut task).await?;

    let details = state.registry.lock().await.model_details(&task.model_id)?;
    let pending_revision = format!("pending-{}", task.task_id.as_str());
    let existing = details.model.resolved_revision != pending_revision;
    let legacy_revision = format!("sha256-{}", scanned.content_sha256);
    if existing
        && details.model.resolved_revision == scanned.revision
        && details
            .content_digest
            .as_deref()
            .is_some_and(|digest| digest != scanned.content_sha256)
    {
        return Err(WorkerFailure {
            code: ErrorCode::IntegrityError,
            message: format!(
                "local commit ID collision for revision {}",
                scanned.revision
            ),
            retryable: false,
            retry_after_seconds: None,
            action: Some(
                "Keep both full SHA-256 digests and choose a longer commit ID.".to_owned(),
            ),
        }
        .into());
    }
    let unchanged = existing
        && (details.content_digest.as_deref() == Some(scanned.content_sha256.as_str())
            || details.model.resolved_revision == legacy_revision
            || (details.content_digest.is_none()
                && details.model.resolved_revision == scanned.revision));
    if existing && !unchanged && !job.force_replace {
        return Err(RequestError::User {
            code: ErrorCode::InteractionRequired,
            message: format!(
                "local model at {} changed; use --force --yes to update its registration",
                job.source_path.display()
            ),
        });
    }

    let name = details.model.repository;
    let desired_final_path = if job.copy_mode {
        job.storage_root
            .join("local")
            .join(&name)
            .join(&scanned.revision)
    } else {
        job.source_path.clone()
    };
    let snapshot_lock = state.snapshot_submission_lock(&desired_final_path).await;
    let _snapshot_guard = snapshot_lock.lock().await;
    let (final_path, storage_root, published) = if job.copy_mode {
        publish_import_copy(
            &job.storage_root,
            &name,
            &scanned.revision,
            &job.source_path,
            &scanned.files,
        )?
    } else {
        (job.source_path, job.storage_root, false)
    };
    let completion = state.registry.lock().await.complete_import_task(
        &task,
        &scanned.revision,
        &scanned.content_sha256,
        &storage_root,
        &final_path,
        &scanned.files,
        &now_timestamp(),
    );
    if let Err(error) = completion {
        if published {
            let _ = fs::remove_dir_all(&final_path);
        }
        return Err(error.into());
    }
    state.notify_task_change();
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn run_fake_task_inner(
    state: &Arc<State>,
    queued: &TaskRecord,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), RequestError> {
    let mut task = queued.clone();
    task.state_version = transition(state, &task, TaskStatus::Resolving, None, None).await?;
    task.status = TaskStatus::Resolving;
    set_source_attempt(state, &task, SourceAttemptStatus::Running, None).await?;
    if *cancel.borrow() {
        transition(state, &task, TaskStatus::Canceled, None, None).await?;
        return Ok(());
    }
    let registry = state.registry.lock().await;
    let files = registry.task_files(&task.task_id)?;
    let storage_root = registry.model_details(&task.model_id)?.model.storage_root;
    drop(registry);
    let destination = task
        .temp_path
        .clone()
        .ok_or_else(|| invalid("task has no staging path"))?;
    fs::create_dir_all(&destination)?;
    task.state_version = transition(state, &task, TaskStatus::Downloading, None, None).await?;
    task.status = TaskStatus::Downloading;
    initialize_live_file_progress(state, &task, &files).await;
    let mut child = spawn_fake_worker(state, &destination)?;
    state.registry.lock().await.append_event(
        &task.task_id,
        "worker_started",
        &json!({"pid": child.id()}),
        &now_timestamp(),
    )?;
    state.notify_task_change();
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| invalid("fake worker stdout was not captured"))?;
    let mut reader = worker_frames::WorkerFrames::new(BufReader::new(stdout));
    let mut heartbeat = interval(StdDuration::from_secs(5));
    heartbeat.tick().await;
    let mut completed = false;
    let mut worker_error = None;
    let mut last_persist = Instant::now() - StdDuration::from_secs(1);
    loop {
        tokio::select! {
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    terminate_worker(&mut child).await;
                    persist_live_file_progress(state, &task.task_id).await?;
                    set_source_attempt(
                        state,
                        &task,
                        SourceAttemptStatus::Failed,
                        Some("task canceled".to_owned()),
                    ).await?;
                    transition(state, &task, TaskStatus::Canceled, None, None).await?;
                    return Ok(());
                }
            }
            _ = heartbeat.tick() => {
                task.state_version = update_progress(
                    state,
                    &task,
                    task.bytes_total,
                    task.bytes_downloaded,
                    task.current_file.clone(),
                ).await?;
                last_persist = Instant::now();
            }
            event = reader.next::<FakeEvent>() => {
                match event {
                    Ok(Some(FakeEvent::Progress { bytes_downloaded, bytes_total, current_file })) => {
                        let downloaded = i64::try_from(bytes_downloaded)
                            .map_err(|_| invalid("fake worker progress overflow"))?;
                        let total = i64::try_from(bytes_total)
                            .map_err(|_| invalid("fake worker total overflow"))?;
                        task.bytes_downloaded = downloaded;
                        task.bytes_total = Some(total);
                        task.current_file = Some(current_file.clone());
                        publish_live_progress(state, &task).await;
                        let file = worker_file_progress(
                            &files,
                            current_file.clone(),
                            bytes_downloaded,
                            Some(bytes_total),
                            FileProgressStatus::Downloading,
                            None,
                            None,
                        )?;
                        publish_live_file_progress(state, &task, file).await;
                        if last_persist.elapsed() >= StdDuration::from_secs(1) {
                            task.state_version = update_progress(
                                state,
                                &task,
                                Some(total),
                                downloaded,
                                Some(current_file),
                            ).await?;
                            last_persist = Instant::now();
                        }
                    }
                    Ok(Some(FakeEvent::Completed { bytes_downloaded, bytes_total })) => {
                        let downloaded = i64::try_from(bytes_downloaded)
                            .map_err(|_| invalid("fake worker progress overflow"))?;
                        let total = i64::try_from(bytes_total)
                            .map_err(|_| invalid("fake worker total overflow"))?;
                        task.bytes_downloaded = downloaded;
                        task.bytes_total = Some(total);
                        task.current_file = Some("payload.bin".to_owned());
                        publish_live_progress(state, &task).await;
                        let file = worker_file_progress(
                            &files,
                            "payload.bin".to_owned(),
                            bytes_downloaded,
                            Some(bytes_total),
                            FileProgressStatus::Completed,
                            None,
                            None,
                        )?;
                        publish_live_file_progress(state, &task, file).await;
                        task.state_version = update_progress(
                            state,
                            &task,
                            Some(total),
                            downloaded,
                            task.current_file.clone(),
                        ).await?;
                        completed = true;
                        break;
                    }
                    Ok(Some(FakeEvent::Error { code, message })) => {
                        worker_error = Some((code, message));
                        break;
                    }
                    Ok(None) => break,
                    Err(error) => {
                        worker_error = Some(("WORKER_PROTOCOL_ERROR".to_owned(), error.to_string()));
                        break;
                    }
                }
            }
        }
    }
    let status = child.wait().await?;
    state.registry.lock().await.append_event(
        &task.task_id,
        "worker_exited",
        &json!({"success": status.success(), "status": status.to_string()}),
        &now_timestamp(),
    )?;
    state.notify_task_change();
    if !completed || !status.success() {
        let (code, message) = worker_error.unwrap_or_else(|| {
            (
                "WORKER_CRASHED".to_owned(),
                format!("fake worker exited with {status}"),
            )
        });
        mark_live_files(state, &task.task_id, FileProgressStatus::Failed).await;
        persist_live_file_progress(state, &task.task_id).await?;
        set_source_attempt(
            state,
            &task,
            SourceAttemptStatus::Failed,
            Some(message.clone()),
        )
        .await?;
        transition(
            state,
            &task,
            TaskStatus::Failed,
            Some(if code == "WORKER_PROTOCOL_ERROR" {
                ErrorCode::WorkerProtocolError
            } else {
                ErrorCode::WorkerCrashed
            }),
            Some(message),
        )
        .await?;
        return Ok(());
    }
    persist_live_file_progress(state, &task.task_id).await?;
    transition_to_verifying(state, &mut task, &files).await?;
    if *cancel.borrow() {
        transition(state, &task, TaskStatus::Canceled, None, None).await?;
        return Ok(());
    }
    verify_and_commit_snapshot(state, &mut task, &storage_root, &destination, &files).await?;
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn run_python_task_inner(
    state: &Arc<State>,
    queued: &TaskRecord,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), RequestError> {
    let mut task = queued.clone();
    task.state_version = transition(state, &task, TaskStatus::Resolving, None, None).await?;
    task.status = TaskStatus::Resolving;
    set_current_source_attempt(state, &task, SourceAttemptStatus::Running, None).await?;
    if *cancel.borrow() {
        transition(state, &task, TaskStatus::Canceled, None, None).await?;
        return Ok(());
    }
    let mut model = state.registry.lock().await.model_details(&task.model_id)?;
    let mut files = state.registry.lock().await.task_files(&task.task_id)?;
    let mut destination = task
        .temp_path
        .clone()
        .ok_or_else(|| invalid("task has no staging path"))?;
    loop {
        fs::create_dir_all(&destination)?;
        preflight_disk_space(&destination, &files)?;
        task.state_version = transition(state, &task, TaskStatus::Downloading, None, None).await?;
        task.status = TaskStatus::Downloading;
        match run_download_with_retries(
            state,
            &mut task,
            &model.model,
            &files,
            &destination,
            cancel,
        )
        .await?
        {
            WorkerRunOutcome::Canceled => {
                persist_live_file_progress(state, &task.task_id).await?;
                set_current_source_attempt(
                    state,
                    &task,
                    SourceAttemptStatus::Failed,
                    Some(WorkerFailure {
                        code: ErrorCode::WorkerCrashed,
                        message: "task canceled".to_owned(),
                        retryable: false,
                        retry_after_seconds: None,
                        action: None,
                    }),
                )
                .await?;
                transition(state, &task, TaskStatus::Canceled, None, None).await?;
                return Ok(());
            }
            WorkerRunOutcome::Failed(mut error) => {
                set_current_source_attempt(
                    state,
                    &task,
                    SourceAttemptStatus::Failed,
                    Some(error.clone()),
                )
                .await?;
                if allows_fallback(error.code)
                    && task
                        .current_source
                        .is_some_and(|source| has_later_source(&task.requested_sources, source))
                {
                    task.state_version =
                        transition(state, &task, TaskStatus::Resolving, None, None).await?;
                    task.status = TaskStatus::Resolving;
                    match switch_to_fallback_source(state, &mut task, &model.model).await {
                        Ok(Some(next_model)) => {
                            model = next_model;
                            files = state.registry.lock().await.task_files(&task.task_id)?;
                            destination = task
                                .temp_path
                                .clone()
                                .ok_or_else(|| invalid("fallback task has no staging path"))?;
                            set_current_source_attempt(
                                state,
                                &task,
                                SourceAttemptStatus::Running,
                                None,
                            )
                            .await?;
                            continue;
                        }
                        Ok(None) => {}
                        Err(RequestError::Worker(fallback_error)) => error = fallback_error,
                        Err(other) => return Err(other),
                    }
                }
                mark_live_files(state, &task.task_id, FileProgressStatus::Failed).await;
                persist_live_file_progress(state, &task.task_id).await?;
                transition(
                    state,
                    &task,
                    TaskStatus::Failed,
                    Some(error.code),
                    Some(error.message),
                )
                .await?;
                return Ok(());
            }
            WorkerRunOutcome::Completed => {
                persist_live_file_progress(state, &task.task_id).await?;
                break;
            }
        }
    }
    transition_to_verifying(state, &mut task, &files).await?;
    if *cancel.borrow() {
        transition(state, &task, TaskStatus::Canceled, None, None).await?;
        return Ok(());
    }
    verify_and_commit_snapshot(
        state,
        &mut task,
        &model.model.storage_root,
        &destination,
        &files,
    )
    .await?;
    Ok(())
}

async fn transition_to_verifying(
    state: &State,
    task: &mut TaskRecord,
    files: &[NewModelFile],
) -> Result<(), RequestError> {
    let bytes_total = files.iter().try_fold(0_i64, |total, file| {
        total
            .checked_add(file.size_bytes)
            .ok_or_else(|| invalid("verification byte count overflow"))
    })?;
    let files_total =
        i64::try_from(files.len()).map_err(|_| invalid("verification file count overflow"))?;
    let mut registry = state.registry.lock().await;
    task.state_version = registry.transition_task(
        &task.task_id,
        &TaskTransition {
            expected_status: task.status,
            expected_version: task.state_version,
            next_status: TaskStatus::Verifying,
            changed_at: now_timestamp(),
            error_code: None,
            error_message: None,
        },
    )?;
    task.status = TaskStatus::Verifying;
    task.bytes_total = Some(bytes_total);
    task.bytes_downloaded = 0;
    task.files_total = Some(files_total);
    task.files_downloaded = 0;
    task.current_file = None;
    task.speed_bytes_per_second = None;
    task.eta_seconds = None;
    task.state_version = registry.update_progress(
        &task.task_id,
        &TaskProgress {
            expected_version: task.state_version,
            bytes_total: task.bytes_total,
            bytes_downloaded: task.bytes_downloaded,
            files_total: task.files_total,
            files_downloaded: task.files_downloaded,
            current_file: None,
            speed_bytes_per_second: None,
            eta_seconds: None,
            heartbeat_at: now_timestamp(),
        },
    )?;
    drop(registry);
    publish_live_progress(state, task).await;
    Ok(())
}

fn apply_verification_progress(
    task: &mut TaskRecord,
    progress: commit::VerificationProgress,
) -> Result<(), RequestError> {
    task.bytes_total = Some(to_i64(progress.bytes_total, "verification total bytes")?);
    task.bytes_downloaded = to_i64(progress.bytes_verified, "verified bytes")?;
    task.files_total = Some(
        i64::try_from(progress.files_total)
            .map_err(|_| invalid("verification file count overflow"))?,
    );
    task.files_downloaded = i64::try_from(progress.files_verified)
        .map_err(|_| invalid("verified file count overflow"))?;
    task.current_file = progress.current_file;
    Ok(())
}

async fn verify_and_commit_snapshot(
    state: &State,
    task: &mut TaskRecord,
    storage_root: &Path,
    destination: &Path,
    files: &[NewModelFile],
) -> Result<(), RequestError> {
    inject_commit_crash("before_verify");
    let snapshot = destination.to_path_buf();
    let manifest = files.to_vec();
    let (progress_sender, mut progress_receiver) = mpsc::unbounded_channel();
    let mut verifier_handle = tokio::task::spawn_blocking(move || {
        commit::verify_snapshot_with_progress(&snapshot, &manifest, |progress| {
            let _ = progress_sender.send(progress);
        })
    });
    let mut last_persist = Instant::now() - StdDuration::from_secs(1);
    let mut progress_open = true;
    let verify_result = loop {
        tokio::select! {
            result = &mut verifier_handle => {
                break result
                    .map_err(|error| invalid(format!("snapshot verifier stopped unexpectedly: {error}")))?;
            }
            progress = progress_receiver.recv(), if progress_open => {
                if let Some(progress) = progress {
                    if let Err(error) = apply_verification_progress(task, progress) {
                        verifier_handle.abort();
                        let _ = (&mut verifier_handle).await;
                        return Err(error);
                    }
                    publish_live_progress(state, task).await;
                    if last_persist.elapsed() >= StdDuration::from_secs(1)
                        || task.bytes_total == Some(task.bytes_downloaded)
                    {
                        if let Err(error) = persist_task_progress(state, task).await {
                            verifier_handle.abort();
                            let _ = (&mut verifier_handle).await;
                            return Err(error.into());
                        }
                        last_persist = Instant::now();
                    }
                } else {
                    progress_open = false;
                }
            }
        }
    };
    let verified_files = match verify_result {
        Ok(verified_files) => {
            task.bytes_downloaded = task.bytes_total.unwrap_or(task.bytes_downloaded);
            task.files_downloaded = task.files_total.unwrap_or(task.files_downloaded);
            task.current_file = None;
            publish_live_progress(state, task).await;
            persist_task_progress(state, task).await?;
            verified_files
        }
        Err(error) => {
            persist_task_progress(state, task).await?;
            return Err(commit_failure(error));
        }
    };
    let handle = commit::prepare_and_swap(
        storage_root,
        &task.task_id,
        &task.model_id,
        destination,
        &task.final_path,
    )
    .map_err(commit_failure)?;
    inject_commit_crash("before_db_commit");
    state
        .registry
        .lock()
        .await
        .complete_verified_task(task, &verified_files, &now_timestamp())?;
    state.notify_task_change();
    handle.finish().map_err(commit_failure)
}

fn inject_commit_crash(point: &str) {
    if env::var("MODELSHIP_COMMIT_CRASH_POINT").as_deref() == Ok(point) {
        std::process::exit(86);
    }
}

fn commit_failure(error: CommitError) -> RequestError {
    let message = error.to_string();
    let code = match error {
        CommitError::AtomicExchangeUnsupported(_) => ErrorCode::AtomicReplaceUnsupported,
        CommitError::Io { ref source, .. } if source.raw_os_error() == Some(28) => {
            ErrorCode::DiskFull
        }
        CommitError::InvalidJournal { .. } | CommitError::UnsafePath(_) => {
            ErrorCode::CommitRecoveryRequired
        }
        CommitError::SymbolicLink(_)
        | CommitError::MissingFile(_)
        | CommitError::InvalidFileType(_)
        | CommitError::SizeMismatch(_)
        | CommitError::ChecksumMismatch(_)
        | CommitError::Io { .. } => ErrorCode::IntegrityError,
    };
    let action = match code {
        ErrorCode::AtomicReplaceUnsupported => {
            "Use a Linux filesystem that supports renameat2(RENAME_EXCHANGE)."
        }
        ErrorCode::CommitRecoveryRequired => {
            "Inspect the commit journal and snapshot paths before retrying."
        }
        ErrorCode::DiskFull => "Free disk space and retry the task.",
        _ => "Retry the task; use --restart if staging is damaged.",
    };
    drop(error);
    WorkerFailure {
        code,
        message,
        retryable: false,
        retry_after_seconds: None,
        action: Some(action.to_owned()),
    }
    .into()
}

fn has_later_source(requested_sources: &[ModelSource], actual_source: ModelSource) -> bool {
    requested_sources
        .iter()
        .position(|source| *source == actual_source)
        .is_some_and(|index| index + 1 < requested_sources.len())
}

#[allow(clippy::too_many_lines)]
async fn switch_to_fallback_source(
    state: &Arc<State>,
    task: &mut TaskRecord,
    model: &modelship_core::registry::ModelRecord,
) -> Result<Option<modelship_core::registry::ModelDetails>, RequestError> {
    let current_source = task
        .current_source
        .ok_or_else(|| invalid("fallback task has no current source"))?;
    let Some(current_index) = task
        .requested_sources
        .iter()
        .position(|source| *source == current_source)
    else {
        return Ok(None);
    };
    let _permit = state
        .resolve_slots
        .acquire()
        .await
        .map_err(|_| worker_crashed("resolve worker pool is shutting down"))?;
    let model_ref = ModelRef {
        namespace: model.namespace.clone(),
        repository: model.repository.clone(),
        revision: task.requested_revision.clone(),
    };
    let details = state.registry.lock().await.task_details(&task.task_id)?;
    let mut attempt_number = details
        .source_attempts
        .last()
        .map_or(1, |attempt| attempt.attempt_number + 1);
    let candidates = &task.requested_sources[current_index + 1..];
    for (index, source) in candidates.iter().copied().enumerate() {
        match resolve_source_with_retries(state, source, &model_ref).await {
            Ok(resolved) => {
                let manifest = registry_manifest(&resolved.files, resolved.total_bytes, false)?;
                let final_path = model
                    .storage_root
                    .join(source.to_string())
                    .join(&model.namespace)
                    .join(&model.repository)
                    .join(&resolved.revision);
                let temp_path = staging_path(&model.storage_root, &task.staging_key, source);
                let changed_at = now_timestamp();
                let mut registry = state.registry.lock().await;
                registry.switch_task_source(
                    &task.task_id,
                    &task.model_id,
                    source,
                    &resolved.revision,
                    &final_path,
                    &temp_path,
                    &manifest,
                    &changed_at,
                )?;
                registry.update_source_attempt(
                    &task.task_id,
                    &SourceAttemptUpdate {
                        attempt_number,
                        source,
                        status: SourceAttemptStatus::Pending,
                        started_at: None,
                        finished_at: None,
                        error_code: None,
                        error_message: None,
                        fallback: true,
                    },
                )?;
                task.current_source = Some(source);
                task.temp_path = Some(temp_path);
                task.resolved_revision = resolved.revision;
                task.final_path = final_path;
                task.bytes_total = resolved
                    .total_bytes
                    .map(|value| to_i64(value, "total bytes"))
                    .transpose()?;
                task.bytes_downloaded = 0;
                task.files_total = Some(
                    i64::try_from(resolved.files.len())
                        .map_err(|_| invalid("manifest count overflow"))?,
                );
                task.files_downloaded = 0;
                task.current_file = None;
                task.speed_bytes_per_second = None;
                task.eta_seconds = None;
                drop(registry);
                state.notify_task_change();
                return Ok(Some(
                    state.registry.lock().await.model_details(&task.model_id)?,
                ));
            }
            Err(error) => {
                let changed_at = now_timestamp();
                let registry = state.registry.lock().await;
                registry.update_source_attempt(
                    &task.task_id,
                    &SourceAttemptUpdate {
                        attempt_number,
                        source,
                        status: SourceAttemptStatus::Failed,
                        started_at: Some(changed_at.clone()),
                        finished_at: Some(changed_at.clone()),
                        error_code: Some(error.code),
                        error_message: Some(error.message.clone()),
                        fallback: true,
                    },
                )?;
                registry.append_event(
                    &task.task_id,
                    "source_rejected",
                    &json!({"source": source, "error_code": error.code}),
                    &changed_at,
                )?;
                drop(registry);
                state.notify_task_change();
                let has_more = index + 1 < candidates.len();
                if !has_more || !allows_fallback(error.code) {
                    return Err(error.into());
                }
                attempt_number += 1;
            }
        }
    }
    Ok(None)
}

#[derive(Debug)]
enum WorkerRunOutcome {
    Completed,
    Canceled,
    Failed(WorkerFailure),
}

async fn run_download_with_retries(
    state: &Arc<State>,
    task: &mut TaskRecord,
    model: &modelship_core::registry::ModelRecord,
    files: &[NewModelFile],
    destination: &Path,
    cancel: &mut watch::Receiver<bool>,
) -> Result<WorkerRunOutcome, RequestError> {
    let delays = retry_delays();
    let mut retry = 0_usize;
    loop {
        let outcome = run_python_download(state, task, model, files, destination, cancel).await?;
        let WorkerRunOutcome::Failed(error) = &outcome else {
            return Ok(outcome);
        };
        let maximum_retries = if error.code == ErrorCode::WorkerCrashed {
            1
        } else if error.retryable {
            3
        } else {
            0
        };
        if retry >= maximum_retries {
            return Ok(outcome);
        }
        state.registry.lock().await.append_event(
            &task.task_id,
            "source_retry",
            &json!({
                "source": task.current_source,
                "retry": retry + 1,
                "error_code": error.code,
            }),
            &now_timestamp(),
        )?;
        state.notify_task_change();
        mark_live_files(state, &task.task_id, FileProgressStatus::Retrying).await;
        let delay = error
            .retry_after_seconds
            .map_or(delays[retry.min(delays.len() - 1)], StdDuration::from_secs);
        tokio::select! {
            () = sleep(delay) => {}
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    return Ok(WorkerRunOutcome::Canceled);
                }
            }
        }
        retry += 1;
    }
}

#[allow(clippy::too_many_lines)]
async fn run_python_download(
    state: &Arc<State>,
    task: &mut TaskRecord,
    model: &modelship_core::registry::ModelRecord,
    files: &[NewModelFile],
    destination: &Path,
    cancel: &mut watch::Receiver<bool>,
) -> Result<WorkerRunOutcome, RequestError> {
    let source = task
        .current_source
        .ok_or_else(|| invalid("task has no current source"))?;
    let request_id = format!("req_{}", Ulid::new());
    let request = WorkerRequest {
        protocol_version: WORKER_PROTOCOL_VERSION,
        request_id: request_id.clone(),
        operation: WorkerOperation::Download {
            source,
            namespace: model.namespace.clone(),
            repository: model.repository.clone(),
            revision: task.resolved_revision.clone(),
            destination: destination.display().to_string(),
            resume: true,
            files: files
                .iter()
                .map(registry_file_to_worker)
                .collect::<Result<Vec<_>, _>>()?,
        },
    };
    initialize_live_file_progress(state, task, files).await;
    if *cancel.borrow() {
        return Ok(WorkerRunOutcome::Canceled);
    }
    let mut child = start_python_worker(state)?;
    if deliver_python_worker_request_or_cancel(&mut child, &request, cancel).await? {
        return Ok(WorkerRunOutcome::Canceled);
    }
    state.registry.lock().await.append_event(
        &task.task_id,
        "worker_started",
        &json!({"pid": child.id(), "kind": "python", "source": source}),
        &now_timestamp(),
    )?;
    state.notify_task_change();
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| worker_protocol_failure("worker stdout was not captured"))?;
    let mut reader = worker_frames::WorkerFrames::new(BufReader::new(stdout));
    let mut heartbeat = interval(StdDuration::from_secs(5));
    heartbeat.tick().await;
    let mut ready = false;
    let mut completed = false;
    let mut expected_sequence = 0;
    let mut worker_error = None;
    let mut last_persist = Instant::now() - StdDuration::from_secs(1);
    loop {
        tokio::select! {
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    terminate_worker(&mut child).await;
                    append_worker_exit(state, task, false, "canceled").await?;
                    return Ok(WorkerRunOutcome::Canceled);
                }
            }
            _ = heartbeat.tick() => {
                persist_task_progress(state, task).await?;
                last_persist = Instant::now();
            }
            event = reader.next::<WorkerEvent>() => {
                match event {
                    Ok(Some(event)) => {
                        if let Err(error) = validate_worker_event(
                            &event,
                            &request_id,
                            expected_sequence,
                        ) {
                            worker_error = Some(error);
                            break;
                        }
                        expected_sequence += 1;
                        match event.event {
                            WorkerEventKind::Ready { .. } if !ready => ready = true,
                            WorkerEventKind::Progress {
                                bytes_downloaded,
                                bytes_total,
                                files_downloaded,
                                files_total,
                                current_file,
                                speed_bytes_per_second,
                                eta_seconds,
                            } if ready => {
                                apply_worker_progress(
                                    task,
                                    bytes_downloaded,
                                    bytes_total,
                                    files_downloaded,
                                    files_total,
                                    current_file,
                                    speed_bytes_per_second,
                                    eta_seconds,
                                )?;
                                publish_live_progress(state, task).await;
                                if last_persist.elapsed() >= StdDuration::from_secs(1) {
                                    persist_task_progress(state, task).await?;
                                    last_persist = Instant::now();
                                }
                            }
                            WorkerEventKind::FileProgress {
                                relative_path,
                                bytes_downloaded,
                                bytes_total,
                                status,
                                speed_bytes_per_second,
                                eta_seconds,
                            } if ready => {
                                let file = worker_file_progress(
                                    files,
                                    relative_path,
                                    bytes_downloaded,
                                    bytes_total,
                                    status,
                                    speed_bytes_per_second,
                                    eta_seconds,
                                )?;
                                publish_live_file_progress(state, task, file).await;
                            }
                            WorkerEventKind::Completed {
                                bytes_downloaded,
                                files_downloaded,
                                ..
                            } if ready => {
                                task.bytes_downloaded = to_i64(bytes_downloaded, "download bytes")?;
                                task.files_downloaded = to_i64(files_downloaded, "download files")?;
                                publish_live_progress(state, task).await;
                                persist_task_progress(state, task).await?;
                                completed = true;
                                break;
                            }
                            WorkerEventKind::Error {
                                code,
                                message,
                                retryable,
                                retry_after_seconds,
                                action,
                            } => {
                                worker_error = Some(WorkerFailure {
                                    code,
                                    message,
                                    retryable,
                                    retry_after_seconds,
                                    action,
                                });
                                break;
                            }
                            _ => {
                                worker_error = Some(worker_protocol_failure(
                                    "download worker emitted an event in an invalid order",
                                ));
                                break;
                            }
                        }
                    }
                    Ok(None) => {
                        worker_error = Some(worker_crashed(
                            "download worker closed without a terminal event",
                        ));
                        break;
                    }
                    Err(error) => {
                        worker_error = Some(worker_protocol_failure(error.to_string()));
                        break;
                    }
                }
            }
        }
    }
    if worker_error
        .as_ref()
        .is_some_and(|error| error.code == ErrorCode::WorkerProtocolError)
    {
        terminate_worker(&mut child).await;
        append_worker_exit(state, task, false, "protocol error").await?;
    } else {
        let status = child.wait().await?;
        append_worker_exit(state, task, status.success(), &status.to_string()).await?;
        if completed && !status.success() {
            worker_error = Some(worker_crashed(format!(
                "download worker exited with {status}"
            )));
        }
    }
    if let Some(error) = worker_error {
        return Ok(WorkerRunOutcome::Failed(error));
    }
    if completed {
        Ok(WorkerRunOutcome::Completed)
    } else {
        Ok(WorkerRunOutcome::Failed(worker_crashed(
            "download worker did not complete",
        )))
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_worker_progress(
    task: &mut TaskRecord,
    bytes_downloaded: u64,
    bytes_total: Option<u64>,
    files_downloaded: u64,
    files_total: u64,
    current_file: Option<String>,
    speed_bytes_per_second: Option<u64>,
    eta_seconds: Option<u64>,
) -> Result<(), RequestError> {
    task.bytes_downloaded = to_i64(bytes_downloaded, "download bytes")?;
    task.bytes_total = bytes_total
        .map(|value| to_i64(value, "total bytes"))
        .transpose()?;
    task.files_downloaded = to_i64(files_downloaded, "download files")?;
    task.files_total = Some(to_i64(files_total, "total files")?);
    task.current_file = current_file;
    task.speed_bytes_per_second = speed_bytes_per_second
        .map(|value| to_i64(value, "download speed"))
        .transpose()?;
    task.eta_seconds = eta_seconds
        .map(|value| to_i64(value, "download ETA"))
        .transpose()?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn worker_file_progress(
    files: &[NewModelFile],
    relative_path: String,
    bytes_downloaded: u64,
    bytes_total: Option<u64>,
    status: FileProgressStatus,
    speed_bytes_per_second: Option<u64>,
    eta_seconds: Option<u64>,
) -> Result<TaskFileProgress, RequestError> {
    let manifest = files
        .iter()
        .find(|file| file.relative_path == relative_path)
        .ok_or_else(|| worker_protocol_failure("worker progress references an unknown file"))?;
    let expected_total = u64::try_from(manifest.size_bytes)
        .map_err(|_| worker_protocol_failure("manifest contains a negative file size"))?;
    if bytes_total.is_some_and(|total| total != expected_total) {
        return Err(
            worker_protocol_failure("worker file total does not match the manifest").into(),
        );
    }
    let progress = TaskFileProgress {
        relative_path,
        bytes_downloaded: to_i64(bytes_downloaded, "file download bytes")?,
        bytes_total: Some(manifest.size_bytes),
        status,
        speed_bytes_per_second: speed_bytes_per_second
            .map(|value| to_i64(value, "file download speed"))
            .transpose()?,
        eta_seconds: eta_seconds
            .map(|value| to_i64(value, "file download ETA"))
            .transpose()?,
    };
    validate_task_file_progress(&progress, manifest)
        .map_err(|message| RequestError::Worker(worker_protocol_failure(message)))?;
    Ok(progress)
}

fn to_i64(value: u64, kind: &str) -> Result<i64, RequestError> {
    i64::try_from(value).map_err(|_| invalid(format!("{kind} overflow")))
}

async fn publish_live_progress(state: &State, task: &TaskRecord) {
    let mut live_progress = state.live_progress.lock().await;
    if let Some(progress) = live_progress.get_mut(&task.task_id) {
        progress.update_from_task(task);
    } else {
        live_progress.insert(task.task_id.clone(), LiveProgress::from_task(task));
    }
    drop(live_progress);
    state.notify_task_change();
}

async fn initialize_live_file_progress(state: &State, task: &TaskRecord, files: &[NewModelFile]) {
    let mut progress = LiveProgress::from_task(task);
    progress.files = files
        .iter()
        .map(|file| {
            (
                file.relative_path.clone(),
                TaskFileProgress {
                    relative_path: file.relative_path.clone(),
                    bytes_downloaded: 0,
                    bytes_total: Some(file.size_bytes),
                    status: FileProgressStatus::Pending,
                    speed_bytes_per_second: None,
                    eta_seconds: None,
                },
            )
        })
        .collect();
    state
        .live_progress
        .lock()
        .await
        .insert(task.task_id.clone(), progress);
    state.notify_task_change();
}

async fn publish_live_file_progress(state: &State, task: &TaskRecord, file: TaskFileProgress) {
    let mut live_progress = state.live_progress.lock().await;
    let progress = live_progress
        .entry(task.task_id.clone())
        .or_insert_with(|| LiveProgress::from_task(task));
    progress.update_from_task(task);
    progress.files.insert(file.relative_path.clone(), file);
    drop(live_progress);
    state.notify_task_change();
}

async fn mark_live_files(state: &State, task_id: &TaskId, status: FileProgressStatus) {
    let mut live_progress = state.live_progress.lock().await;
    let Some(progress) = live_progress.get_mut(task_id) else {
        return;
    };
    let mut changed = false;
    for file in progress.files.values_mut() {
        if matches!(
            file.status,
            FileProgressStatus::Downloading
                | FileProgressStatus::Retrying
                | FileProgressStatus::Failed
        ) && file.status != status
        {
            file.status = status;
            file.speed_bytes_per_second = None;
            file.eta_seconds = None;
            changed = true;
        }
    }
    drop(live_progress);
    if changed {
        state.notify_task_change();
    }
}

async fn persist_live_file_progress(state: &State, task_id: &TaskId) -> Result<(), RegistryError> {
    let files = state
        .live_progress
        .lock()
        .await
        .get(task_id)
        .map(|progress| progress.files.values().cloned().collect::<Vec<_>>());
    let Some(files) = files.filter(|files| !files.is_empty()) else {
        return Ok(());
    };
    state.registry.lock().await.append_event(
        task_id,
        FILE_PROGRESS_SNAPSHOT_EVENT,
        &json!({"files": files}),
        &now_timestamp(),
    )?;
    state.notify_task_change();
    Ok(())
}

async fn append_worker_exit(
    state: &State,
    task: &TaskRecord,
    success: bool,
    status: &str,
) -> Result<(), RegistryError> {
    state.registry.lock().await.append_event(
        &task.task_id,
        "worker_exited",
        &json!({"success": success, "status": status}),
        &now_timestamp(),
    )?;
    state.notify_task_change();
    Ok(())
}

async fn transition(
    state: &State,
    task: &TaskRecord,
    next_status: TaskStatus,
    error_code: Option<ErrorCode>,
    error_message: Option<String>,
) -> Result<i64, RegistryError> {
    let version = state.registry.lock().await.transition_task(
        &task.task_id,
        &TaskTransition {
            expected_status: task.status,
            expected_version: task.state_version,
            next_status,
            changed_at: now_timestamp(),
            error_code,
            error_message,
        },
    )?;
    state.notify_task_change();
    Ok(version)
}

async fn update_progress(
    state: &State,
    task: &TaskRecord,
    bytes_total: Option<i64>,
    bytes_downloaded: i64,
    current_file: Option<String>,
) -> Result<i64, RegistryError> {
    let version = state.registry.lock().await.update_progress(
        &task.task_id,
        &TaskProgress {
            expected_version: task.state_version,
            bytes_total,
            bytes_downloaded,
            files_total: Some(1),
            files_downloaded: i64::from(bytes_total == Some(bytes_downloaded)),
            current_file,
            speed_bytes_per_second: None,
            eta_seconds: None,
            heartbeat_at: now_timestamp(),
        },
    )?;
    state.notify_task_change();
    Ok(version)
}

async fn persist_task_progress(state: &State, task: &mut TaskRecord) -> Result<(), RegistryError> {
    task.state_version = state.registry.lock().await.update_progress(
        &task.task_id,
        &TaskProgress {
            expected_version: task.state_version,
            bytes_total: task.bytes_total,
            bytes_downloaded: task.bytes_downloaded,
            files_total: task.files_total,
            files_downloaded: task.files_downloaded,
            current_file: task.current_file.clone(),
            speed_bytes_per_second: task.speed_bytes_per_second,
            eta_seconds: task.eta_seconds,
            heartbeat_at: now_timestamp(),
        },
    )?;
    state.notify_task_change();
    Ok(())
}

async fn set_current_source_attempt(
    state: &State,
    task: &TaskRecord,
    status: SourceAttemptStatus,
    error: Option<WorkerFailure>,
) -> Result<(), RegistryError> {
    let source = task
        .current_source
        .ok_or_else(|| RegistryError::InvalidData("task source is missing".to_owned()))?;
    let details = state.registry.lock().await.task_details(&task.task_id)?;
    let current = details
        .source_attempts
        .iter()
        .rev()
        .find(|attempt| attempt.source == source)
        .ok_or_else(|| {
            RegistryError::InvalidData("current source attempt is missing".to_owned())
        })?;
    let now = now_timestamp();
    let started_at = (status != SourceAttemptStatus::Pending)
        .then(|| current.started_at.clone().unwrap_or_else(|| now.clone()));
    let finished_at = matches!(
        status,
        SourceAttemptStatus::Succeeded | SourceAttemptStatus::Failed
    )
    .then(|| now.clone());
    state.registry.lock().await.update_source_attempt(
        &task.task_id,
        &SourceAttemptUpdate {
            attempt_number: current.attempt_number,
            source,
            status,
            started_at,
            finished_at,
            error_code: error.as_ref().map(|failure| failure.code),
            error_message: error.map(|failure| failure.message),
            fallback: current.fallback,
        },
    )?;
    state.notify_task_change();
    Ok(())
}

fn registry_file_to_worker(file: &NewModelFile) -> Result<WorkerFile, RequestError> {
    Ok(WorkerFile {
        relative_path: file.relative_path.clone(),
        size_bytes: Some(
            u64::try_from(file.size_bytes).map_err(|_| invalid("negative manifest size"))?,
        ),
        checksum_kind: file.checksum_kind,
        checksum_value: file.checksum_value.clone(),
        source_etag: file.source_etag.clone(),
    })
}

fn preflight_disk_space(destination: &Path, files: &[NewModelFile]) -> Result<(), RequestError> {
    let total = files.iter().try_fold(0_u64, |sum, file| {
        let size = u64::try_from(file.size_bytes).map_err(|_| invalid("negative manifest size"))?;
        sum.checked_add(size)
            .ok_or_else(|| invalid("manifest total size overflow"))
    })?;
    let existing = files.iter().try_fold(0_u64, |sum, file| {
        let path = destination.join(&file.relative_path);
        let size = match path.symlink_metadata() {
            Ok(metadata) if metadata.file_type().is_file() => metadata
                .len()
                .min(u64::try_from(file.size_bytes).unwrap_or(0)),
            Ok(_) | Err(_) => 0,
        };
        sum.checked_add(size)
            .ok_or_else(|| invalid("staging size overflow"))
    })?;
    let statistics = statvfs(destination).map_err(io::Error::from)?;
    #[allow(clippy::useless_conversion)]
    let available = u64::from(statistics.blocks_available())
        .saturating_mul(u64::from(statistics.fragment_size()));
    let required = total.saturating_sub(existing);
    if required > available {
        return Err(WorkerFailure {
            code: ErrorCode::DiskFull,
            message: format!(
                "insufficient disk space: {required} bytes required, {available} bytes available"
            ),
            retryable: false,
            retry_after_seconds: None,
            action: Some("Free disk space or choose another --dir and retry.".to_owned()),
        }
        .into());
    }
    Ok(())
}

async fn set_source_attempt(
    state: &State,
    task: &TaskRecord,
    status: SourceAttemptStatus,
    error_message: Option<String>,
) -> Result<(), RegistryError> {
    let source = task
        .current_source
        .ok_or_else(|| RegistryError::InvalidData("task source is missing".to_owned()))?;
    let now = now_timestamp();
    let started_at = (status != SourceAttemptStatus::Pending)
        .then(|| task.started_at.clone().unwrap_or_else(|| now.clone()));
    let finished_at = matches!(
        status,
        SourceAttemptStatus::Succeeded | SourceAttemptStatus::Failed
    )
    .then(|| now.clone());
    state.registry.lock().await.update_source_attempt(
        &task.task_id,
        &SourceAttemptUpdate {
            attempt_number: 1,
            source,
            status,
            started_at,
            finished_at,
            error_code: None,
            error_message,
            fallback: false,
        },
    )?;
    state.notify_task_change();
    Ok(())
}

fn request_failure_code(error: &RequestError) -> ErrorCode {
    match error {
        RequestError::User { code, .. } => *code,
        RequestError::Registry(_) | RequestError::Config(_) => ErrorCode::RegistryOpenFailed,
        RequestError::Io(_) | RequestError::Import(import::ImportError::Canceled) => {
            ErrorCode::WorkerCrashed
        }
        RequestError::Worker(error) => error.code,
        RequestError::Import(import::ImportError::Invalid(_)) => ErrorCode::InvalidArgument,
        RequestError::Import(import::ImportError::Io { .. }) => ErrorCode::IntegrityError,
    }
}

fn spawn_fake_worker(state: &State, destination: &Path) -> Result<Child, RequestError> {
    let executable = env::current_exe()?;
    let mut command = Command::new(executable);
    command
        .arg("__fake-worker")
        .arg("--destination")
        .arg(destination)
        .arg("--daemon-lock")
        .arg(&state.paths.lock)
        .arg("--daemon-instance")
        .arg(&state.instance_id)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    command.process_group(0).kill_on_drop(true);
    command.spawn().map_err(Into::into)
}

async fn terminate_worker(child: &mut Child) {
    if let Some(pid) = child.id().and_then(|pid| i32::try_from(pid).ok()) {
        let _ = killpg(Pid::from_raw(pid), Signal::SIGTERM);
    }
    if timeout(CANCEL_GRACE_PERIOD, child.wait()).await.is_err() {
        if let Some(pid) = child.id().and_then(|pid| i32::try_from(pid).ok()) {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
        }
        let _ = child.wait().await;
    }
}

async fn recover_stale(state: &State) -> Result<(), RegistryError> {
    let seconds = env_u64("MODELSHIP_RECOVERY_TIMEOUT_SECONDS").unwrap_or(30);
    let now = OffsetDateTime::now_utc();
    let seconds = i64::try_from(seconds).unwrap_or(i64::MAX);
    let cutoff = timestamp(now - Duration::seconds(seconds));
    let recovered = state
        .registry
        .lock()
        .await
        .recover_stale_tasks(&cutoff, &timestamp(now))?;
    if recovered > 0 {
        info!(recovered, "requeued stale tasks");
        state.notify_task_change();
        state.scheduler_notify.notify_one();
    }
    Ok(())
}

async fn recover_commit_journals(state: &State) -> Result<(), RegistryError> {
    let storage_roots = state.registry.lock().await.storage_roots()?;
    for storage_root in storage_roots {
        let journals = match commit::load_journals(&storage_root) {
            Ok(journals) => journals,
            Err(error) => {
                error!(storage_root = %storage_root.display(), %error, "commit journal scan failed");
                continue;
            }
        };
        for (journal_path, mut journal) in journals {
            if let Err(error) = recover_commit_journal(state, &journal_path, &mut journal).await {
                error!(
                    task_id = %journal.task_id,
                    journal = %journal_path.display(),
                    %error,
                    "commit journal recovery requires attention"
                );
            }
        }
    }
    Ok(())
}

async fn recover_commit_journal(
    state: &State,
    journal_path: &Path,
    journal: &mut commit::CommitJournal,
) -> Result<(), RequestError> {
    let registry = state.registry.lock().await;
    let details = registry.task_details(&journal.task_id)?;
    if details.task.model_id != journal.model_id {
        return Err(commit_failure(CommitError::InvalidJournal {
            path: journal_path.to_path_buf(),
            message: "journal model does not match its task".to_owned(),
        }));
    }
    let files = registry.task_files(&journal.task_id)?;
    let old_files = registry
        .model_details(&journal.model_id)?
        .files
        .into_iter()
        .map(|file| NewModelFile {
            relative_path: file.relative_path,
            size_bytes: file.size_bytes,
            checksum_kind: file.checksum_kind,
            checksum_value: file.checksum_value,
            source_etag: file.source_etag,
            verified: file.verified,
        })
        .collect::<Vec<_>>();
    drop(registry);

    if details.task.status == TaskStatus::Completed {
        commit::finish_recovered(journal_path, journal).map_err(commit_failure)?;
        return Ok(());
    }
    if details.task.status != TaskStatus::Verifying {
        return Err(commit_failure(CommitError::InvalidJournal {
            path: journal_path.to_path_buf(),
            message: format!(
                "task is {}, expected verifying or completed",
                details.task.status
            ),
        }));
    }

    let mut verified = commit::verify_snapshot(&journal.final_path, &files).ok();
    if journal.state == commit::JournalState::Prepared {
        if verified.is_some() {
            commit::mark_swapped(journal_path, journal).map_err(commit_failure)?;
        } else if commit::verify_snapshot(&journal.staging_path, &files).is_ok() {
            commit::resume_swap(journal).map_err(commit_failure)?;
            verified =
                Some(commit::verify_snapshot(&journal.final_path, &files).map_err(commit_failure)?);
            commit::mark_swapped(journal_path, journal).map_err(commit_failure)?;
        }
    }

    if let Some(verified_files) = verified {
        state.registry.lock().await.complete_verified_task(
            &details.task,
            &verified_files,
            &now_timestamp(),
        )?;
        state.notify_task_change();
        commit::finish_recovered(journal_path, journal).map_err(commit_failure)?;
        info!(task_id = %journal.task_id, "completed interrupted snapshot commit");
        return Ok(());
    }

    if journal.replacement && commit::verify_snapshot(&journal.staging_path, &old_files).is_ok() {
        commit::resume_swap(journal).map_err(commit_failure)?;
        fail_recovered_commit(
            state,
            &details.task,
            ErrorCode::IntegrityError,
            "new snapshot failed verification during commit recovery",
        )
        .await?;
        commit::finish_recovered(journal_path, journal).map_err(commit_failure)?;
        return Ok(());
    }

    fail_recovered_commit(
        state,
        &details.task,
        ErrorCode::CommitRecoveryRequired,
        &format!(
            "journal and snapshot state do not match; inspect {}",
            journal_path.display()
        ),
    )
    .await
}

async fn fail_recovered_commit(
    state: &State,
    task: &TaskRecord,
    code: ErrorCode,
    message: &str,
) -> Result<(), RequestError> {
    transition(
        state,
        task,
        TaskStatus::Failed,
        Some(code),
        Some(message.to_owned()),
    )
    .await?;
    Ok(())
}

/// Runs the deterministic fake download worker used by stage 2 tests.
///
/// # Errors
///
/// Returns an error when staging, lock inspection, signal setup, or event output fails.
pub fn run_fake_worker(args: &FakeWorkerArgs) -> Result<(), DaemonError> {
    let settings = FakeSettings::from_environment();
    if settings.ignore_sigterm {
        signal_hook::flag::register(SIGTERM, Arc::new(AtomicBool::new(false)))
            .map_err(|error| DaemonError::FakeWorker(error.to_string()))?;
    }
    fs::create_dir_all(&args.destination).map_err(|source| DaemonError::Io {
        operation: "create fake staging directory",
        path: args.destination.clone(),
        source,
    })?;
    let payload = args.destination.join("payload.bin");
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&payload)
        .map_err(|source| DaemonError::Io {
            operation: "open fake payload",
            path: payload.clone(),
            source,
        })?;
    let mut downloaded = file.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    downloaded = downloaded.min(settings.total_bytes);
    while downloaded < settings.total_bytes {
        ensure_daemon_instance(&args.daemon_lock, &args.daemon_instance)?;
        std::thread::sleep(settings.interval);
        ensure_daemon_instance(&args.daemon_lock, &args.daemon_instance)?;
        let write_size = settings
            .step_bytes
            .min(settings.total_bytes - downloaded)
            .min(1024 * 1024);
        file.write_all(&vec![0x5a; usize::try_from(write_size).unwrap_or(1024)])
            .map_err(|source| DaemonError::Io {
                operation: "write fake payload",
                path: payload.clone(),
                source,
            })?;
        downloaded += write_size;
        emit_fake(&FakeEvent::Progress {
            bytes_downloaded: downloaded,
            bytes_total: settings.total_bytes,
            current_file: "payload.bin".to_owned(),
        })?;
        if settings
            .crash_at_bytes
            .is_some_and(|crash_at| downloaded >= crash_at)
        {
            std::process::exit(70);
        }
        if settings
            .fail_at_bytes
            .is_some_and(|fail_at| downloaded >= fail_at)
        {
            emit_fake(&FakeEvent::Error {
                code: "FAKE_FAILURE".to_owned(),
                message: "fake worker injected failure".to_owned(),
            })?;
            return Err(DaemonError::FakeWorker(
                "fake worker injected failure".to_owned(),
            ));
        }
    }
    file.flush().map_err(|source| DaemonError::Io {
        operation: "flush fake payload",
        path: payload,
        source,
    })?;
    emit_fake(&FakeEvent::Completed {
        bytes_downloaded: downloaded,
        bytes_total: settings.total_bytes,
    })
}

fn emit_fake(event: &FakeEvent) -> Result<(), DaemonError> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, event)
        .map_err(|error| DaemonError::FakeWorker(error.to_string()))?;
    stdout.write_all(b"\n").map_err(|source| DaemonError::Io {
        operation: "write fake worker event",
        path: PathBuf::from("stdout"),
        source,
    })?;
    stdout.flush().map_err(|source| DaemonError::Io {
        operation: "flush fake worker event",
        path: PathBuf::from("stdout"),
        source,
    })
}

fn ensure_daemon_instance(lock_path: &Path, expected: &str) -> Result<(), DaemonError> {
    let current = fs::read_to_string(lock_path).map_err(|source| DaemonError::Io {
        operation: "read daemon lock token",
        path: lock_path.to_path_buf(),
        source,
    })?;
    if current.trim() != expected {
        return Err(DaemonError::FakeWorker(
            "daemon instance changed; stopping orphan worker".to_owned(),
        ));
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(lock_path)
        .map_err(|source| DaemonError::Io {
            operation: "open daemon lock for liveness check",
            path: lock_path.to_path_buf(),
            source,
        })?;
    match lock.try_lock_exclusive() {
        Ok(()) => Err(DaemonError::FakeWorker(
            "daemon lock was released; stopping orphan worker".to_owned(),
        )),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(()),
        Err(source) => Err(DaemonError::Io {
            operation: "inspect daemon lock",
            path: lock_path.to_path_buf(),
            source,
        }),
    }
}

fn acquire_daemon_lock(path: &Path, instance_id: &str) -> Result<Option<File>, DaemonError> {
    let mut lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|source| DaemonError::Io {
            operation: "open daemon lock",
            path: path.to_path_buf(),
            source,
        })?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
        DaemonError::Io {
            operation: "set daemon lock permissions",
            path: path.to_path_buf(),
            source,
        }
    })?;
    match lock.try_lock_exclusive() {
        Ok(()) => {
            lock.set_len(0).map_err(|source| DaemonError::Io {
                operation: "truncate daemon lock",
                path: path.to_path_buf(),
                source,
            })?;
            lock.seek(SeekFrom::Start(0))
                .and_then(|_| lock.write_all(instance_id.as_bytes()))
                .and_then(|()| lock.sync_all())
                .map_err(|source| DaemonError::Io {
                    operation: "write daemon instance token",
                    path: path.to_path_buf(),
                    source,
                })?;
            Ok(Some(lock))
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
        Err(source) => Err(DaemonError::Io {
            operation: "lock daemon instance",
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn create_private_directory(path: &Path) -> Result<(), DaemonError> {
    fs::create_dir_all(path).map_err(|source| DaemonError::Io {
        operation: "create private directory",
        path: path.to_path_buf(),
        source,
    })?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|source| DaemonError::Io {
        operation: "set private directory permissions",
        path: path.to_path_buf(),
        source,
    })
}

fn initialize_logging(path: &Path) -> Result<(), DaemonError> {
    rotate_log_if_needed(path, MAX_LOG_BYTES)?;
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|source| DaemonError::Io {
            operation: "open daemon log",
            path: path.to_path_buf(),
            source,
        })?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
        DaemonError::Io {
            operation: "set daemon log permissions",
            path: path.to_path_buf(),
            source,
        }
    })?;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive(tracing::Level::INFO.into()))
        .with_ansi(false)
        .with_writer(StdMutex::new(file))
        .try_init();
    Ok(())
}

fn rotate_log_if_needed(path: &Path, maximum_bytes: u64) -> Result<(), DaemonError> {
    let metadata = match path.metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(DaemonError::Io {
                operation: "inspect daemon log",
                path: path.to_path_buf(),
                source,
            });
        }
    };
    if metadata.len() <= maximum_bytes {
        return Ok(());
    }
    let rotated = path.with_extension("log.1");
    if rotated.exists() {
        fs::remove_file(&rotated).map_err(|source| DaemonError::Io {
            operation: "remove old rotated daemon log",
            path: rotated.clone(),
            source,
        })?;
    }
    fs::rename(path, &rotated).map_err(|source| DaemonError::Io {
        operation: "rotate daemon log",
        path: path.to_path_buf(),
        source,
    })
}

fn env_u64(name: &str) -> Option<u64> {
    env::var(name).ok()?.parse().ok()
}

fn now_timestamp() -> String {
    timestamp(OffsetDateTime::now_utc())
}

fn timestamp(value: OffsetDateTime) -> String {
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
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn blocked_python_worker_delivery_cancels_and_reaps_before_returning() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let (mut child, request) = crate::worker_frames::stopped_worker_request().await;
        let (sender, mut cancel) = watch::channel(false);
        {
            let mut delivery = std::pin::pin!(deliver_python_worker_request_or_cancel(
                &mut child,
                &request,
                &mut cancel,
            ));
            poll_fn(|cx| {
                assert!(delivery.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            sender.send_replace(true);
            assert!(
                timeout(StdDuration::from_secs(10), &mut delivery)
                    .await
                    .unwrap()
                    .unwrap()
            );
        }
        assert!(child.id().is_none());
        assert!(child.try_wait().unwrap().is_some());
    }

    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;

    use tempfile::TempDir;

    use super::*;

    fn test_state(home: &Path, registry: Registry) -> Arc<State> {
        Arc::new(State {
            registry: Mutex::new(registry),
            paths: DaemonPaths::discover(Some(home.to_path_buf())).unwrap(),
            instance_id: "test-instance".to_owned(),
            running: Mutex::new(HashMap::new()),
            snapshot_submission_locks: Mutex::new(HashMap::new()),
            model_task_locks: Mutex::new(HashMap::new()),
            live_progress: Mutex::new(HashMap::new()),
            plans: Mutex::new(HashMap::new()),
            resolve_slots: Semaphore::new(2),
            scheduler_notify: Notify::new(),
            task_notify: Notify::new(),
            shutdown_notify: Notify::new(),
            shutting_down: AtomicBool::new(false),
        })
    }

    fn create_test_model(
        registry: &mut Registry,
        storage_root: &Path,
        model_id: &str,
        task_id: &str,
        revision: &str,
        created_at: &str,
    ) -> (ModelId, TaskId) {
        let model_id: ModelId = model_id.parse().unwrap();
        let task_id: TaskId = task_id.parse().unwrap();
        let staging_key = format!("stg_{revision}");
        registry
            .create_model_with_task(&NewModelTask {
                model_id: model_id.clone(),
                task_id: task_id.clone(),
                model_ref: "owner/repo@main".parse().unwrap(),
                resolved_revision: revision.to_owned(),
                requested_sources: vec![ModelSource::Modelscope],
                actual_source: ModelSource::Modelscope,
                storage_root: storage_root.to_path_buf(),
                final_path: storage_root.join("modelscope/owner/repo").join(revision),
                staging_key: staging_key.clone(),
                temp_path: Some(staging_path(
                    storage_root,
                    &staging_key,
                    ModelSource::Modelscope,
                )),
                files: vec![NewModelFile {
                    relative_path: "config.json".to_owned(),
                    size_bytes: 2,
                    checksum_kind: ChecksumKind::None,
                    checksum_value: None,
                    source_etag: None,
                    verified: false,
                }],
                created_at: created_at.to_owned(),
            })
            .unwrap();
        (model_id, task_id)
    }

    fn transition_test_task(
        registry: &mut Registry,
        task_id: &TaskId,
        expected_status: TaskStatus,
        expected_version: i64,
        next_status: TaskStatus,
    ) -> i64 {
        registry
            .transition_task(
                task_id,
                &TaskTransition {
                    expected_status,
                    expected_version,
                    next_status,
                    changed_at: "2026-08-11T00:00:01.000Z".to_owned(),
                    error_code: None,
                    error_message: None,
                },
            )
            .unwrap()
    }

    async fn assert_model_candidate_page(
        state: &State,
        offset: u64,
        expected_len: usize,
        expected_next_offset: Option<u64>,
    ) {
        let response = resolve_models(
            state,
            ModelResolveParams {
                selector: "owner/repo".parse().unwrap(),
                offset,
                limit: Some(2),
            },
        )
        .await
        .unwrap();
        let IpcResponseKind::ModelCandidates {
            candidates,
            next_offset,
        } = response
        else {
            panic!("expected model candidates");
        };
        assert_eq!(candidates.len(), expected_len);
        assert_eq!(next_offset, expected_next_offset);
    }

    #[tokio::test]
    async fn local_import_is_queued_then_hashed_by_the_task_runner() {
        let directory = TempDir::new().unwrap();
        let model_path = directory.path().join("Qwen3-32B");
        fs::create_dir_all(&model_path).unwrap();
        fs::write(model_path.join("config.json"), b"{}").unwrap();
        fs::write(model_path.join("model.safetensors"), b"weights").unwrap();
        let registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let state = test_state(directory.path(), registry);

        let response = submit_import(
            &state,
            ImportSubmitParams {
                path: model_path,
                recursive: false,
                model: None,
                revision: None,
                source: ModelSource::Local,
                copy: false,
                storage_root: None,
                force: false,
                assume_yes: false,
            },
        )
        .await
        .unwrap();
        let IpcResponseKind::ImportSubmitted { imports } = response else {
            panic!("expected submitted local import");
        };
        assert_eq!(imports.len(), 1);
        let model_id = imports[0].model_id.clone();
        let task_id = imports[0].task_id.clone();
        let queued = state
            .registry
            .lock()
            .await
            .next_queued_task()
            .unwrap()
            .unwrap();

        run_task(Arc::clone(&state), queued).await;

        let details = state
            .registry
            .lock()
            .await
            .model_details(&model_id)
            .unwrap();
        assert_eq!(details.model.latest_task_id, task_id);
        assert_eq!(details.tasks[0].status, TaskStatus::Completed);
        assert_eq!(details.model.resolved_revision.len(), 40);
        assert_eq!(details.content_digest_kind, Some(ChecksumKind::Sha256));
        assert_eq!(details.content_digest.as_deref().map(str::len), Some(64));
        assert!(
            details
                .content_digest
                .as_deref()
                .is_some_and(|digest| digest.starts_with(&details.model.resolved_revision))
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn model_remove_keeps_files_and_history_then_import_restores_registration() {
        let directory = TempDir::new().unwrap();
        let model_path = directory.path().join("Qwen3-32B");
        fs::create_dir_all(&model_path).unwrap();
        fs::write(model_path.join("config.json"), b"{}").unwrap();
        fs::write(model_path.join("model.safetensors"), b"weights").unwrap();
        let registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let state = test_state(directory.path(), registry);
        let params = ImportSubmitParams {
            path: model_path.clone(),
            recursive: false,
            model: None,
            revision: None,
            source: ModelSource::Local,
            copy: false,
            storage_root: None,
            force: false,
            assume_yes: false,
        };
        let IpcResponseKind::ImportSubmitted { imports } =
            submit_import(&state, params.clone()).await.unwrap()
        else {
            panic!("expected import submission");
        };
        let model_id = imports[0].model_id.clone();
        let first_task_id = imports[0].task_id.clone();
        let queued = state
            .registry
            .lock()
            .await
            .next_queued_task()
            .unwrap()
            .unwrap();
        run_task(Arc::clone(&state), queued).await;
        let candidate = state
            .registry
            .lock()
            .await
            .model_candidates(&model_id.as_str().parse().unwrap(), 0, 1)
            .unwrap()
            .remove(0);
        let original_weights = fs::read(model_path.join("model.safetensors")).unwrap();

        let response = remove_model(
            &state,
            ModelRemoveParams {
                model_id: model_id.clone(),
                expected_latest_task_id: candidate.latest_task_id,
                expected_state_version: candidate.latest_task_state_version,
            },
        )
        .await
        .unwrap();
        let IpcResponseKind::ModelRemoved { model } = response else {
            panic!("expected model removal");
        };
        assert!(!model.files_deleted);
        assert!(model.path_existed);
        assert_eq!(
            fs::read(model_path.join("model.safetensors")).unwrap(),
            original_weights
        );
        assert!(
            state
                .registry
                .lock()
                .await
                .model_candidates(&model_id.as_str().parse().unwrap(), 0, 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            state
                .registry
                .lock()
                .await
                .task_details(&first_task_id)
                .unwrap()
                .task
                .model_id,
            model_id
        );
        let info_error = model_info(
            &state,
            ModelInfoParams {
                model: model_id.to_string(),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(
            info_error,
            RequestError::User {
                code: ErrorCode::ModelNotFoundLocal,
                ..
            }
        ));

        let IpcResponseKind::ImportSubmitted { imports } =
            submit_import(&state, params).await.unwrap()
        else {
            panic!("expected restoration import submission");
        };
        assert_eq!(imports[0].model_id, model_id);
        let restoration_task_id = imports[0].task_id.clone();
        let registry = state.registry.lock().await;
        assert!(
            registry
                .list_models(ModelListStatus::Completed)
                .unwrap()
                .is_empty()
        );
        for status in [ModelListStatus::Active, ModelListStatus::All] {
            let listed = registry.list_models(status).unwrap();
            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].model_id, model_id);
            assert_eq!(listed[0].task_id, restoration_task_id);
            assert_eq!(listed[0].status, TaskStatus::Queued);
            assert_eq!(listed[0].revision, "calculating");
        }
        drop(registry);
        let queued = state
            .registry
            .lock()
            .await
            .next_queued_task()
            .unwrap()
            .unwrap();
        run_task(Arc::clone(&state), queued).await;
        let details = state
            .registry
            .lock()
            .await
            .model_details(&model_id)
            .unwrap();
        assert!(details.model.removed_at.is_none());
        assert_eq!(details.tasks.len(), 2);
        assert_eq!(
            state
                .registry
                .lock()
                .await
                .list_models(ModelListStatus::Completed)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            fs::read(model_path.join("model.safetensors")).unwrap(),
            original_weights
        );
    }

    #[tokio::test]
    async fn model_remove_rejects_an_active_task() {
        let directory = TempDir::new().unwrap();
        let storage_root = directory.path().join("models");
        fs::create_dir_all(&storage_root).unwrap();
        let mut registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let (model_id, task_id) = create_test_model(
            &mut registry,
            &storage_root,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "rev-a",
            "2026-08-11T00:00:00.000Z",
        );
        let state = test_state(directory.path(), registry);

        let error = remove_model(
            &state,
            ModelRemoveParams {
                model_id,
                expected_latest_task_id: task_id.clone(),
                expected_state_version: 0,
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(
            error,
            RequestError::Registry(RegistryError::ModelActive(id)) if id == task_id
        ));
    }

    async fn assert_stale_task_reads_are_rejected(
        state: &State,
        task_id: &TaskId,
        model_id: &ModelId,
    ) {
        let params = TaskIdParams {
            task_id: task_id.clone(),
            expected_model_id: Some(model_id.clone()),
        };
        let info_error = task_info(state, params).await.unwrap_err();
        assert!(matches!(
            info_error,
            RequestError::Registry(RegistryError::StateConflict(ref stale_task_id))
                if stale_task_id == task_id
        ));

        let watch_error = load_task_snapshot(state, task_id, Some(model_id))
            .await
            .unwrap_err();
        assert!(matches!(
            watch_error,
            RequestError::Registry(RegistryError::StateConflict(ref stale_task_id))
                if stale_task_id == task_id
        ));
    }

    fn large_model_candidate(index: u64) -> modelship_core::registry::ModelCandidate {
        let suffix = format!("{index:026}");
        modelship_core::registry::ModelCandidate {
            model_id: format!("mdl_{suffix}").parse().unwrap(),
            model_ref: "owner/repo".to_owned(),
            requested_revision: Some("main".to_owned()),
            resolved_revision: "r".repeat(20_000),
            source: ModelSource::Modelscope,
            final_path: PathBuf::from(format!("/models/{}/snapshot", "p".repeat(20_000))),
            verification_status: modelship_core::domain::VerificationStatus::Pending,
            size_bytes: None,
            updated_at: "2026-08-11T00:00:00.000Z".to_owned(),
            latest_task_id: format!("pull_{suffix}").parse().unwrap(),
            latest_task_status: TaskStatus::Queued,
            latest_task_state_version: 0,
        }
    }

    #[test]
    fn model_resolution_page_respects_the_ipc_byte_budget() {
        let candidates = (1..=40).map(large_model_candidate).collect();
        let (page, next_offset) =
            finish_model_resolution_page(candidates, 7, RESOLUTION_PAGE_SIZE).unwrap();

        assert!(page.len() < 40);
        assert_eq!(next_offset, Some(7 + page.len() as u64));
        let response = IpcResponse::new(
            "req_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            IpcResponseKind::ModelCandidates {
                candidates: page,
                next_offset,
            },
        );
        assert!(serde_json::to_vec(&response).unwrap().len() <= MAX_FRAME_LENGTH);
    }

    #[test]
    fn timestamp_is_fixed_width_utc_milliseconds() {
        let value = timestamp(OffsetDateTime::from_unix_timestamp(0).unwrap());
        assert_eq!(value, "1970-01-01T00:00:00.000Z");
    }

    #[tokio::test]
    async fn resolution_handlers_return_bounded_pages() {
        let directory = TempDir::new().unwrap();
        let home = directory.path().join("home");
        let storage = directory.path().join("storage");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&storage).unwrap();
        let mut registry = Registry::open(&home.join(DATABASE_NAME)).unwrap();
        for (model_id, task_id, revision, created_at) in [
            (
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "pull_01ARZ3NDEKTSV4RRFFQ69G5FAY",
                "rev-a",
                "2026-08-11T00:00:01.000Z",
            ),
            (
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
                "pull_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
                "rev-b",
                "2026-08-11T00:00:02.000Z",
            ),
            (
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX",
                "pull_01ARZ3NDEKTSV4RRFFQ69G5FB0",
                "rev-c",
                "2026-08-11T00:00:03.000Z",
            ),
        ] {
            create_test_model(
                &mut registry,
                &storage,
                model_id,
                task_id,
                revision,
                created_at,
            );
        }
        let state = test_state(&home, registry);

        assert_model_candidate_page(&state, 0, 2, Some(2)).await;
        assert_model_candidate_page(&state, 2, 1, None).await;

        let first_tasks = resolve_tasks(
            &state,
            TaskResolveParams {
                selector: "pull_01ARZ3NDEKTS".parse().unwrap(),
                offset: 0,
                limit: Some(2),
            },
        )
        .await
        .unwrap();
        let IpcResponseKind::TaskCandidates {
            task_ids,
            next_offset,
        } = first_tasks
        else {
            panic!("expected task candidates");
        };
        assert_eq!(task_ids.len(), 2);
        assert_eq!(next_offset, Some(2));

        let error = resolve_models(
            &state,
            ModelResolveParams {
                selector: "owner/repo".parse().unwrap(),
                offset: 0,
                limit: Some(0),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(request_failure_code(&error), ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn stale_retry_selection_is_rejected_before_restart_cleanup() {
        let directory = TempDir::new().unwrap();
        let home = directory.path().join("home");
        let storage = directory.path().join("storage");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&storage).unwrap();
        let mut registry = Registry::open(&home.join(DATABASE_NAME)).unwrap();
        let (model_id, failed_task_id) = create_test_model(
            &mut registry,
            &storage,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAY",
            "rev-a",
            "2026-08-11T00:00:01.000Z",
        );
        let version = transition_test_task(
            &mut registry,
            &failed_task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        transition_test_task(
            &mut registry,
            &failed_task_id,
            TaskStatus::Resolving,
            version,
            TaskStatus::Failed,
        );

        let old_staging_root = storage.join(".modelship-staging/stg_rev-a");
        fs::create_dir_all(&old_staging_root).unwrap();
        fs::write(old_staging_root.join("keep"), "not deleted").unwrap();
        let newer_task_id: TaskId = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAZ".parse().unwrap();
        registry
            .create_task_for_model(&NewTask {
                task_id: newer_task_id.clone(),
                model_id: model_id.clone(),
                parent_task_id: Some(failed_task_id.clone()),
                staging_key: "stg_newer".to_owned(),
                source: ModelSource::Modelscope,
                requested_revision: Some("main".to_owned()),
                requested_sources: vec![ModelSource::Modelscope],
                temp_path: Some(staging_path(&storage, "stg_newer", ModelSource::Modelscope)),
                resolved_revision: "rev-a".to_owned(),
                final_path: storage.join("modelscope/owner/repo/rev-a"),
                files: None,
                created_at: "2026-08-11T00:00:03.000Z".to_owned(),
            })
            .unwrap();
        let state = test_state(&home, registry);
        assert_stale_task_reads_are_rejected(&state, &failed_task_id, &model_id).await;

        let error = retry_task(
            &state,
            TaskRetryParams {
                task_id: failed_task_id.clone(),
                restart: true,
                expected_model_id: Some(model_id.clone()),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            RequestError::Registry(RegistryError::StateConflict(ref task_id))
                if task_id == &failed_task_id
        ));
        assert_eq!(
            fs::read_to_string(old_staging_root.join("keep")).unwrap(),
            "not deleted"
        );

        let error = retry_task(
            &state,
            TaskRetryParams {
                task_id: failed_task_id,
                restart: true,
                expected_model_id: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            RequestError::Registry(RegistryError::StateConflict(ref task_id))
                if task_id == &newer_task_id
        ));
        assert_eq!(
            fs::read_to_string(old_staging_root.join("keep")).unwrap(),
            "not deleted"
        );
        assert_eq!(
            state
                .registry
                .lock()
                .await
                .task_details(&newer_task_id)
                .unwrap()
                .task
                .status,
            TaskStatus::Queued
        );
    }

    #[test]
    fn fake_settings_have_bounded_nonzero_step() {
        let settings = FakeSettings::from_environment();
        assert!(settings.total_bytes > 0);
        assert!(settings.step_bytes > 0);
    }

    #[test]
    fn explicit_worker_python_has_priority() {
        assert_eq!(
            resolve_worker_python(
                Some(std::ffi::OsString::from("/opt/modelship/custom-python")),
                Some(Path::new("/irrelevant/modelshipd")),
            ),
            std::ffi::OsString::from("/opt/modelship/custom-python")
        );
    }

    #[test]
    fn installed_worker_python_is_discovered_beside_daemon() {
        let directory = TempDir::new().unwrap();
        let daemon = directory.path().join("prefix/bin/modelshipd");
        let installed = directory
            .path()
            .join("prefix/lib/modelship/venv/bin/python3");
        fs::create_dir_all(daemon.parent().unwrap()).unwrap();
        fs::create_dir_all(installed.parent().unwrap()).unwrap();
        fs::write(&daemon, "daemon").unwrap();
        fs::write(&installed, "python").unwrap();

        assert_eq!(
            resolve_worker_python(None, Some(&daemon)),
            daemon
                .parent()
                .unwrap()
                .join("../lib/modelship/venv/bin/python3")
                .into_os_string()
        );
    }

    #[test]
    fn worker_python_falls_back_to_path_when_runtime_is_absent() {
        assert_eq!(
            resolve_worker_python(None, Some(Path::new("/opt/modelship/bin/modelshipd"))),
            std::ffi::OsString::from("python3")
        );
    }

    #[test]
    fn fallback_policy_only_allows_source_availability_failures() {
        for code in [
            ErrorCode::ModelNotFound,
            ErrorCode::RevisionNotFound,
            ErrorCode::NetworkError,
            ErrorCode::RateLimited,
            ErrorCode::ServerError,
        ] {
            assert!(allows_fallback(code), "{code} should allow fallback");
        }
        for code in [
            ErrorCode::AuthRequired,
            ErrorCode::Forbidden,
            ErrorCode::LicenseRequired,
            ErrorCode::IntegrityError,
            ErrorCode::DiskFull,
            ErrorCode::WorkerProtocolError,
        ] {
            assert!(!allows_fallback(code), "{code} must not allow fallback");
        }
        assert!(has_later_source(
            &[ModelSource::Modelscope, ModelSource::Huggingface],
            ModelSource::Modelscope,
        ));
        assert!(!has_later_source(
            &[ModelSource::Modelscope, ModelSource::Huggingface],
            ModelSource::Huggingface,
        ));
    }

    #[test]
    fn retry_delay_configuration_requires_exactly_three_milliseconds() {
        assert_eq!(
            retry_delays_from(Some("1,2,3")),
            [
                StdDuration::from_millis(1),
                StdDuration::from_millis(2),
                StdDuration::from_millis(3),
            ]
        );
        assert_eq!(
            retry_delays_from(Some("1,invalid,3")),
            [
                StdDuration::from_secs(2),
                StdDuration::from_secs(5),
                StdDuration::from_secs(10),
            ]
        );
    }

    #[test]
    fn manifest_rejects_a_total_that_disagrees_with_files() {
        let error = registry_manifest(
            &[WorkerFile {
                relative_path: "config.json".to_owned(),
                size_bytes: Some(2),
                checksum_kind: ChecksumKind::None,
                checksum_value: None,
                source_etag: None,
            }],
            Some(3),
            false,
        )
        .unwrap_err();
        assert_eq!(request_failure_code(&error), ErrorCode::IntegrityError);
    }

    #[test]
    fn worker_events_must_match_request_version_and_sequence() {
        let mut event = WorkerEvent {
            protocol_version: WORKER_PROTOCOL_VERSION,
            request_id: "req_expected".to_owned(),
            sequence: 1,
            event: WorkerEventKind::Ready {
                runtime: modelship_core::worker_protocol::WorkerRuntime {
                    python_version: "3.10.0".to_owned(),
                    dependencies: BTreeMap::new(),
                },
            },
        };
        assert!(validate_worker_event(&event, "req_expected", 1).is_ok());
        let error = validate_worker_event(&event, "req_expected", 0).unwrap_err();
        assert_eq!(error.code, ErrorCode::WorkerProtocolError);
        assert!(validate_worker_event(&event, "req_other", 1).is_err());
        event.protocol_version -= 1;
        let error = validate_worker_event(&event, "req_expected", 1).unwrap_err();
        assert!(error.message.contains("does not match daemon version"));
    }

    #[test]
    fn worker_file_progress_is_bounded_by_the_manifest() {
        let files = vec![NewModelFile {
            relative_path: "weights/model.bin".to_owned(),
            size_bytes: 1_024,
            checksum_kind: ChecksumKind::None,
            checksum_value: None,
            source_etag: None,
            verified: false,
        }];
        let progress = worker_file_progress(
            &files,
            "weights/model.bin".to_owned(),
            512,
            Some(1_024),
            FileProgressStatus::Downloading,
            Some(128),
            Some(4),
        )
        .unwrap();
        assert_eq!(progress.bytes_downloaded, 512);

        for result in [
            worker_file_progress(
                &files,
                "other.bin".to_owned(),
                1,
                Some(1_024),
                FileProgressStatus::Downloading,
                None,
                None,
            ),
            worker_file_progress(
                &files,
                "weights/model.bin".to_owned(),
                512,
                Some(2_048),
                FileProgressStatus::Downloading,
                None,
                None,
            ),
            worker_file_progress(
                &files,
                "weights/model.bin".to_owned(),
                512,
                Some(1_024),
                FileProgressStatus::Cached,
                None,
                None,
            ),
        ] {
            let error = result.unwrap_err();
            assert_eq!(request_failure_code(&error), ErrorCode::WorkerProtocolError);
        }
    }

    #[test]
    fn restored_file_progress_does_not_regress_on_zero_resume_callback() {
        let manifest = vec![NewModelFile {
            relative_path: "weights.bin".to_owned(),
            size_bytes: 100,
            checksum_kind: ChecksumKind::None,
            checksum_value: None,
            source_etag: None,
            verified: false,
        }];
        let previous = vec![TaskFileProgress {
            relative_path: "weights.bin".to_owned(),
            bytes_downloaded: 40,
            bytes_total: Some(100),
            status: FileProgressStatus::Downloading,
            speed_bytes_per_second: None,
            eta_seconds: None,
        }];
        let merged = merge_file_progress(
            &manifest,
            &previous,
            [TaskFileProgress {
                relative_path: "weights.bin".to_owned(),
                bytes_downloaded: 0,
                bytes_total: Some(100),
                status: FileProgressStatus::Retrying,
                speed_bytes_per_second: None,
                eta_seconds: None,
            }],
        )
        .unwrap();
        assert_eq!(merged[0].bytes_downloaded, 40);
    }

    #[test]
    fn resolved_revision_must_be_one_safe_path_component() {
        for revision in ["commit", "abc-123", "refs_pr_2"] {
            validate_resolved_revision(revision).unwrap();
        }
        for revision in [
            "",
            ".",
            "..",
            "refs/pr/2",
            "../../../../tmp/target",
            "/tmp/target",
        ] {
            assert!(
                validate_resolved_revision(revision).is_err(),
                "{revision:?} must be rejected"
            );
        }
    }

    #[test]
    fn separate_revision_uses_model_reference_validation() {
        assert!(parse_pull_model_ref("owner/repo", Some("refs/pr/2".to_owned())).is_ok());
        assert!(parse_pull_model_ref("owner/repo", Some("../escape".to_owned())).is_err());
        assert!(parse_pull_model_ref("owner/repo", Some("bad\\revision".to_owned())).is_err());
    }

    #[test]
    fn daemon_lock_allows_only_one_instance() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("daemon.lock");
        let first = acquire_daemon_lock(&path, "first").unwrap().unwrap();
        assert!(acquire_daemon_lock(&path, "second").unwrap().is_none());
        assert_eq!(fs::read_to_string(&path).unwrap(), "first");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        drop(first);
        // A concurrently spawned test child can briefly inherit this descriptor before exec.
        let started = Instant::now();
        let second = loop {
            if let Some(lock) = acquire_daemon_lock(&path, "second").unwrap() {
                break lock;
            }
            assert!(started.elapsed() < StdDuration::from_secs(1));
            std::thread::sleep(StdDuration::from_millis(1));
        };
        assert_eq!(fs::read_to_string(&path).unwrap(), "second");
        drop(second);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn shutdown_client_stops_an_idle_daemon() {
        let directory = TempDir::new().unwrap();
        let home = directory.path().join("home");
        let socket = home.join(SOCKET_NAME);
        let daemon_home = home.clone();
        let daemon = tokio::spawn(async move { run_daemon(Some(daemon_home), false).await });
        let started = Instant::now();
        while !socket.exists() {
            assert!(started.elapsed() < DAEMON_SHUTDOWN_TIMEOUT);
            sleep(StdDuration::from_millis(10)).await;
        }

        assert_eq!(
            shutdown_daemon(Some(home)).await.unwrap(),
            DaemonShutdownOutcome::Stopped
        );
        assert_eq!(
            timeout(StdDuration::from_secs(3), daemon)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            DaemonOutcome::Stopped
        );
        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn shutdown_notification_survives_subscriber_race() {
        let directory = TempDir::new().unwrap();
        let registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let state = test_state(directory.path(), registry);
        request_shutdown(&state);
        assert!(state.shutting_down.load(Ordering::SeqCst));
        timeout(
            StdDuration::from_millis(50),
            state.shutdown_notify.notified(),
        )
        .await
        .expect("shutdown permit should be retained");
    }

    #[test]
    fn recognizes_only_explicit_supported_upgrade_protocol_mismatches() {
        let request_id = modelship_core::domain::RequestId::new();
        let v1_mismatch = IpcResponse {
            protocol_version: 1,
            request_id: request_id.clone(),
            response: IpcResponseKind::Error {
                error: modelship_core::ipc::IpcError {
                    code: ErrorCode::ProtocolVersionMismatch,
                    message: "unsupported IPC protocol version 3; expected 1".to_owned(),
                    retryable: false,
                    action: None,
                },
            },
        };
        assert!(is_upgrade_protocol_mismatch(&v1_mismatch));
        let v2_mismatch = IpcResponse {
            protocol_version: 2,
            request_id: request_id.clone(),
            response: v1_mismatch.response.clone(),
        };
        assert!(is_upgrade_protocol_mismatch(&v2_mismatch));

        let current = IpcResponse {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: request_id.clone(),
            response: v1_mismatch.response.clone(),
        };
        assert!(!is_upgrade_protocol_mismatch(&current));
        let unrelated = IpcResponse {
            protocol_version: MIN_UPGRADE_IPC_PROTOCOL_VERSION,
            request_id,
            response: IpcResponseKind::Acknowledged,
        };
        assert!(!is_upgrade_protocol_mismatch(&unrelated));
    }

    #[test]
    fn worker_liveness_rejects_changed_or_released_daemon_instance() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("daemon.lock");
        let lock = acquire_daemon_lock(&path, "expected").unwrap().unwrap();
        ensure_daemon_instance(&path, "expected").unwrap();

        fs::write(&path, "replacement").unwrap();
        assert!(matches!(
            ensure_daemon_instance(&path, "expected"),
            Err(DaemonError::FakeWorker(message)) if message.contains("instance changed")
        ));

        fs::write(&path, "expected").unwrap();
        // Parallel worker-spawn tests can briefly inherit this open file before
        // exec closes it. Release the lock explicitly so this liveness check
        // observes a synchronized release, independent of those child copies.
        FileExt::unlock(&lock).unwrap();
        drop(lock);
        assert!(matches!(
            ensure_daemon_instance(&path, "expected"),
            Err(DaemonError::FakeWorker(message)) if message.contains("lock was released")
        ));
    }

    #[test]
    fn oversized_log_is_rotated_before_reopening() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("modelshipd.log");
        fs::write(&path, b"oversized").unwrap();
        rotate_log_if_needed(&path, 4).unwrap();
        assert!(!path.exists());
        assert_eq!(
            fs::read(directory.path().join("modelshipd.log.1")).unwrap(),
            b"oversized"
        );
    }

    #[test]
    fn staging_root_rejects_path_components() {
        let storage = Path::new("/models");
        assert_eq!(
            validated_staging_root(storage, "stg_valid").unwrap(),
            Path::new("/models/.modelship-staging/stg_valid")
        );
        assert!(validated_staging_root(storage, "../outside").is_err());
        assert!(validated_staging_root(storage, "stg_nested/key").is_err());
    }
}
