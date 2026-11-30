use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::io;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use modelship_core::v1::contract::{CliError, OutputDocument};
use modelship_core::v1::domain::{ErrorCode, TaskId, TaskKind};
use modelship_core::v1::ipc::{
    EmptyParams, FrameError, HealthResult, IPC_PROTOCOL_VERSION, IpcMethod, IpcRequest,
    IpcResponse, IpcResponseBody, IpcResult, MAX_PAGE_SIZE, RequestId, WatchParams,
    read_json_frame, write_json_frame,
};
use modelship_core::v1::request::{ListRequest, ModelListState, TaskListRequest, TaskListState};
use thiserror::Error;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::time::timeout;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep};

const START_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Debug, Default)]
pub struct CursorTracker {
    seen: HashSet<String>,
}

#[must_use]
pub fn overview_requests() -> [IpcMethod; 3] {
    [
        IpcMethod::ModelsList(ListRequest {
            query: None,
            state: ModelListState::All,
            source: None,
            limit: Some(MAX_PAGE_SIZE),
            cursor: None,
        }),
        IpcMethod::TasksList(TaskListRequest {
            state: TaskListState::Active,
            kind: None,
            query: None,
            limit: None,
            cursor: None,
        }),
        IpcMethod::TasksList(TaskListRequest {
            state: TaskListState::Failed,
            kind: None,
            query: None,
            limit: Some(MAX_PAGE_SIZE),
            cursor: None,
        }),
    ]
}

impl CursorTracker {
    /// Records one server cursor and rejects repeated or non-advancing values.
    ///
    /// # Errors
    ///
    /// Returns `IPC_PROTOCOL_ERROR` when a paginated response would loop.
    pub fn observe(
        &mut self,
        current: Option<&str>,
        next: Option<&str>,
    ) -> Result<(), ClientError> {
        let Some(next) = next else {
            return Ok(());
        };
        if current == Some(next) || !self.seen.insert(next.to_owned()) {
            return Err(ClientError::UnexpectedResult(
                "paginated IPC cursor repeated or did not advance".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V1ClientPaths {
    pub home: PathBuf,
    pub socket: PathBuf,
    pub log: PathBuf,
}

impl V1ClientPaths {
    #[must_use]
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        Self {
            socket: home.join("daemon-v1.sock"),
            log: home.join("logs/modelshipd-v1.log"),
            home,
        }
    }
}

#[derive(Debug, Clone)]
pub struct V1Client {
    paths: V1ClientPaths,
    daemon_binary: PathBuf,
    daemon_environment: BTreeMap<OsString, OsString>,
}

pub(super) enum WatchUpdate<'a> {
    Document(&'a OutputDocument),
    Tick,
}

pub(super) struct ForegroundLease {
    reader: BufReader<UnixStream>,
    socket: PathBuf,
}

impl ForegroundLease {
    pub(super) async fn wait(mut self) -> Result<(), ClientError> {
        let mut bytes = Vec::new();
        tokio::select! {
            read = self.reader.read_to_end(&mut bytes) => {
                read.map_err(|source| ClientError::Io {
                    operation: "wait for foreground server lease",
                    path: self.socket.clone(),
                    source,
                })?;
            }
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(|source| ClientError::Io {
                    operation: "wait for foreground interrupt",
                    path: self.socket.clone(),
                    source,
                })?;
                self.reader.get_mut().shutdown().await.map_err(|source| ClientError::Io {
                    operation: "release foreground server lease",
                    path: self.socket.clone(),
                    source,
                })?;
                timeout(START_TIMEOUT, self.reader.read_to_end(&mut bytes))
                    .await
                    .map_err(|_| ClientError::UnexpectedResult(
                        "daemon did not release the foreground server lease".to_owned(),
                    ))?
                    .map_err(|source| ClientError::Io {
                        operation: "wait for foreground server shutdown",
                        path: self.socket.clone(),
                        source,
                    })?;
            }
        }
        if bytes.is_empty() {
            Ok(())
        } else {
            Err(ClientError::UnexpectedResult(
                "foreground server lease returned unexpected IPC data".to_owned(),
            ))
        }
    }
}

impl V1Client {
    #[must_use]
    pub fn new(home: impl Into<PathBuf>, daemon_binary: impl Into<PathBuf>) -> Self {
        Self {
            paths: V1ClientPaths::new(home),
            daemon_binary: daemon_binary.into(),
            daemon_environment: BTreeMap::new(),
        }
    }

    /// Adds an environment variable to daemon processes started by this
    /// client without mutating the caller's process environment.
    #[must_use]
    pub fn with_daemon_environment(
        mut self,
        key: impl Into<OsString>,
        value: impl Into<OsString>,
    ) -> Self {
        self.daemon_environment.insert(key.into(), value.into());
        self
    }

    /// Discovers the daemon beside the current executable or from the explicit
    /// `MODELSHIP_DAEMON_PATH` test/install override.
    ///
    /// # Errors
    ///
    /// Returns an I/O error when the current executable cannot be inspected.
    pub fn discover(home: impl Into<PathBuf>) -> Result<Self, ClientError> {
        let daemon_binary = match std::env::var_os("MODELSHIP_DAEMON_PATH") {
            Some(path) => PathBuf::from(path),
            None => std::env::current_exe()
                .map_err(|source| ClientError::Io {
                    operation: "locate current executable",
                    path: PathBuf::from("/proc/self/exe"),
                    source,
                })?
                .with_file_name("modelshipd"),
        };
        Ok(Self::new(home, daemon_binary))
    }

    #[must_use]
    pub const fn paths(&self) -> &V1ClientPaths {
        &self.paths
    }

    /// Connects to the one effective daemon, starting it on demand when the
    /// private v1 socket is absent.
    ///
    /// # Errors
    ///
    /// Returns a stable startup, protocol, IPC, or daemon error.
    pub async fn ensure_ready(&self) -> Result<HealthResult, ClientError> {
        match self.health_once().await {
            Ok(health) => return Ok(health),
            Err(error) if error.is_connect_failure() => {}
            Err(error) => return Err(error),
        }

        self.spawn_daemon()?;
        let deadline = Instant::now() + START_TIMEOUT;
        loop {
            match self.health_once().await {
                Ok(health) => return Ok(health),
                Err(error) if error.is_connect_failure() && Instant::now() < deadline => {
                    sleep(RETRY_INTERVAL).await;
                }
                Err(error) if error.is_connect_failure() => {
                    return Err(ClientError::DaemonStart {
                        log: self.paths.log.clone(),
                    });
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Sends one non-streaming v1 request after ensuring daemon readiness.
    ///
    /// # Errors
    ///
    /// Returns a stable client error for transport, envelope, or daemon errors.
    pub async fn request(&self, method: IpcMethod) -> Result<IpcResult, ClientError> {
        self.ensure_ready().await?;
        self.exchange(IpcRequest::new(method)).await
    }

    pub(super) async fn foreground_request(
        &self,
        method: IpcMethod,
    ) -> Result<(IpcResult, ForegroundLease), ClientError> {
        self.ensure_ready().await?;
        let request = IpcRequest::new(method);
        let request_id = request.request_id.clone();
        let mut stream = UnixStream::connect(&self.paths.socket)
            .await
            .map_err(|source| self.io("connect to v1 daemon", source))?;
        write_json_frame(&mut stream, &request).await?;
        let mut reader = BufReader::new(stream);
        let response = read_json_frame::<_, IpcResponse>(&mut reader)
            .await?
            .ok_or_else(|| ClientError::UnexpectedResult("empty IPC response".to_owned()))?;
        validate_response(&response, &request_id)?;
        match response.body {
            IpcResponseBody::Success { result } => Ok((
                result,
                ForegroundLease {
                    reader,
                    socket: self.paths.socket.clone(),
                },
            )),
            IpcResponseBody::Error { error } => Err(ClientError::Remote(error)),
        }
    }

    /// Watches durable task snapshots, reconnecting with the last observed
    /// state version when the daemon or socket disconnects.
    ///
    /// # Errors
    ///
    /// Returns a stable error when reconnect cannot succeed within five seconds
    /// or a response violates the IPC envelope.
    pub async fn watch(
        &self,
        task_id: TaskId,
        after_state_version: Option<u64>,
    ) -> Result<Vec<OutputDocument>, ClientError> {
        let mut documents = Vec::new();
        self.watch_with(task_id, after_state_version, |document| {
            documents.push(document.clone());
        })
        .await?;
        Ok(documents)
    }

    /// Watches durable task snapshots and invokes `on_document` as each new
    /// state version arrives. The callback runs on the client task, so callers
    /// can render text or JSONL without waiting for the terminal event.
    ///
    /// # Errors
    ///
    /// Returns a stable error when reconnect cannot succeed within five
    /// seconds or a response violates the IPC envelope.
    pub async fn watch_with<F>(
        &self,
        task_id: TaskId,
        after_state_version: Option<u64>,
        mut on_document: F,
    ) -> Result<OutputDocument, ClientError>
    where
        F: FnMut(&OutputDocument),
    {
        self.watch_with_updates(task_id, after_state_version, None, |update| {
            if let WatchUpdate::Document(document) = update {
                on_document(document);
            }
            true
        })
        .await
    }

    /// Watches durable task snapshots and optionally emits local periodic
    /// ticks while waiting for the next daemon frame.
    ///
    /// # Errors
    ///
    /// Returns a stable error when reconnect cannot succeed within five
    /// seconds or a response violates the IPC envelope.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn watch_with_updates<F>(
        &self,
        task_id: TaskId,
        after_state_version: Option<u64>,
        tick_interval: Option<Duration>,
        mut on_update: F,
    ) -> Result<OutputDocument, ClientError>
    where
        F: for<'a> FnMut(WatchUpdate<'a>) -> bool,
    {
        let mut after = after_state_version;
        let mut receipt_seen = false;
        loop {
            let deadline = Instant::now() + START_TIMEOUT;
            self.ensure_ready().await?;
            let request = IpcRequest::new(IpcMethod::TaskWatch(WatchParams {
                task_id: task_id.clone(),
                after_state_version: after,
            }));
            let request_id = request.request_id.clone();
            let mut stream = match UnixStream::connect(&self.paths.socket).await {
                Ok(stream) => stream,
                Err(source) if Instant::now() < deadline => {
                    let _ = source;
                    sleep(RETRY_INTERVAL).await;
                    continue;
                }
                Err(source) => return Err(self.io("connect to v1 daemon", source)),
            };
            write_json_frame(&mut stream, &request).await?;
            let mut reader = BufReader::new(stream);
            let mut ticker = tick_interval.map(|period| {
                let mut ticker = interval_at(Instant::now() + period, period);
                ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                ticker
            });
            loop {
                let response = if let Some(ticker) = ticker.as_mut() {
                    let read = read_json_frame::<_, IpcResponse>(&mut reader);
                    tokio::pin!(read);
                    loop {
                        tokio::select! {
                            response = &mut read => break response?,
                            _ = ticker.tick() => {
                                if !on_update(WatchUpdate::Tick) {
                                    return Err(ClientError::UnexpectedResult(
                                        "watch callback stopped".to_owned(),
                                    ));
                                }
                            },
                        }
                    }
                } else {
                    read_json_frame::<_, IpcResponse>(&mut reader).await?
                };
                let Some(response) = response else { break };
                validate_response(&response, &request_id)?;
                match response.body {
                    IpcResponseBody::Error { error } => return Err(ClientError::Remote(error)),
                    IpcResponseBody::Success {
                        result: IpcResult::Document(document),
                    } => {
                        if let OutputDocument::TransferReceipt(envelope) = document.as_ref() {
                            if envelope.data.local_task_id != task_id {
                                return Err(ClientError::UnexpectedResult(
                                    "task.watch returned a receipt for another task".to_owned(),
                                ));
                            }
                            if !receipt_seen {
                                receipt_seen = true;
                                if !on_update(WatchUpdate::Document(document.as_ref())) {
                                    return Err(ClientError::UnexpectedResult(
                                        "watch callback stopped".to_owned(),
                                    ));
                                }
                            }
                            continue;
                        }
                        let (version, terminal, requires_receipt) = document_state(&document)
                            .ok_or_else(|| {
                                ClientError::UnexpectedResult(
                                    "task.watch returned a non-task document".to_owned(),
                                )
                            })?;
                        if requires_receipt && !receipt_seen {
                            return Err(ClientError::UnexpectedResult(
                                "completed push omitted its transfer receipt".to_owned(),
                            ));
                        }
                        if after.is_none_or(|previous| version > previous) {
                            after = Some(version);
                            if !on_update(WatchUpdate::Document(document.as_ref())) {
                                return Err(ClientError::UnexpectedResult(
                                    "watch callback stopped".to_owned(),
                                ));
                            }
                        }
                        if terminal {
                            return Ok(*document);
                        }
                    }
                    IpcResponseBody::Success { .. } => {
                        return Err(ClientError::UnexpectedResult(
                            "task.watch returned a non-document result".to_owned(),
                        ));
                    }
                }
            }
            sleep(RETRY_INTERVAL).await;
        }
    }

    async fn health_once(&self) -> Result<HealthResult, ClientError> {
        match self
            .exchange(IpcRequest::new(IpcMethod::DaemonHealth(
                EmptyParams::default(),
            )))
            .await?
        {
            IpcResult::Health(health) => Ok(health),
            _ => Err(ClientError::UnexpectedResult(
                "daemon.health returned a non-health result".to_owned(),
            )),
        }
    }

    async fn exchange(&self, request: IpcRequest) -> Result<IpcResult, ClientError> {
        let request_id = request.request_id.clone();
        let mut stream = UnixStream::connect(&self.paths.socket)
            .await
            .map_err(|source| self.io("connect to v1 daemon", source))?;
        write_json_frame(&mut stream, &request).await?;
        let response = read_json_frame::<_, IpcResponse>(&mut BufReader::new(stream))
            .await?
            .ok_or_else(|| ClientError::UnexpectedResult("empty IPC response".to_owned()))?;
        validate_response(&response, &request_id)?;
        match response.body {
            IpcResponseBody::Success { result } => Ok(result),
            IpcResponseBody::Error { error } => Err(ClientError::Remote(error)),
        }
    }

    fn spawn_daemon(&self) -> Result<(), ClientError> {
        let mut command = Command::new(&self.daemon_binary);
        command
            .arg("--v1")
            .arg("--detach-session")
            .arg("--home")
            .arg(&self.paths.home)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command.envs(&self.daemon_environment);
        let mut child = command.spawn().map_err(|source| ClientError::Io {
            operation: "start v1 daemon",
            path: self.daemon_binary.clone(),
            source,
        })?;
        tokio::spawn(async move {
            let _ = child.wait().await;
        });
        Ok(())
    }

    fn io(&self, operation: &'static str, source: io::Error) -> ClientError {
        ClientError::Io {
            operation,
            path: self.paths.socket.clone(),
            source,
        }
    }
}

#[cfg(test)]
mod tests {
    use modelship_core::v1::ipc::IpcResponse;

    use super::*;

    #[test]
    fn response_validation_distinguishes_protocol_and_request_id_mismatches() {
        let expected = RequestId::new();
        let mut response = IpcResponse::success(
            expected.clone(),
            IpcResult::Health(HealthResult {
                daemon_version: "test".to_owned(),
                daemon_pid: 1,
                protocol_version: IPC_PROTOCOL_VERSION,
            }),
        );
        response.protocol_version = 5;
        let error = validate_response(&response, &expected).unwrap_err();
        assert_eq!(error.code(), ErrorCode::ProtocolVersionMismatch);
        assert!(matches!(
            error,
            ClientError::ProtocolVersion {
                expected: IPC_PROTOCOL_VERSION,
                actual: 5
            }
        ));

        response.protocol_version = IPC_PROTOCOL_VERSION;
        response.request_id = RequestId::new();
        assert_eq!(
            validate_response(&response, &expected).unwrap_err().code(),
            ErrorCode::IpcProtocolError
        );
    }

    #[test]
    fn cursor_tracker_rejects_repeat_and_non_advancement() {
        let mut tracker = CursorTracker::default();
        tracker.observe(None, Some("first")).unwrap();
        tracker.observe(Some("first"), Some("second")).unwrap();
        assert_eq!(
            tracker
                .observe(Some("second"), Some("second"))
                .unwrap_err()
                .code(),
            ErrorCode::IpcProtocolError
        );
        assert_eq!(
            tracker.observe(None, Some("first")).unwrap_err().code(),
            ErrorCode::IpcProtocolError
        );
    }
}

fn validate_response(response: &IpcResponse, request_id: &RequestId) -> Result<(), ClientError> {
    if response.protocol_version != IPC_PROTOCOL_VERSION {
        return Err(ClientError::ProtocolVersion {
            expected: IPC_PROTOCOL_VERSION,
            actual: response.protocol_version,
        });
    }
    if response.request_id != *request_id {
        return Err(ClientError::RequestId {
            expected: request_id.clone(),
            actual: response.request_id.clone(),
        });
    }
    Ok(())
}

fn document_state(document: &OutputDocument) -> Option<(u64, bool, bool)> {
    match document {
        OutputDocument::TaskSnapshot(envelope) => {
            Some((envelope.data.task.state_version, false, false))
        }
        OutputDocument::TaskCompleted(envelope) => Some((
            envelope.data.task.state_version,
            true,
            envelope.data.task.kind == TaskKind::Push,
        )),
        OutputDocument::TaskFailed(envelope) => {
            Some((envelope.data.task.state_version, true, false))
        }
        OutputDocument::TaskCanceled(envelope) => {
            Some((envelope.data.task.state_version, true, false))
        }
        _ => None,
    }
}

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("{operation} failed for {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("v1 daemon did not become ready within five seconds; inspect {log}")]
    DaemonStart { log: PathBuf },
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error("IPC protocol mismatch: expected {expected}, received {actual}")]
    ProtocolVersion { expected: u16, actual: u16 },
    #[error("IPC request ID mismatch: expected {expected}, received {actual}")]
    RequestId {
        expected: RequestId,
        actual: RequestId,
    },
    #[error("daemon rejected request: {}: {}", .0.code, .0.message)]
    Remote(CliError),
    #[error("unexpected IPC result: {0}")]
    UnexpectedResult(String),
}

impl ClientError {
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Io { .. } | Self::DaemonStart { .. } => ErrorCode::DaemonUnavailable,
            Self::Frame(error) => error.stable_code(),
            Self::ProtocolVersion { .. } => ErrorCode::ProtocolVersionMismatch,
            Self::RequestId { .. } | Self::UnexpectedResult(_) => ErrorCode::IpcProtocolError,
            Self::Remote(error) => error.code,
        }
    }

    fn is_connect_failure(&self) -> bool {
        matches!(
            self,
            Self::Io { source, .. }
                if matches!(
                    source.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset
                )
        )
    }
}
