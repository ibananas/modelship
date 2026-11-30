use std::fmt;
use std::io;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use ulid::Ulid;

use super::contract::{Candidate, CandidateState, CliError, OutputDocument};
use super::domain::{CanonicalPath, ContentDigest, ModelId, ModelSource, TaskId, TaskStatus};
use super::request::{ImportRequest, ListRequest, PullRequest, TargetQuery, TaskListRequest};

pub const IPC_PROTOCOL_VERSION: u16 = 8;
pub const MAX_FRAME_LENGTH: usize = 1024 * 1024;
pub const MAX_PAGE_SIZE: u16 = 256;
pub const MAX_CANDIDATES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct RequestId(String);

impl RequestId {
    #[must_use]
    pub fn new() -> Self {
        Self(format!("req_{}", Ulid::new()))
    }

    /// Validates an externally supplied request ID.
    ///
    /// # Errors
    ///
    /// Returns an error unless the value is exactly `req_<ULID>`.
    pub fn parse(value: impl Into<String>) -> Result<Self, RequestIdError> {
        let value = value.into();
        let valid = value
            .strip_prefix("req_")
            .filter(|suffix| suffix.len() == 26)
            .and_then(|suffix| {
                Ulid::from_string(suffix)
                    .ok()
                    .filter(|ulid| ulid.to_string() == suffix)
            })
            .is_some();
        if !valid {
            return Err(RequestIdError(value));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for RequestId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(serde::de::Error::custom)
    }
}

impl Default for RequestId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid IPC request ID: {0}")]
pub struct RequestIdError(String);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IpcRequest {
    pub protocol_version: u16,
    pub request_id: RequestId,
    #[serde(flatten)]
    pub method: IpcMethod,
}

impl IpcRequest {
    #[must_use]
    pub fn new(method: IpcMethod) -> Self {
        Self {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params")]
pub enum IpcMethod {
    #[serde(rename = "config.apply")]
    ConfigApply(super::config::ConfigUpdate),
    #[serde(rename = "pull.submit")]
    PullSubmit(PullRequest),
    #[serde(rename = "import.submit")]
    ImportSubmit(ImportRequest),
    #[serde(rename = "models.list")]
    ModelsList(ListRequest),
    #[serde(rename = "targets.resolve")]
    TargetsResolve(ResolveParams),
    #[serde(rename = "model.show")]
    ModelShow(ExactModelParams),
    #[serde(rename = "model.remove.plan")]
    ModelRemovePlan(RemovePlanRequest),
    #[serde(rename = "model.remove")]
    ModelRemove(RemoveCommitRequest),
    #[serde(rename = "tasks.list")]
    TasksList(TaskListRequest),
    #[serde(rename = "ids.list")]
    IdsList(IdListParams),
    #[serde(rename = "task.show")]
    TaskShow(ExactTaskParams),
    #[serde(rename = "task.watch")]
    TaskWatch(WatchParams),
    #[serde(rename = "task.cancel")]
    TaskCancel(ExactTaskParams),
    #[serde(rename = "task.retry")]
    TaskRetry(ExactRetryParams),
    #[serde(rename = "task.delete")]
    TaskDelete(TaskDeleteParams),
    #[serde(rename = "daemon.health")]
    DaemonHealth(EmptyParams),
    #[serde(rename = "server.start")]
    ServerStart(ServerStartParams),
    #[serde(rename = "server.stop")]
    ServerStop(EmptyParams),
    #[serde(rename = "server.status")]
    ServerStatus(EmptyParams),
    #[serde(rename = "server.key.show")]
    ServerKeyShow(EmptyParams),
    #[serde(rename = "server.key.rotate")]
    ServerKeyRotate(ServerKeyRotateParams),
    #[serde(rename = "auth.login")]
    AuthLogin(AuthLoginParams),
    #[serde(rename = "auth.logout")]
    AuthLogout(AuthLogoutParams),
    #[serde(rename = "peers.list")]
    PeersList(PageParams),
    #[serde(rename = "peer.show")]
    PeerShow(PeerShowParams),
    #[serde(rename = "peer.alias")]
    PeerAlias(PeerAliasParams),
    #[serde(rename = "peer.set_url")]
    PeerSetUrl(PeerSetUrlParams),
    #[serde(rename = "remote.models.list")]
    RemoteModelsList(RemoteQueryParams),
    #[serde(rename = "remote.models.resolve")]
    RemoteModelsResolve(RemoteQueryParams),
    #[serde(rename = "remote.pull.submit")]
    RemotePullSubmit(RemotePullSubmitParams),
    #[serde(rename = "push.submit")]
    PushSubmit(PushSubmitParams),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyParams {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerStartParams {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub foreground: bool,
    pub bootstrap_key: Option<String>,
    pub tls_cert: Option<CanonicalPath>,
    pub tls_key: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerKeyRotateParams {
    pub bootstrap_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthLoginParams {
    pub remote: String,
    pub alias: Option<String>,
    pub bootstrap_key: String,
    pub fingerprint: Option<String>,
    pub ca_file: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthLogoutParams {
    pub remote: Option<String>,
    pub all: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageParams {
    pub cursor: Option<String>,
    pub limit: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerShowParams {
    pub remote: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerAliasParams {
    pub remote: String,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerSetUrlParams {
    pub remote: String,
    pub url: String,
    pub fingerprint: Option<String>,
    pub ca_file: Option<CanonicalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteQueryParams {
    pub remote: String,
    pub query: Option<String>,
    pub model_id: Option<ModelId>,
    pub content_digest: Option<ContentDigest>,
    pub cursor: Option<String>,
    pub limit: u16,
    pub expected_set_digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePullSubmitParams {
    pub remote: String,
    pub remote_model_id: ModelId,
    pub content_digest: Option<ContentDigest>,
    pub storage_root: CanonicalPath,
    pub replace: bool,
    pub background: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushSubmitParams {
    pub model_id: ModelId,
    pub remote: String,
    pub background: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolveAction {
    #[serde(skip)]
    List,
    Show,
    #[serde(rename = "remove_one")]
    Remove,
    RemoveGroup,
    #[serde(skip)]
    TaskList,
    TaskWatch,
    TaskCancel,
    TaskRetry,
    TaskDelete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveParams {
    pub query: TargetQuery,
    pub action: ResolveAction,
    pub cursor: Option<String>,
    pub limit: u16,
    pub expected_set_digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchParams {
    pub task_id: TaskId,
    pub after_state_version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactModelParams {
    pub model_id: ModelId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactTaskParams {
    pub task_id: TaskId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactRetryParams {
    pub task_id: TaskId,
    pub fresh: bool,
    pub background: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDeleteParams {
    pub task_id: TaskId,
    pub dry_run: bool,
    pub expected_state_version: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovePlanRequest {
    pub query: TargetQuery,
    pub all_revisions: bool,
    pub cursor: Option<String>,
    pub limit: u16,
    pub expected_plan_digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, tag = "scope", rename_all = "snake_case")]
pub enum RemoveCommitRequest {
    One {
        model_id: ModelId,
        expected_state_version: i64,
    },
    All {
        query: TargetQuery,
        plan_digest: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdListParams {
    pub limit: u16,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IpcResponse {
    pub protocol_version: u16,
    pub request_id: RequestId,
    #[serde(flatten)]
    pub body: IpcResponseBody,
}

impl<'de> Deserialize<'de> for IpcResponse {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Status {
            Success,
            Error,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            protocol_version: u16,
            request_id: RequestId,
            status: Status,
            result: Option<IpcResult>,
            error: Option<CliError>,
        }

        let wire = Wire::deserialize(deserializer)?;
        let body = match (wire.status, wire.result, wire.error) {
            (Status::Success, Some(result), None) => IpcResponseBody::Success { result },
            (Status::Error, None, Some(error)) => IpcResponseBody::Error { error },
            _ => {
                return Err(serde::de::Error::custom(
                    "IPC response status does not match result/error fields",
                ));
            }
        };
        Ok(Self {
            protocol_version: wire.protocol_version,
            request_id: wire.request_id,
            body,
        })
    }
}

impl IpcResponse {
    #[must_use]
    pub fn success(request_id: RequestId, result: IpcResult) -> Self {
        Self {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id,
            body: IpcResponseBody::Success { result },
        }
    }

    #[must_use]
    pub fn error(request_id: RequestId, error: CliError) -> Self {
        Self {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id,
            body: IpcResponseBody::Error { error },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum IpcResponseBody {
    Success { result: IpcResult },
    Error { error: CliError },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum IpcResult {
    Health(HealthResult),
    Document(Box<OutputDocument>),
    Documents(Vec<OutputDocument>),
    Candidates(CandidatePage),
    RemoveGroups(RemoveGroupPage),
    RemovePlan(RemovePlanPage),
    Ids(IdPage),
    Secret(SecretResult),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretResult {
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthResult {
    pub daemon_version: String,
    pub daemon_pid: u32,
    pub protocol_version: u16,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePage {
    pub items: Vec<Candidate>,
    pub total_count: usize,
    pub set_digest: String,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveGroup {
    pub query: TargetQuery,
    pub source: super::domain::ModelSource,
    pub name: String,
    pub registration_count: usize,
    pub ready_count: usize,
    pub removed_count: usize,
    pub total_size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveGroupPage {
    pub items: Vec<RemoveGroup>,
    pub total_count: usize,
    pub set_digest: String,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovePlanItem {
    pub model_id: ModelId,
    pub expected_state_version: i64,
    pub name: String,
    pub source: ModelSource,
    pub requested_revision: Option<String>,
    pub resolved_revision: String,
    pub state: CandidateState,
    pub storage_root: Option<CanonicalPath>,
    pub retained_path: CanonicalPath,
    pub size_bytes: Option<u64>,
    pub path_existed: bool,
    pub created_at: String,
    pub updated_at: String,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovePlanPage {
    pub items: Vec<RemovePlanItem>,
    pub total_count: usize,
    pub changed_count: usize,
    pub plan_digest: String,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdPage {
    pub items: Vec<String>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchEventKind {
    Snapshot,
    Completed,
    Failed,
    Canceled,
}

impl WatchEventKind {
    #[must_use]
    pub const fn for_status(status: TaskStatus) -> Self {
        match status {
            TaskStatus::Completed => Self::Completed,
            TaskStatus::Failed => Self::Failed,
            TaskStatus::Canceled => Self::Canceled,
            TaskStatus::Queued
            | TaskStatus::Resolving
            | TaskStatus::Downloading
            | TaskStatus::Copying
            | TaskStatus::Uploading
            | TaskStatus::Receiving
            | TaskStatus::Committing
            | TaskStatus::Verifying => Self::Snapshot,
        }
    }
}

#[derive(Debug, Error)]
pub enum FrameError {
    #[error("IPC frame exceeds {MAX_FRAME_LENGTH} bytes")]
    TooLarge,
    #[error("IPC stream ended before the newline delimiter")]
    Truncated,
    #[error("IPC I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("IPC JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
}

impl FrameError {
    #[must_use]
    pub const fn stable_code(&self) -> super::domain::ErrorCode {
        match self {
            Self::TooLarge => super::domain::ErrorCode::IpcFrameTooLarge,
            Self::Truncated | Self::Io(_) | Self::Json(_) => {
                super::domain::ErrorCode::IpcProtocolError
            }
        }
    }
}

/// Reads one bounded newline-delimited JSON frame.
///
/// # Errors
///
/// Returns an error for I/O failure, an oversized or truncated frame, or invalid JSON.
pub async fn read_json_frame<R, T>(reader: &mut R) -> Result<Option<T>, FrameError>
where
    R: AsyncBufRead + Unpin,
    T: DeserializeOwned,
{
    let mut frame = Vec::new();
    loop {
        let (chunk, consumed, complete) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if frame.is_empty() {
                    return Ok(None);
                }
                return Err(FrameError::Truncated);
            }
            if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
                (available[..newline].to_vec(), newline + 1, true)
            } else {
                (available.to_vec(), available.len(), false)
            }
        };
        if frame.len() + chunk.len() > MAX_FRAME_LENGTH {
            return Err(FrameError::TooLarge);
        }
        frame.extend_from_slice(&chunk);
        reader.consume(consumed);
        if complete {
            return serde_json::from_slice(&frame).map(Some).map_err(Into::into);
        }
    }
}

/// Writes one bounded newline-delimited JSON frame.
///
/// # Errors
///
/// Returns an error when serialization fails, the frame is oversized, or writing fails.
pub async fn write_json_frame<W, T>(writer: &mut W, value: &T) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let frame = encode_json_frame(value)?;
    writer.write_all(&frame).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

/// Serializes one JSON value and verifies that it fits in one IPC frame.
///
/// This is also used before durable mutations whose success response must be
/// guaranteed writable before the transaction commits.
///
/// # Errors
///
/// Returns an error when serialization fails or the encoded value is too large.
pub fn encode_json_frame<T>(value: &T) -> Result<Vec<u8>, FrameError>
where
    T: Serialize,
{
    let frame = serde_json::to_vec(value)?;
    if frame.len() > MAX_FRAME_LENGTH {
        return Err(FrameError::TooLarge);
    }
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{AsyncWriteExt, BufReader, duplex};

    use super::*;

    #[test]
    fn all_inherited_v6_methods_have_closed_v8_wire_names() {
        assert_eq!(IPC_PROTOCOL_VERSION, 8);
        let task_id = json!({"task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV"});
        let cases = vec![
            (
                "pull.submit",
                json!({
                    "model":{"source":"huggingface","namespace":"Acme","repository":"Fixture","revision":"main"},
                    "storage_root":null,"background":true,"replace":false
                }),
            ),
            (
                "import.submit",
                json!({
                    "source_path":"/tmp/model","recursive":false,"name":null,"label":null,
                    "copy":false,"storage_root":null,"background":true,"replace":false
                }),
            ),
            (
                "models.list",
                json!({
                    "query":null,"state":"all","source":null,"limit":100,"cursor":null
                }),
            ),
            (
                "targets.resolve",
                json!({
                    "query":{"mode":"task_id_filter","raw":null,"normalized_name":null,
                        "model_id":null,"task_id":"tsk_01ARZ3NDEKTS",
                        "source_filter":null},
                    "action":"show","cursor":null,"limit":20,"expected_set_digest":null
                }),
            ),
            (
                "model.show",
                json!({"model_id":"mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"}),
            ),
            (
                "model.remove.plan",
                json!({
                    "query":{"mode":"model_id_filter","raw":null,"normalized_name":null,
                        "model_id":"mdl_01ARZ3NDEKTS","task_id":null,
                        "source_filter":null},
                    "all_revisions":false,"cursor":null,"limit":20,
                    "expected_plan_digest":null
                }),
            ),
            (
                "model.remove",
                json!({
                    "scope":"one","model_id":"mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "expected_state_version":4
                }),
            ),
            (
                "tasks.list",
                json!({
                    "state":"all","kind":null,"query":null,"limit":20,"cursor":null
                }),
            ),
            ("ids.list", json!({"limit":256,"cursor":null})),
            ("task.show", task_id.clone()),
            (
                "task.watch",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "after_state_version":null
                }),
            ),
            ("task.cancel", task_id),
            (
                "task.retry",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "fresh":false,"background":true
                }),
            ),
            (
                "task.delete",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "dry_run":true,"expected_state_version":null
                }),
            ),
            ("daemon.health", json!({})),
        ];
        for (method, params) in &cases {
            let value = json!({
                "protocol_version": IPC_PROTOCOL_VERSION,
                "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "method": method,
                "params": params,
            });
            assert_eq!(value.as_object().unwrap().len(), 4);
            let request = serde_json::from_value::<IpcRequest>(value).unwrap();
            let encoded = serde_json::to_value(request).unwrap();
            assert_eq!(encoded["method"], *method);
        }
        assert_eq!(cases.len(), 15);
    }

    #[test]
    fn current_v8_examples_use_closed_params() {
        let root: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../docs/contracts/ipc-v8.examples.json"
        ))
        .unwrap();
        for example in root["examples"].as_array().unwrap() {
            let request = example["request"].clone();
            let parsed: IpcRequest = serde_json::from_value(request.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), request);
            let mut unknown = request;
            unknown["params"]["extra"] = json!(true);
            assert!(serde_json::from_value::<IpcRequest>(unknown).is_err());
        }
    }

    #[test]
    fn protocol_v7_resolution_and_mutation_dtos_reject_unknown_fields() {
        let cases = [
            (
                "targets.resolve",
                json!({
                    "query":{"mode":"task_id_filter","raw":null,"normalized_name":null,
                        "model_id":null,"task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                        "source_filter":null},
                    "action":"show","cursor":null,"limit":20,
                    "expected_set_digest":null,"unexpected":true
                }),
            ),
            (
                "model.show",
                json!({
                    "model_id":"mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV","unexpected":true
                }),
            ),
            (
                "model.remove.plan",
                json!({
                    "query":{"mode":"model_id_filter","raw":null,"normalized_name":null,
                        "model_id":"mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV","task_id":null,
                        "source_filter":null},
                    "all_revisions":false,"cursor":null,"limit":20,
                    "expected_plan_digest":null,"unexpected":true
                }),
            ),
            (
                "model.remove",
                json!({
                    "scope":"one","model_id":"mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "expected_state_version":4,"confirmed":true
                }),
            ),
            (
                "model.remove",
                json!({
                    "scope":"all",
                    "query":{"mode":"name_filter","raw":"Acme/Fixture",
                        "normalized_name":"acme/fixture","model_id":null,"task_id":null,
                        "source_filter":"modelscope"},
                    "plan_digest":"digest","unexpected":true
                }),
            ),
            (
                "tasks.list",
                json!({
                    "state":"all","kind":null,"model":null,"limit":20,"cursor":null
                }),
            ),
            (
                "task.show",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV","unexpected":true
                }),
            ),
            (
                "task.watch",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "after_state_version":null,"unexpected":true
                }),
            ),
            (
                "task.cancel",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV","unexpected":true
                }),
            ),
            (
                "task.retry",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "fresh":false,"background":true,"unexpected":true
                }),
            ),
            (
                "task.delete",
                json!({
                    "task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "dry_run":true,"expected_state_version":null,"unexpected":true
                }),
            ),
        ];
        for (method, params) in cases {
            let request = json!({
                "protocol_version": IPC_PROTOCOL_VERSION,
                "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "method": method,
                "params": params,
            });
            assert!(
                serde_json::from_value::<IpcRequest>(request).is_err(),
                "{method} accepted an unknown field"
            );
        }
    }

    #[test]
    fn protocol_v7_keeps_exact_action_ids_full_length() {
        let short_model = json!({
            "protocol_version": IPC_PROTOCOL_VERSION,
            "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "method": "model.show",
            "params": {"model_id":"mdl_01ARZ3NDEKTS"}
        });
        let short_task = json!({
            "protocol_version": IPC_PROTOCOL_VERSION,
            "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "method": "task.delete",
            "params": {
                "task_id":"tsk_01ARZ3NDEKTS",
                "dry_run":true,
                "expected_state_version":null
            }
        });
        assert!(serde_json::from_value::<IpcRequest>(short_model).is_err());
        assert!(serde_json::from_value::<IpcRequest>(short_task).is_err());
    }

    #[test]
    fn document_batches_round_trip_as_one_closed_ipc_result() {
        let response = IpcResponse::success(
            RequestId::parse("req_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
            IpcResult::Documents(Vec::new()),
        );
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(
            value,
            json!({
                "protocol_version": IPC_PROTOCOL_VERSION,
                "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "status": "success",
                "result": {"type": "documents", "data": []}
            })
        );
        assert_eq!(
            serde_json::from_value::<IpcResponse>(value).unwrap(),
            response
        );
    }

    #[tokio::test]
    async fn framing_rejects_oversized_and_truncated_messages() {
        let (mut writer, reader) = duplex(MAX_FRAME_LENGTH + 16);
        writer
            .write_all(&vec![b'x'; MAX_FRAME_LENGTH + 1])
            .await
            .unwrap();
        writer.write_all(b"\n").await.unwrap();
        let error = read_json_frame::<_, IpcRequest>(&mut BufReader::new(reader))
            .await
            .unwrap_err();
        assert!(matches!(error, FrameError::TooLarge));

        let (mut writer, reader) = duplex(32);
        writer.write_all(b"{\"partial\":true}").await.unwrap();
        drop(writer);
        let error = read_json_frame::<_, IpcRequest>(&mut BufReader::new(reader))
            .await
            .unwrap_err();
        assert!(matches!(error, FrameError::Truncated));
    }

    #[test]
    fn encoded_frame_guard_uses_the_same_limit_as_the_writer() {
        assert_eq!(
            encode_json_frame(&"x".repeat(MAX_FRAME_LENGTH))
                .unwrap_err()
                .stable_code(),
            super::super::domain::ErrorCode::IpcFrameTooLarge
        );
        assert!(encode_json_frame(&"small").is_ok());
    }
}
