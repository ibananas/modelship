use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use super::domain::{
    CanonicalPath, ContentDigest as DomainContentDigest, ErrorCode, ModelId,
    ModelRegistrationAction, ModelSource, NodeId, OperationId, Ownership, StagingAction,
    TaskDeleteBlockingReason, TaskId, TaskKind, TaskStatus,
};

macro_rules! string_enum {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name {
            $(#[serde(rename = $value)] $variant),+
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemaVersion {
    #[serde(rename = "2")]
    V2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelListSchemaVersion {
    #[serde(rename = "3")]
    V3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfigSchemaVersion {
    #[serde(rename = "3")]
    V3,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    pub bytes_total: Option<u64>,
    pub bytes_completed: u64,
    pub files_total: Option<u64>,
    pub files_completed: u64,
    pub speed_bytes_per_second: Option<u64>,
    pub eta_seconds: Option<u64>,
    pub percent: Option<f64>,
    pub current_file: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskFailure {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub action: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferReceiptData {
    pub operation_id: OperationId,
    pub local_task_id: TaskId,
    pub destination_peer_id: NodeId,
    pub remote_task_id: TaskId,
    pub remote_model_id: ModelId,
    pub content_digest: DomainContentDigest,
    pub committed_at: String,
}

string_enum!(FileStatus {
    Pending => "pending",
    Downloading => "downloading",
    Copying => "copying",
    Uploading => "uploading",
    Receiving => "receiving",
    Verifying => "verifying",
    Cached => "cached",
    Completed => "completed",
    Retrying => "retrying",
    Failed => "failed",
});

string_enum!(ChecksumAlgorithm {
    Sha256 => "sha256",
    Md5 => "md5",
    None => "none",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileProgress {
    pub file_index: Option<u64>,
    pub relative_path: String,
    pub status: FileStatus,
    pub bytes_total: Option<u64>,
    pub bytes_completed: u64,
    pub speed_bytes_per_second: Option<u64>,
    pub eta_seconds: Option<u64>,
    pub checksum_algorithm: ChecksumAlgorithm,
    pub checksum_value: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSummary {
    pub task_id: TaskId,
    pub kind: TaskKind,
    pub model_id: Option<ModelId>,
    pub model_name: String,
    pub status: TaskStatus,
    pub state_version: u64,
    pub progress: Progress,
    pub error: Option<TaskFailure>,
    pub retryable: bool,
    pub remote_peer_id: Option<NodeId>,
    pub remote_task_id: Option<TaskId>,
    pub remote_model_id: Option<ModelId>,
    pub operation_id: Option<OperationId>,
    pub remote_commit_status: Option<RemoteCommitStatus>,
    pub remote_cancel_pending: bool,
    pub progress_phase: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDetail {
    pub task_id: TaskId,
    pub kind: TaskKind,
    pub model_id: Option<ModelId>,
    pub parent_task_id: Option<TaskId>,
    pub model_name: String,
    pub status: TaskStatus,
    pub state_version: u64,
    pub source: Option<ModelSource>,
    pub source_path: Option<CanonicalPath>,
    pub storage_root: CanonicalPath,
    pub target_path: Option<CanonicalPath>,
    pub requested_model_ref: Option<String>,
    pub requested_revision: Option<String>,
    pub resolved_revision: Option<String>,
    pub progress: Progress,
    pub files: Vec<FileProgress>,
    pub files_page_complete: bool,
    pub files_next_cursor: Option<String>,
    pub error: Option<TaskFailure>,
    pub retryable: bool,
    pub actions: Vec<String>,
    pub remote_peer_id: Option<NodeId>,
    pub remote_task_id: Option<TaskId>,
    pub remote_model_id: Option<ModelId>,
    pub operation_id: Option<OperationId>,
    pub remote_commit_status: Option<RemoteCommitStatus>,
    pub remote_cancel_pending: bool,
    pub progress_phase: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
}

string_enum!(OutputModelState {
    Ready => "ready",
    Queued => "queued",
    Resolving => "resolving",
    Downloading => "downloading",
    Copying => "copying",
    Uploading => "uploading",
    Receiving => "receiving",
    Committing => "committing",
    Verifying => "verifying",
    Failed => "failed",
    Removed => "removed",
    Superseded => "superseded",
});

string_enum!(ModelAvailability {
    Ready => "ready",
    Pending => "pending",
    Missing => "missing",
});

string_enum!(RemoteCommitStatus {
    NotStarted => "not_started",
    Pending => "pending",
    Unknown => "unknown",
    Completed => "completed",
    NotCommitted => "not_committed",
});

string_enum!(OutputScope {
    Local => "local",
    Remote => "remote",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteOrigin {
    pub source: ModelSource,
    pub name: String,
    pub resolved_revision: Option<String>,
    pub source_peer_id: Option<NodeId>,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelSummary {
    pub model_id: Option<ModelId>,
    pub latest_task_id: TaskId,
    pub name: String,
    pub source: ModelSource,
    pub source_display: String,
    pub source_peer_id: Option<NodeId>,
    pub source_alias: Option<String>,
    pub source_ip: Option<String>,
    pub source_endpoint: Option<String>,
    pub remote_origin: Option<RemoteOrigin>,
    pub requested_revision: Option<String>,
    pub resolved_revision: Option<String>,
    pub content_digest: Option<ContentDigest>,
    pub label: Option<String>,
    pub state: OutputModelState,
    pub ownership: Ownership,
    pub storage_root: Option<CanonicalPath>,
    pub final_path: Option<CanonicalPath>,
    pub size_bytes: Option<u64>,
    pub file_count: Option<u64>,
    pub progress: Progress,
    pub created_at: String,
    pub updated_at: String,
    pub removed_at: Option<String>,
    pub superseded_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelListItem {
    pub model_id: Option<ModelId>,
    pub latest_task_id: TaskId,
    pub name: String,
    pub source: ModelSource,
    pub source_display: String,
    pub source_peer_id: Option<NodeId>,
    pub source_alias: Option<String>,
    pub source_ip: Option<String>,
    pub source_endpoint: Option<String>,
    pub remote_origin: Option<RemoteOrigin>,
    pub requested_revision: Option<String>,
    pub resolved_revision: Option<String>,
    pub content_digest: Option<DomainContentDigest>,
    pub label: Option<String>,
    pub state: ModelAvailability,
    pub ownership: Ownership,
    pub storage_root: Option<CanonicalPath>,
    pub final_path: Option<CanonicalPath>,
    pub size_bytes: Option<u64>,
    pub file_count: Option<u64>,
    pub progress: Progress,
    pub created_at: String,
    pub updated_at: String,
    pub removed_at: Option<String>,
    pub superseded_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DigestAlgorithm {
    Sha256,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentDigest {
    pub algorithm: DigestAlgorithm,
    pub value: DomainContentDigest,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelDetail {
    pub model_id: ModelId,
    pub name: String,
    pub source: ModelSource,
    pub source_display: String,
    pub source_peer_id: Option<NodeId>,
    pub source_alias: Option<String>,
    pub source_ip: Option<String>,
    pub source_endpoint: Option<String>,
    pub remote_origin: Option<RemoteOrigin>,
    pub requested_revision: Option<String>,
    pub resolved_revision: String,
    pub label: Option<String>,
    pub state: OutputModelState,
    pub ownership: Ownership,
    pub storage_root: Option<CanonicalPath>,
    pub final_path: Option<CanonicalPath>,
    pub size_bytes: u64,
    pub file_count: u64,
    pub content_digest: Option<ContentDigest>,
    pub latest_task: Option<TaskSummary>,
    pub created_at: String,
    pub updated_at: String,
    pub removed_at: Option<String>,
    pub superseded_at: Option<String>,
}

string_enum!(CandidateResourceType {
    Model => "model",
    Task => "task",
});

string_enum!(CandidateState {
    Ready => "ready",
    Queued => "queued",
    Resolving => "resolving",
    Downloading => "downloading",
    Copying => "copying",
    Uploading => "uploading",
    Receiving => "receiving",
    Committing => "committing",
    Verifying => "verifying",
    Completed => "completed",
    Failed => "failed",
    Canceled => "canceled",
    Removed => "removed",
    Superseded => "superseded",
});

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Candidate {
    pub resource_type: CandidateResourceType,
    pub exact_target: String,
    pub model_id: Option<ModelId>,
    pub task_id: Option<TaskId>,
    pub name: String,
    pub kind: Option<TaskKind>,
    pub source: Option<ModelSource>,
    pub resolved_revision: Option<String>,
    pub state: CandidateState,
    pub progress: Option<f64>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub storage_root: Option<CanonicalPath>,
    pub path: Option<CanonicalPath>,
    pub size_bytes: Option<u64>,
    pub created_at: String,
    pub updated_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub action: Option<String>,
    pub details: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCounts {
    pub ready: u64,
    pub active: u64,
    pub failed: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCounts {
    pub active: u64,
    pub failed: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelshipOverviewData {
    pub models: ModelCounts,
    pub tasks: TaskCounts,
    pub active_items: Vec<ModelSummary>,
    pub active_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigData {
    pub storage: CanonicalPath,
    pub sources: Vec<String>,
    pub pull_concurrency: u16,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelAvailableData {
    pub model: ModelSummary,
    pub already_available: bool,
    pub restored: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSubmittedData {
    pub task: TaskSummary,
    pub background: bool,
    pub watch: String,
    pub cancel: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportPlanItem {
    pub source_path: CanonicalPath,
    pub name: String,
    pub label: Option<String>,
    pub ownership: Ownership,
    pub copy: bool,
    pub storage_root: CanonicalPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportPlanData {
    pub items: Vec<ImportPlanItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportSubmittedItem {
    pub task_id: TaskId,
    pub model_id: (),
    pub name: String,
    pub source_path: CanonicalPath,
    pub ownership: Ownership,
    pub storage_root: CanonicalPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportSubmittedData {
    pub items: Vec<ImportSubmittedItem>,
    pub background: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelListData {
    pub scope: OutputScope,
    pub remote_peer_id: Option<NodeId>,
    pub items: Vec<ModelListItem>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelInfoData {
    pub scope: OutputScope,
    pub remote_peer_id: Option<NodeId>,
    pub model: ModelDetail,
}

string_enum!(ServerRuntimeState {
    Stopped => "stopped",
    Starting => "starting",
    Running => "running",
    Stopping => "stopping",
    Failed => "failed",
});

string_enum!(TlsMode {
    SelfSigned => "self_signed",
    Provided => "provided",
});

string_enum!(ServerAction {
    Start => "start",
    Stop => "stop",
    KeyRotate => "key_rotate",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerStatusData {
    pub node_id: NodeId,
    pub desired_running: bool,
    pub runtime_state: ServerRuntimeState,
    pub host: String,
    pub port: u16,
    pub foreground: bool,
    pub key_generation: u64,
    pub tls_mode: TlsMode,
    pub tls_spki_sha256: String,
    pub connect_endpoints: Vec<String>,
    pub last_error: Option<String>,
    pub staging_bytes_used: u64,
    pub staging_bytes_limit: u64,
    pub reclaimable_operations: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerActionData {
    pub action: ServerAction,
    pub changed: bool,
    pub server: ServerStatusData,
}

string_enum!(EndpointTrustMode {
    PublicPki => "public_pki",
    PrivateCa => "private_ca",
    PinnedSpki => "pinned_spki",
});

string_enum!(RemoteSessionState {
    None => "none",
    Active => "active",
    Expired => "expired",
    Revoked => "revoked",
    PendingRevocation => "pending_revocation",
});

string_enum!(ServerRevocationState {
    NotNeeded => "not_needed",
    Revoked => "revoked",
    Pending => "pending",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteEndpoint {
    pub url: String,
    pub preferred: bool,
    pub trust_mode: EndpointTrustMode,
    pub tls_spki_sha256: String,
    pub last_verified_ip: Option<String>,
    pub verified_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePeer {
    pub node_id: NodeId,
    pub alias: Option<String>,
    pub display: String,
    pub session_state: RemoteSessionState,
    pub session_expires_at: Option<String>,
    pub server_revocation: ServerRevocationState,
    pub catalog_generation: u64,
    pub endpoints: Vec<RemoteEndpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginResultData {
    pub peer: RemotePeer,
    pub session_id: String,
    pub created: bool,
    pub expires_at: String,
}

string_enum!(LogoutItemResult {
    Revoked => "revoked",
    Pending => "pending",
    AlreadyLoggedOut => "already_logged_out",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogoutResultItem {
    pub node_id: NodeId,
    pub local_credentials_removed: bool,
    pub server_revocation: ServerRevocationState,
    pub result: LogoutItemResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogoutResultData {
    pub items: Vec<LogoutResultItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteListData {
    pub items: Vec<RemotePeer>,
    pub next_cursor: Option<String>,
}

string_enum!(RemoteAction {
    AliasSet => "alias_set",
    AliasCleared => "alias_cleared",
    UrlSet => "url_set",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteActionData {
    pub action: RemoteAction,
    pub changed: bool,
    pub peer: RemotePeer,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskInfoData {
    pub task: TaskDetail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovedModel {
    pub model_id: ModelId,
    pub retained_path: CanonicalPath,
    pub removed_at: String,
    pub path_existed: bool,
    pub files_deleted: False,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelsRemovedData {
    pub items: Vec<RemovedModel>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListData {
    pub items: Vec<TaskSummary>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskAction {
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskActionData {
    pub action: TaskAction,
    pub changed: bool,
    pub task: TaskSummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDeletePlanData {
    pub task_id: TaskId,
    pub current_state: TaskStatus,
    pub state_version: u64,
    pub generated_at: String,
    pub staging_path: Option<CanonicalPath>,
    pub staging_existed: bool,
    pub staging_action: StagingAction,
    pub staging_bytes_estimate: u64,
    pub model_registration: ModelRegistrationAction,
    pub blocking_reasons: Vec<TaskDeleteBlockingReason>,
    pub changed: False,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDeletedData {
    pub task_id: TaskId,
    pub previous_state: TaskStatus,
    pub deleted_at: String,
    pub staging_path: Option<CanonicalPath>,
    pub staging_existed: bool,
    pub staging_action: StagingAction,
    pub staging_bytes_deleted: u64,
    pub model_registration: ModelRegistrationAction,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskEventData {
    pub task: TaskDetail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct False;

impl Serialize for False {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bool(false)
    }
}

impl<'de> Deserialize<'de> for False {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        if bool::deserialize(deserializer)? {
            Err(serde::de::Error::custom("expected false"))
        } else {
            Ok(Self)
        }
    }
}

macro_rules! envelope {
    ($envelope:ident, $kind:ident, $value:literal, $data:ty) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $kind {
            #[serde(rename = $value)]
            Value,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub struct $envelope {
            pub schema_version: SchemaVersion,
            #[serde(rename = "type")]
            pub kind: $kind,
            pub data: $data,
        }
    };
}

envelope!(
    ModelshipOverviewEnvelope,
    ModelshipOverviewKind,
    "modelship_overview",
    ModelshipOverviewData
);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfigKind {
    #[serde(rename = "config")]
    Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigEnvelope {
    pub schema_version: ConfigSchemaVersion,
    #[serde(rename = "type")]
    pub kind: ConfigKind,
    pub data: ConfigData,
}
envelope!(
    ModelAvailableEnvelope,
    ModelAvailableKind,
    "model_available",
    ModelAvailableData
);
envelope!(
    TaskSubmittedEnvelope,
    TaskSubmittedKind,
    "task_submitted",
    TaskSubmittedData
);
envelope!(
    ImportPlanEnvelope,
    ImportPlanKind,
    "import_plan",
    ImportPlanData
);
envelope!(
    ImportSubmittedEnvelope,
    ImportSubmittedKind,
    "import_submitted",
    ImportSubmittedData
);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelListKind {
    #[serde(rename = "model_list")]
    Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelListEnvelope {
    pub schema_version: ModelListSchemaVersion,
    #[serde(rename = "type")]
    pub kind: ModelListKind,
    pub data: ModelListData,
}
envelope!(
    ModelInfoEnvelope,
    ModelInfoKind,
    "model_info",
    ModelInfoData
);
envelope!(TaskInfoEnvelope, TaskInfoKind, "task_info", TaskInfoData);
envelope!(
    ModelsRemovedEnvelope,
    ModelsRemovedKind,
    "models_removed",
    ModelsRemovedData
);
envelope!(TaskListEnvelope, TaskListKind, "task_list", TaskListData);
envelope!(
    TaskActionEnvelope,
    TaskActionKind,
    "task_action",
    TaskActionData
);
envelope!(
    TaskDeletePlanEnvelope,
    TaskDeletePlanKind,
    "task_delete_plan",
    TaskDeletePlanData
);
envelope!(
    TaskDeletedEnvelope,
    TaskDeletedKind,
    "task_deleted",
    TaskDeletedData
);
envelope!(
    TaskSnapshotEnvelope,
    TaskSnapshotKind,
    "task_snapshot",
    TaskEventData
);
envelope!(
    TaskCompletedEnvelope,
    TaskCompletedKind,
    "task_completed",
    TaskEventData
);
envelope!(
    TaskFailedEnvelope,
    TaskFailedKind,
    "task_failed",
    TaskEventData
);
envelope!(
    TaskCanceledEnvelope,
    TaskCanceledKind,
    "task_canceled",
    TaskEventData
);
envelope!(
    TransferReceiptEnvelope,
    TransferReceiptKind,
    "transfer_receipt",
    TransferReceiptData
);
envelope!(
    ServerStatusEnvelope,
    ServerStatusKind,
    "server_status",
    ServerStatusData
);
envelope!(
    ServerActionEnvelope,
    ServerActionKind,
    "server_action",
    ServerActionData
);
envelope!(
    LoginResultEnvelope,
    LoginResultKind,
    "login_result",
    LoginResultData
);
envelope!(
    LogoutResultEnvelope,
    LogoutResultKind,
    "logout_result",
    LogoutResultData
);
envelope!(
    RemoteListEnvelope,
    RemoteListKind,
    "remote_list",
    RemoteListData
);
envelope!(
    RemoteInfoEnvelope,
    RemoteInfoKind,
    "remote_info",
    RemotePeer
);
envelope!(
    RemoteActionEnvelope,
    RemoteActionKind,
    "remote_action",
    RemoteActionData
);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorKind {
    #[serde(rename = "error")]
    Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorEnvelope {
    pub schema_version: SchemaVersion,
    #[serde(rename = "type")]
    pub kind: ErrorKind,
    pub error: CliError,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
// The frozen wire variants are already boxed at the IPC result boundary.
#[allow(clippy::large_enum_variant)]
pub enum OutputDocument {
    ModelshipOverview(ModelshipOverviewEnvelope),
    Config(ConfigEnvelope),
    ModelAvailable(ModelAvailableEnvelope),
    TaskSubmitted(TaskSubmittedEnvelope),
    ImportPlan(ImportPlanEnvelope),
    ImportSubmitted(ImportSubmittedEnvelope),
    ModelList(ModelListEnvelope),
    ModelInfo(ModelInfoEnvelope),
    TaskInfo(TaskInfoEnvelope),
    ModelsRemoved(ModelsRemovedEnvelope),
    TaskList(TaskListEnvelope),
    TaskAction(TaskActionEnvelope),
    TaskDeletePlan(TaskDeletePlanEnvelope),
    TaskDeleted(TaskDeletedEnvelope),
    TaskSnapshot(TaskSnapshotEnvelope),
    TaskCompleted(TaskCompletedEnvelope),
    TaskFailed(TaskFailedEnvelope),
    TaskCanceled(TaskCanceledEnvelope),
    TransferReceipt(TransferReceiptEnvelope),
    ServerStatus(ServerStatusEnvelope),
    ServerAction(ServerActionEnvelope),
    LoginResult(LoginResultEnvelope),
    LogoutResult(LogoutResultEnvelope),
    RemoteList(RemoteListEnvelope),
    RemoteInfo(RemoteInfoEnvelope),
    RemoteAction(RemoteActionEnvelope),
    Error(ErrorEnvelope),
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use serde_json::Value;

    use super::OutputDocument;

    fn examples_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-output-v2.examples.json")
    }

    fn model_list_v3_examples_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-model-list-v3.examples.json")
    }

    fn config_examples_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-config-v3.examples.json")
    }

    #[test]
    fn all_frozen_examples_round_trip_through_closed_dtos() {
        let root: Value =
            serde_json::from_str(&fs::read_to_string(examples_path()).unwrap()).unwrap();
        let examples = root["examples"].as_array().unwrap();
        for example in examples {
            let document = example["document"].clone();
            let typed: OutputDocument = serde_json::from_value(document.clone())
                .unwrap_or_else(|error| panic!("{} did not deserialize: {error}", example["name"]));
            assert_eq!(serde_json::to_value(typed).unwrap(), document);
        }
    }

    #[test]
    fn model_list_v3_examples_round_trip_through_closed_dtos() {
        let root: Value =
            serde_json::from_str(&fs::read_to_string(model_list_v3_examples_path()).unwrap())
                .unwrap();
        let examples = root["examples"].as_array().unwrap();
        assert_eq!(examples.len(), 5);
        for example in examples {
            let document = example["document"].clone();
            let typed: OutputDocument = serde_json::from_value(document.clone())
                .unwrap_or_else(|error| panic!("{} did not deserialize: {error}", example["name"]));
            assert_eq!(serde_json::to_value(typed).unwrap(), document);
        }
    }
    #[test]
    fn config_v3_mixed_and_empty_sources_round_trip() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/contracts/cli-config-v3.examples.json");
        let root: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        for example in root["examples"].as_array().unwrap() {
            let document = example["document"].clone();
            let output: OutputDocument = serde_json::from_value(document.clone()).unwrap();
            assert_eq!(serde_json::to_value(output).unwrap(), document);
        }
    }

    #[test]
    fn unknown_top_level_and_data_fields_are_rejected() {
        let root: Value =
            serde_json::from_str(&fs::read_to_string(config_examples_path()).unwrap()).unwrap();
        let mut document = root["examples"][0]["document"].clone();
        document["extra"] = Value::Bool(true);
        assert!(serde_json::from_value::<OutputDocument>(document).is_err());

        let mut document = root["examples"][0]["document"].clone();
        document["data"]["extra"] = Value::Bool(true);
        assert!(serde_json::from_value::<OutputDocument>(document).is_err());
    }

    #[test]
    fn schema_version_and_const_fields_are_closed() {
        let root: Value =
            serde_json::from_str(&fs::read_to_string(examples_path()).unwrap()).unwrap();
        let mut document = root["examples"][5]["document"].clone();
        document["schema_version"] = Value::String("1".to_owned());
        assert!(serde_json::from_value::<OutputDocument>(document).is_err());

        let mut document = root["examples"]
            .as_array()
            .unwrap()
            .iter()
            .find(|example| example["name"] == "models-removed")
            .unwrap()["document"]
            .clone();
        document["data"]["items"][0]["files_deleted"] = Value::Bool(true);
        assert!(serde_json::from_value::<OutputDocument>(document).is_err());

        let config: Value =
            serde_json::from_str(&fs::read_to_string(config_examples_path()).unwrap()).unwrap();
        let mut document = config["examples"][0]["document"].clone();
        document["schema_version"] = Value::String("2".to_owned());
        assert!(serde_json::from_value::<OutputDocument>(document).is_err());
    }
}
