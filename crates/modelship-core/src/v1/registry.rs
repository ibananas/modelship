use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Row, Transaction, TransactionBehavior,
    functions::FunctionFlags, params, params_from_iter, types::Value as SqlValue,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::contract::{EndpointTrustMode, RemoteOrigin, TlsMode};
use super::domain::{
    CanonicalPath, ContentDigest, DeleteIntentId, DeleteIntentStatus, DeleteOperation, DomainError,
    ErrorCode, ExportId, LocalModelName, ModelId, ModelIdSelector, ModelIdentity,
    ModelRegistrationAction, ModelSource, ModelState, NodeId, OperationId, Ownership,
    RemoteModelRef, RemoteSource, StagingAction, TaskId, TaskIdSelector, TaskKind, TaskStatus,
    TransferId,
};
use super::local::content_digest;
use super::pull::{
    ChecksumKind, FileStatus, ManifestFile, SourceAttempt, SourceAttemptStatus, TaskFileProgress,
    validate_manifest,
};
use super::remote_manifest::{
    ContentDigestBuilder, MAX_REMOTE_FILES, MAX_REMOTE_PAGE_BYTES, MAX_REMOTE_PAGE_ITEMS,
    RemoteManifestFile, RemoteManifestPage, page_digest,
};
use super::request::{
    ListRequest, ModelListState, TargetQuery, TargetQueryMode, TargetSelector, TaskListRequest,
    TaskListState, nfkc_casefold,
};

pub const SCHEMA_VERSION: &str = "2";
pub const SCHEMA_FINGERPRINT: &str = "modelship-registry-v2-p24-remote-20261029";
const APPLICATION_ID: i64 = 0x4d53_4831;
const USER_VERSION: i64 = 2;
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const EXPORT_HASH_BATCH_FILES: usize = 256;
const REMOTE_STAGING_OPERATION_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
const REMOTE_STAGING_HOME_BYTES: u64 = 4 * REMOTE_STAGING_OPERATION_BYTES;
const SCHEMA: &str = include_str!("registry_v2.sql");

#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("failed to open registry {path}: {source}")]
    Open {
        path: PathBuf,
        source: rusqlite::Error,
    },
    #[error("failed to set registry permissions for {path}: {source}")]
    Permissions { path: PathBuf, source: io::Error },
    #[error("registry schema mismatch (found {found:?}, required v2)")]
    SchemaMismatch { found: Option<String> },
    #[error("registry consistency check failed: {0}")]
    ConsistencyCheck(String),
    #[error("registry operation failed: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("invalid registry data: {0}")]
    InvalidData(String),
    #[error("model identity already belongs to {0}")]
    IdentityConflict(ModelId),
    #[error("local content changed from registered model {0}")]
    LocalContentChanged(ModelId),
    #[error("task state changed concurrently: {0}")]
    StateConflict(TaskId),
    #[error("model state changed concurrently: {0}")]
    ModelStateConflict(ModelId),
    #[error("model {model_id} has related active task {task_id}")]
    RemovalTaskConflict { model_id: ModelId, task_id: TaskId },
    #[error("model not found: {0}")]
    ModelNotFound(ModelId),
    #[error("task not found: {0}")]
    TaskNotFound(TaskId),
    #[error("insufficient {resource} capacity (required {required}, available {available})")]
    StorageLimit {
        resource: &'static str,
        required: u64,
        available: u64,
    },
}

impl RegistryError {
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Open { .. }
            | Self::Permissions { .. }
            | Self::ConsistencyCheck(_)
            | Self::Sql(_) => ErrorCode::RegistryOpenFailed,
            Self::SchemaMismatch { .. } => ErrorCode::RegistrySchemaMismatch,
            Self::InvalidData(_) => ErrorCode::InternalError,
            Self::LocalContentChanged(_) => ErrorCode::LocalContentChanged,
            Self::IdentityConflict(_)
            | Self::StateConflict(_)
            | Self::ModelStateConflict(_)
            | Self::RemovalTaskConflict { .. } => ErrorCode::StateConflict,
            Self::ModelNotFound(_) => ErrorCode::ModelNotFound,
            Self::TaskNotFound(_) => ErrorCode::TaskNotFound,
            Self::StorageLimit { .. } => ErrorCode::TransferStorageLimit,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewModel {
    pub model_id: ModelId,
    pub identity: ModelIdentity,
    pub final_path: CanonicalPath,
    pub label: Option<String>,
    pub state: ModelState,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct NewTask {
    pub task_id: TaskId,
    pub kind: TaskKind,
    pub model_id: Option<ModelId>,
    pub parent_task_id: Option<TaskId>,
    pub import_ownership: Option<Ownership>,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct NewImportTask {
    pub task: NewTask,
    pub input: TaskInput,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovalCandidate {
    pub model_id: ModelId,
    pub expected_version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistingModelGuard {
    pub model_id: ModelId,
    pub expected_version: i64,
    pub state: ModelState,
    pub removed_at: Option<String>,
    pub superseded_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovalResult {
    pub model: ModelRecord,
    pub removed_at: String,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskInput {
    Pull {
        model: RemoteModelRef,
        source: RemoteSource,
        resolved_revision: String,
        storage_root: CanonicalPath,
        staging_key: String,
        replace: bool,
    },
    Import {
        source_path: CanonicalPath,
        name: LocalModelName,
        label: Option<String>,
        ownership: Ownership,
        storage_root: CanonicalPath,
        replace: bool,
    },
    ModelshipPull(Box<ModelshipPullInput>),
    ModelshipPush(Box<ModelshipPushInput>),
    ModelshipReceive(Box<ModelshipReceiveInput>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelshipPullInput {
    pub remote_peer_id: NodeId,
    pub remote_model_id: ModelId,
    pub name: LocalModelName,
    pub expected_content_digest: Option<ContentDigest>,
    pub storage_root: CanonicalPath,
    pub staging_key: String,
    pub operation_id: OperationId,
    pub source_endpoint: String,
    pub source_ip: String,
    pub remote_origin: Option<RemoteOrigin>,
    pub replace: bool,
    pub preparation_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelshipPushInput {
    pub remote_peer_id: NodeId,
    pub source_model_id: ModelId,
    pub storage_root: CanonicalPath,
    pub staging_key: String,
    pub operation_id: OperationId,
    pub idempotency_key: String,
    pub preparation_generation: u64,
}

/// Frozen operation identity for receipt queries; it grants no access to an export payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushReconciliationContext {
    pub export: ExportRecord,
    pub transfer_id: TransferId,
    pub content_digest: ContentDigest,
    pub total_files: u64,
    pub total_size_bytes: u64,
    pub commit_may_have_been_sent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelshipReceiveInput {
    pub remote_peer_id: NodeId,
    pub name: LocalModelName,
    pub content_digest: ContentDigest,
    pub storage_root: CanonicalPath,
    pub staging_key: String,
    pub operation_id: OperationId,
    pub transfer_id: TransferId,
    pub source_endpoint: Option<String>,
    pub source_ip: String,
    pub remote_origin: Option<RemoteOrigin>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskTransition {
    pub expected_status: TaskStatus,
    pub expected_version: i64,
    pub next_status: TaskStatus,
    pub changed_at: String,
    pub error_code: Option<ErrorCode>,
    pub error_message: Option<String>,
    pub error_retryable: Option<bool>,
    pub error_action: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRecord {
    pub model_id: ModelId,
    pub source: ModelSource,
    pub ownership: Ownership,
    pub namespace: Option<String>,
    pub repository: Option<String>,
    pub display_name: String,
    pub normalized_name: Option<String>,
    pub resolved_revision: String,
    pub content_digest: Option<ContentDigest>,
    pub canonical_storage_root: Option<CanonicalPath>,
    pub canonical_source_path: Option<CanonicalPath>,
    pub final_path: CanonicalPath,
    pub label: Option<String>,
    pub source_peer_id: Option<NodeId>,
    pub source_ip_at_transfer: Option<String>,
    pub source_endpoint: Option<String>,
    pub remote_origin: Option<RemoteOrigin>,
    pub state: ModelState,
    pub state_version: i64,
    pub latest_task_id: Option<TaskId>,
    pub file_count: Option<u64>,
    pub size_bytes: Option<u64>,
    pub created_at: String,
    pub updated_at: String,
    pub ready_at: Option<String>,
    pub removed_at: Option<String>,
    pub superseded_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalManagedObject {
    pub canonical_storage_root: CanonicalPath,
    pub content_digest: ContentDigest,
    pub final_path: CanonicalPath,
    pub manifest_model_id: ModelId,
    pub created_at: String,
}

impl From<&ModelRecord> for ExistingModelGuard {
    fn from(model: &ModelRecord) -> Self {
        Self {
            model_id: model.model_id.clone(),
            expected_version: model.state_version,
            state: model.state,
            removed_at: model.removed_at.clone(),
            superseded_at: model.superseded_at.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRecord {
    pub task_id: TaskId,
    pub kind: TaskKind,
    pub model_id: Option<ModelId>,
    pub parent_task_id: Option<TaskId>,
    pub import_ownership: Option<Ownership>,
    pub remote_peer_id: Option<NodeId>,
    pub remote_model_id: Option<ModelId>,
    pub remote_task_id: Option<TaskId>,
    pub operation_id: Option<OperationId>,
    pub remote_commit_status: Option<String>,
    pub remote_cancel_pending: bool,
    pub progress_phase: Option<String>,
    pub status: TaskStatus,
    pub state_version: i64,
    pub bytes_total: Option<u64>,
    pub bytes_completed: u64,
    pub files_total: Option<u64>,
    pub files_completed: u64,
    pub current_file: Option<String>,
    pub speed_bytes_per_second: Option<u64>,
    pub eta_seconds: Option<u64>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub error_retryable: Option<bool>,
    pub error_action: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub started_at: Option<String>,
    pub heartbeat_at: Option<String>,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskDeleteIntent {
    pub intent_id: DeleteIntentId,
    pub operation: DeleteOperation,
    pub task_id: Option<TaskId>,
    pub storage_root: Option<CanonicalPath>,
    pub staging_key: Option<String>,
    pub staging_path: Option<CanonicalPath>,
    pub task_state: Option<TaskStatus>,
    pub task_state_version: Option<i64>,
    pub staging_existed: bool,
    pub staging_action: StagingAction,
    pub staging_bytes_deleted: u64,
    pub model_registration: Option<ModelRegistrationAction>,
    pub plan_digest: String,
    pub status: DeleteIntentStatus,
    pub attempts: u64,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTaskDeleteIntent {
    pub intent_id: DeleteIntentId,
    pub operation: DeleteOperation,
    pub task_id: Option<TaskId>,
    pub storage_root: Option<CanonicalPath>,
    pub staging_key: Option<String>,
    pub staging_path: Option<CanonicalPath>,
    pub task_state: Option<TaskStatus>,
    pub task_state_version: Option<i64>,
    pub staging_existed: bool,
    pub staging_action: StagingAction,
    pub model_registration: Option<ModelRegistrationAction>,
    pub plan_digest: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryListPosition {
    pub group: u8,
    pub updated_at: String,
    pub identifier: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelListRows {
    pub models: Vec<(ModelRecord, TaskRecord, Option<String>)>,
    pub unbound_imports: Vec<(TaskRecord, UnboundImportListInput)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnboundImportListInput {
    pub name: String,
    pub label: Option<String>,
    pub ownership: Ownership,
    pub storage_root: CanonicalPath,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskListRows {
    pub active: Vec<(TaskRecord, String)>,
    pub terminal: Vec<(TaskRecord, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetResolutionRows {
    pub models: Vec<ModelRecord>,
    pub tasks: Vec<(TaskRecord, TaskInput)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskEvent {
    pub event_seq: i64,
    pub task_id: TaskId,
    pub state_version: i64,
    pub event_type: String,
    pub payload_json: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskProgressUpdate {
    pub expected_status: TaskStatus,
    pub expected_version: i64,
    pub bytes_total: Option<u64>,
    pub bytes_completed: u64,
    pub files_total: Option<u64>,
    pub files_completed: u64,
    pub current_file: Option<String>,
    pub speed_bytes_per_second: Option<u64>,
    pub eta_seconds: Option<u64>,
    pub files: Vec<TaskFileProgress>,
    pub changed_at: String,
}

impl TaskRecord {
    #[must_use]
    pub const fn ownership(&self) -> Ownership {
        match self.kind {
            TaskKind::Pull | TaskKind::Push | TaskKind::Receive => Ownership::Managed,
            TaskKind::Import => match self.import_ownership {
                Some(ownership) => ownership,
                None => Ownership::Managed,
            },
        }
    }
}

#[derive(Debug)]
pub struct Registry {
    connection: Connection,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteIdentityRecord {
    pub node_id: NodeId,
    pub node_public_key: String,
    pub private_key_ref: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSettingsRecord {
    pub desired_running: bool,
    pub host: String,
    pub port: u16,
    pub foreground: bool,
    pub key_generation: u64,
    pub bootstrap_key_ref: String,
    pub tls_mode: TlsMode,
    pub tls_cert_ref: String,
    pub tls_key_ref: String,
    pub tls_spki_sha256: String,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePeerRecord {
    pub node_id: NodeId,
    pub node_public_key: String,
    pub alias: Option<String>,
    pub last_observed_ip: Option<String>,
    pub catalog_generation: u64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteEndpointRecord {
    pub endpoint_id: String,
    pub peer_node_id: NodeId,
    pub normalized_url: String,
    pub preferred: bool,
    pub trust_mode: EndpointTrustMode,
    pub trust_ref: Option<String>,
    pub tls_spki_sha256: String,
    pub last_verified_ip: Option<String>,
    pub verified_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RemoteEndpointSnapshot {
    preferred: bool,
    trust_mode: String,
    trust_ref: Option<String>,
    tls_spki_sha256: String,
    last_verified_ip: Option<String>,
    verified_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSessionRecord {
    pub session_id: String,
    pub client_node_id: NodeId,
    pub access_token_digest: String,
    pub revoke_token_digest: String,
    pub key_generation: u64,
    pub expires_at: String,
    pub revoked_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerSessionRevokeResult {
    Revoked,
    AlreadyRevoked,
    Expired,
    Invalid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerSessionAuthorization {
    Authorized(ServerSessionRecord),
    Expired,
    Revoked,
    Invalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientRevocationState {
    NotNeeded,
    Pending,
    Revoked,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientSessionRecord {
    pub peer_node_id: NodeId,
    pub session_id: String,
    pub access_credential_ref: Option<String>,
    pub revoke_credential_ref: Option<String>,
    pub expires_at: String,
    pub local_generation: u64,
    pub disabled: bool,
    pub revocation_state: ClientRevocationState,
    pub next_retry_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteCatalogFilter {
    All,
    Query(String),
    ModelId(ModelId),
    ContentDigest(ContentDigest),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteCatalogPage {
    pub models: Vec<RemoteCatalogModel>,
    pub has_more: bool,
    pub cursor_found: bool,
    pub set_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteCatalogModel {
    pub model: ModelRecord,
    pub content_digest: ContentDigest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportState {
    Preparing,
    Ready,
    Failed,
    Released,
}

impl ExportState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Ready => "ready",
            Self::Failed => "failed",
            Self::Released => "released",
        }
    }
}

impl FromStr for ExportState {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "preparing" => Ok(Self::Preparing),
            "ready" => Ok(Self::Ready),
            "failed" => Ok(Self::Failed),
            "released" => Ok(Self::Released),
            _ => Err(DomainError::InvalidValue {
                kind: "export state",
                value: value.to_owned(),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportRecord {
    pub export_id: ExportId,
    pub owner_node_id: NodeId,
    pub idempotency_key: String,
    pub local_task_id: Option<TaskId>,
    pub preparation_generation: u64,
    pub source_model_id: ModelId,
    pub state: ExportState,
    pub content_digest: Option<ContentDigest>,
    pub file_count: Option<u64>,
    pub size_bytes: Option<u64>,
    pub staging_root: Option<CanonicalPath>,
    pub staging_key: Option<String>,
    pub progress_bytes: u64,
    pub progress_files: u64,
    pub lease_expires_at: String,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateExport {
    pub owner_node_id: NodeId,
    pub idempotency_key: String,
    pub local_task_id: Option<TaskId>,
    pub preparation_generation: u64,
    pub source_model_id: ModelId,
    pub expected_content_digest: Option<ContentDigest>,
    pub staging_root: Option<CanonicalPath>,
    pub staging_key: Option<String>,
    pub lease_expires_at: String,
    pub created_at: String,
}

/// Existing durable staging claims, including retained failed/canceled data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingReservation {
    pub storage_root: CanonicalPath,
    pub payload_bytes: u64,
    pub written_bytes: u64,
    pub metadata_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferLifecycleState {
    AwaitingManifest,
    Active,
    CommitDecided,
    Completed,
    Canceled,
    Expired,
}

impl TransferLifecycleState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AwaitingManifest => "awaiting_manifest",
            Self::Active => "active",
            Self::CommitDecided => "commit_decided",
            Self::Completed => "completed",
            Self::Canceled => "canceled",
            Self::Expired => "expired",
        }
    }
}

impl FromStr for TransferLifecycleState {
    type Err = DomainError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "awaiting_manifest" => Ok(Self::AwaitingManifest),
            "active" => Ok(Self::Active),
            "commit_decided" => Ok(Self::CommitDecided),
            "completed" => Ok(Self::Completed),
            "canceled" => Ok(Self::Canceled),
            "expired" => Ok(Self::Expired),
            _ => Err(DomainError::InvalidValue {
                kind: "transfer lifecycle state",
                value: value.to_owned(),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferRecord {
    pub transfer_id: TransferId,
    pub operation_id: OperationId,
    pub owner_node_id: NodeId,
    pub bound_session_id: String,
    pub idempotency_key: String,
    pub display_name: String,
    pub normalized_name: String,
    pub content_digest: ContentDigest,
    pub total_files: u64,
    pub total_size_bytes: u64,
    pub canonical_storage_root: CanonicalPath,
    pub lifecycle_state: TransferLifecycleState,
    pub current_receive_task_id: Option<TaskId>,
    pub manifest_pages_received: u64,
    pub reserved_payload_bytes: u64,
    pub reserved_metadata_bytes: u64,
    pub commit_decided_at: Option<String>,
    pub receipt_model_id: Option<ModelId>,
    pub receipt_task_id: Option<TaskId>,
    pub receipt_committed_at: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub expires_at: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTransfer {
    pub transfer_id: TransferId,
    pub operation_id: OperationId,
    pub owner_node_id: NodeId,
    pub bound_session_id: String,
    pub idempotency_key: String,
    pub name: LocalModelName,
    pub content_digest: ContentDigest,
    pub total_files: u64,
    pub total_size_bytes: u64,
    pub canonical_storage_root: CanonicalPath,
    pub reserved_payload_bytes: u64,
    pub reserved_metadata_bytes: u64,
    pub expires_at: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferFileRecord {
    pub transfer_id: TransferId,
    pub file_index: u64,
    pub relative_path: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub durable_offset: u64,
    pub last_chunk_offset: Option<u64>,
    pub last_chunk_length: Option<u64>,
    pub last_chunk_sha256: Option<String>,
    pub completed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferOffsetPage {
    pub items: Vec<TransferFileRecord>,
    pub has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferReceipt {
    pub operation_id: OperationId,
    pub receive_task_id: TaskId,
    pub model_id: ModelId,
    pub content_digest: ContentDigest,
    pub committed_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferManifestAppend {
    pub transfer: TransferRecord,
    pub replayed: bool,
    pub receive_task_created: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferReclaim {
    pub transfer: TransferRecord,
    /// Physical staging may be reset only when this transaction reset its checkpoint.
    pub reset_staging: bool,
}

enum ReceiveTaskDeletion {
    Unreferenced,
    Precommit(TransferId),
    Protected,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferChunkAck {
    pub file: TransferFileRecord,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelFilePage {
    pub items: Vec<ManifestFile>,
    pub has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskFilePage {
    pub items: Vec<TaskFileProgress>,
    pub has_more: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelshipManifestResume {
    pub next_page_index: u32,
    pub final_page_persisted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelshipPullBinding {
    pub model_id: ModelId,
    pub model_created: bool,
    pub object: Option<LocalManagedObject>,
}

impl Registry {
    /// Opens a fresh current Registry or an existing exact current database.
    /// Existing databases are probed read-only before any mutable operation.
    ///
    /// # Errors
    ///
    /// Returns `SchemaMismatch` without writing for unsupported database identities.
    pub fn open(path: &Path) -> Result<Self, RegistryError> {
        let create_fresh = match fs::metadata(path) {
            Ok(_metadata) => false,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => {
                return Err(RegistryError::Permissions {
                    path: path.to_path_buf(),
                    source: error,
                });
            }
        };

        if !create_fresh {
            validate_existing_schema(path)?;
        }

        let mut connection = Connection::open(path).map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
        if create_fresh {
            initialize_fresh_schema(&mut connection)?;
        }
        set_private_registry_permissions(path)?;
        configure_connection(&connection, path)?;

        Ok(Self { connection })
    }

    /// Returns the one persisted node identity, if remote capability has been initialized.
    ///
    /// # Errors
    ///
    /// Returns an error when the row cannot be read or violates the closed domain types.
    pub fn remote_identity(&self) -> Result<Option<RemoteIdentityRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT node_id, node_public_key, private_key_ref, created_at
                 FROM remote_identity WHERE singleton = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                },
            )
            .optional()?
            .map(|(node_id, node_public_key, private_key_ref, created_at)| {
                Ok(RemoteIdentityRecord {
                    node_id: node_id
                        .parse::<NodeId>()
                        .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                    node_public_key,
                    private_key_ref,
                    created_at,
                })
            })
            .transpose()
    }

    /// Returns persisted HTTPS listener settings, if the server has started successfully before.
    ///
    /// # Errors
    ///
    /// Returns an error when the row cannot be read or contains an invalid numeric value.
    pub fn server_settings(&self) -> Result<Option<ServerSettingsRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT desired_running, host, port, foreground, key_generation,
                        bootstrap_key_ref, tls_mode, tls_cert_ref, tls_key_ref,
                        tls_spki_sha256, last_error_code, last_error_message, updated_at
                 FROM server_settings WHERE singleton = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, bool>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, bool>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, String>(8)?,
                        row.get::<_, String>(9)?,
                        row.get::<_, Option<String>>(10)?,
                        row.get::<_, Option<String>>(11)?,
                        row.get::<_, String>(12)?,
                    ))
                },
            )
            .optional()?
            .map(
                |(
                    desired_running,
                    host,
                    port,
                    foreground,
                    key_generation,
                    bootstrap_key_ref,
                    tls_mode,
                    tls_cert_ref,
                    tls_key_ref,
                    tls_spki_sha256,
                    last_error_code,
                    last_error_message,
                    updated_at,
                )| {
                    let port = u16::try_from(port).map_err(|error| {
                        RegistryError::InvalidData(format!("invalid server port: {error}"))
                    })?;
                    let key_generation = u64::try_from(key_generation).map_err(|error| {
                        RegistryError::InvalidData(format!(
                            "invalid server key generation: {error}"
                        ))
                    })?;
                    let tls_mode = match tls_mode.as_str() {
                        "self_signed" => TlsMode::SelfSigned,
                        "provided" => TlsMode::Provided,
                        other => {
                            return Err(RegistryError::InvalidData(format!(
                                "invalid server TLS mode: {other}"
                            )));
                        }
                    };
                    Ok(ServerSettingsRecord {
                        desired_running,
                        host,
                        port,
                        foreground,
                        key_generation,
                        bootstrap_key_ref,
                        tls_mode,
                        tls_cert_ref,
                        tls_key_ref,
                        tls_spki_sha256,
                        last_error_code,
                        last_error_message,
                        updated_at,
                    })
                },
            )
            .transpose()
    }

    /// Publishes the local node identity without requiring this home to run a listener.
    ///
    /// # Errors
    ///
    /// Returns an error if the identity is invalid or conflicts with the persisted identity.
    pub fn publish_remote_identity(
        &mut self,
        identity: &RemoteIdentityRecord,
    ) -> Result<(), RegistryError> {
        validate_remote_identity(identity)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_or_verify_remote_identity(&transaction, identity)?;
        transaction.commit()?;
        Ok(())
    }

    /// Returns all configured peers and their endpoints in deterministic order.
    ///
    /// # Errors
    ///
    /// Returns an error when a persisted row violates the frozen peer domains.
    pub fn remote_peers(
        &self,
    ) -> Result<Vec<(RemotePeerRecord, Vec<RemoteEndpointRecord>)>, RegistryError> {
        let mut statement = self
            .connection
            .prepare("SELECT * FROM remote_peers ORDER BY node_id ASC")?;
        let peers = statement
            .query_map([], row_to_remote_peer)?
            .collect::<Result<Vec<_>, _>>()?;
        peers
            .into_iter()
            .map(|peer| {
                let endpoints = remote_endpoints_for_peer(&self.connection, &peer.node_id)?;
                Ok((peer, endpoints))
            })
            .collect()
    }

    /// Resolves one exact node ID, alias, or already-normalized endpoint URL.
    ///
    /// # Errors
    ///
    /// Returns an error when a matching persisted row cannot be decoded.
    pub fn remote_peer_by_selector(
        &self,
        selector: &str,
    ) -> Result<Option<(RemotePeerRecord, Vec<RemoteEndpointRecord>)>, RegistryError> {
        let peer = self
            .connection
            .query_row(
                "SELECT remote_peers.* FROM remote_peers
                 WHERE node_id = ?1 OR alias = ?1 OR node_id = (
                    SELECT peer_node_id FROM remote_endpoints WHERE normalized_url = ?1
                 )
                 LIMIT 1",
                [selector],
                row_to_remote_peer,
            )
            .optional()?;
        peer.map(|peer| {
            let endpoints = remote_endpoints_for_peer(&self.connection, &peer.node_id)?;
            Ok((peer, endpoints))
        })
        .transpose()
    }

    /// Inserts or refreshes one peer endpoint and makes it preferred when requested.
    ///
    /// # Errors
    ///
    /// Returns an error without partial changes on identity, alias, trust, or URL conflicts.
    pub fn upsert_remote_peer_endpoint(
        &mut self,
        peer: &RemotePeerRecord,
        endpoint: &RemoteEndpointRecord,
    ) -> Result<(), RegistryError> {
        validate_remote_peer(peer)?;
        validate_remote_endpoint(endpoint)?;
        if endpoint.peer_node_id != peer.node_id {
            return Err(RegistryError::InvalidData(
                "remote endpoint belongs to a different peer".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        upsert_remote_peer_row(&transaction, peer)?;
        upsert_remote_endpoint_row(&transaction, endpoint, true)?;
        transaction.commit()?;
        Ok(())
    }

    /// Sets or clears one local alias and advances its display generation when changed.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown peer, invalid alias, or alias owned by another peer.
    pub fn set_remote_alias(
        &mut self,
        node_id: &NodeId,
        alias: Option<&str>,
        updated_at: &str,
    ) -> Result<bool, RegistryError> {
        validate_alias(alias)?;
        if updated_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "remote peer timestamp cannot be empty".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = transaction
            .query_row(
                "SELECT alias FROM remote_peers WHERE node_id = ?1",
                [node_id.as_str()],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .ok_or_else(|| RegistryError::InvalidData("remote peer was not found".to_owned()))?;
        if current.as_deref() == alias {
            transaction.commit()?;
            return Ok(false);
        }
        if let Some(alias) = alias {
            let owner: Option<String> = transaction
                .query_row(
                    "SELECT node_id FROM remote_peers WHERE alias = ?1",
                    [alias],
                    |row| row.get(0),
                )
                .optional()?;
            if owner
                .as_deref()
                .is_some_and(|owner| owner != node_id.as_str())
            {
                return Err(RegistryError::InvalidData(
                    "remote alias belongs to another peer".to_owned(),
                ));
            }
        }
        transaction.execute(
            "UPDATE remote_peers
             SET alias = ?1, catalog_generation = catalog_generation + 1, updated_at = ?2
             WHERE node_id = ?3",
            params![alias, updated_at, node_id.as_str()],
        )?;
        transaction.commit()?;
        Ok(true)
    }

    /// Creates an inbound server session at one exact key generation.
    ///
    /// # Errors
    ///
    /// Returns an error without inserting the peer or session if the auth epoch changed.
    pub fn create_server_session(
        &mut self,
        peer: &RemotePeerRecord,
        session: &ServerSessionRecord,
        expected_generation: u64,
    ) -> Result<(), RegistryError> {
        validate_remote_peer(peer)?;
        validate_server_session(session)?;
        if session.client_node_id != peer.node_id || session.key_generation != expected_generation {
            return Err(RegistryError::InvalidData(
                "server session identity or key generation does not match".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let generation = transaction
            .query_row(
                "SELECT key_generation FROM server_settings WHERE singleton = 1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .ok_or_else(|| {
                RegistryError::InvalidData("server settings are not initialized".to_owned())
            })?;
        if u64::try_from(generation).ok() != Some(expected_generation) {
            return Err(RegistryError::InvalidData(
                "server key generation changed concurrently".to_owned(),
            ));
        }
        upsert_remote_peer_row(&transaction, peer)?;
        transaction.execute(
            "INSERT INTO server_sessions (
                session_id, client_node_id, access_token_digest, revoke_token_digest,
                key_generation, expires_at, revoked_at, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                session.session_id,
                session.client_node_id.as_str(),
                session.access_token_digest,
                session.revoke_token_digest,
                to_required_i64(session.key_generation)?,
                session.expires_at,
                session.revoked_at,
                session.created_at,
            ],
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Authorizes an inbound access-token digest against expiry, revocation, and key generation.
    ///
    /// # Errors
    ///
    /// Returns an error when a matching row cannot be decoded.
    pub fn authorize_server_session(
        &self,
        access_token_digest: &str,
        now: &str,
    ) -> Result<ServerSessionAuthorization, RegistryError> {
        if !is_lower_hex(access_token_digest, 64) || now.is_empty() {
            return Err(RegistryError::InvalidData(
                "invalid access token digest or authorization timestamp".to_owned(),
            ));
        }
        let session = self
            .connection
            .query_row(
                "SELECT server_sessions.* FROM server_sessions
                 WHERE access_token_digest = ?1",
                [access_token_digest],
                row_to_server_session,
            )
            .optional()?;
        let Some(session) = session else {
            return Ok(ServerSessionAuthorization::Invalid);
        };
        if session.expires_at.as_str() <= now {
            return Ok(ServerSessionAuthorization::Expired);
        }
        let generation = self
            .connection
            .query_row(
                "SELECT key_generation FROM server_settings WHERE singleton = 1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .and_then(|value| u64::try_from(value).ok());
        if session.revoked_at.is_some() || generation != Some(session.key_generation) {
            return Ok(ServerSessionAuthorization::Revoked);
        }
        Ok(ServerSessionAuthorization::Authorized(session))
    }

    /// Revokes one inbound session using its independent revoke-token digest.
    ///
    /// # Errors
    ///
    /// Returns an error when the row cannot be read or updated atomically.
    pub fn revoke_server_session(
        &mut self,
        session_id: &str,
        revoke_token_digest: &str,
        now: &str,
    ) -> Result<ServerSessionRevokeResult, RegistryError> {
        if !valid_prefixed_ulid(session_id, "ses_")
            || !is_lower_hex(revoke_token_digest, 64)
            || now.is_empty()
        {
            return Ok(ServerSessionRevokeResult::Invalid);
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = transaction
            .query_row(
                "SELECT * FROM server_sessions WHERE session_id = ?1",
                [session_id],
                row_to_server_session,
            )
            .optional()?;
        let Some(session) = session else {
            return Ok(ServerSessionRevokeResult::Invalid);
        };
        if session.revoke_token_digest != revoke_token_digest {
            return Ok(ServerSessionRevokeResult::Invalid);
        }
        let result = if session.expires_at.as_str() <= now {
            ServerSessionRevokeResult::Expired
        } else if session.revoked_at.is_some() {
            ServerSessionRevokeResult::AlreadyRevoked
        } else {
            transaction.execute(
                "UPDATE server_sessions SET revoked_at = ?1 WHERE session_id = ?2",
                params![now, session_id],
            )?;
            ServerSessionRevokeResult::Revoked
        };
        transaction.commit()?;
        Ok(result)
    }

    /// Atomically publishes a new outbound session and disables every older active session.
    ///
    /// The returned rows retain their pre-update credential references so the caller can remove
    /// access-token files and attempt immediate revocation after the new session is durable.
    ///
    /// # Errors
    ///
    /// Returns an error without changing peer, endpoint, or session state when validation or the
    /// transaction fails.
    pub fn replace_client_session(
        &mut self,
        peer: &RemotePeerRecord,
        endpoint: &RemoteEndpointRecord,
        session: &ClientSessionRecord,
        retry_at: &str,
        updated_at: &str,
    ) -> Result<Vec<ClientSessionRecord>, RegistryError> {
        validate_remote_peer(peer)?;
        validate_remote_endpoint(endpoint)?;
        validate_client_session(session)?;
        if endpoint.peer_node_id != peer.node_id
            || session.peer_node_id != peer.node_id
            || retry_at.is_empty()
            || updated_at.is_empty()
        {
            return Err(RegistryError::InvalidData(
                "replacement client session peer or retry timestamp is invalid".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let replaced = {
            let mut statement = transaction.prepare(
                "SELECT * FROM client_sessions
                 WHERE peer_node_id = ?1 AND disabled = 0
                 ORDER BY created_at ASC, session_id ASC",
            )?;
            statement
                .query_map([peer.node_id.as_str()], row_to_client_session)?
                .collect::<Result<Vec<_>, _>>()?
        };
        upsert_remote_peer_row(&transaction, peer)?;
        upsert_remote_endpoint_row(&transaction, endpoint, true)?;
        transaction.execute(
            "UPDATE client_sessions
             SET access_credential_ref = NULL, disabled = 1,
                 revocation_state = 'pending', next_retry_at = ?1, updated_at = ?2
             WHERE peer_node_id = ?3 AND disabled = 0",
            params![retry_at, updated_at, peer.node_id.as_str()],
        )?;
        transaction.execute(
            "INSERT INTO client_sessions (
                peer_node_id, session_id, access_credential_ref, revoke_credential_ref,
                expires_at, local_generation, disabled, revocation_state, next_retry_at,
                created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                session.peer_node_id.as_str(),
                session.session_id,
                session.access_credential_ref,
                session.revoke_credential_ref,
                session.expires_at,
                to_required_i64(session.local_generation)?,
                session.disabled,
                client_revocation_state_name(session.revocation_state),
                session.next_retry_at,
                session.created_at,
                session.updated_at,
            ],
        )?;
        transaction.commit()?;
        Ok(replaced)
    }

    /// Returns all outbound sessions for one peer in stable creation order.
    ///
    /// # Errors
    ///
    /// Returns an error when a session row cannot be decoded.
    pub fn client_sessions_for_peer(
        &self,
        node_id: &NodeId,
    ) -> Result<Vec<ClientSessionRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM client_sessions WHERE peer_node_id = ?1
             ORDER BY created_at ASC, session_id ASC",
        )?;
        statement
            .query_map([node_id.as_str()], row_to_client_session)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Returns one newest usable outbound session for a peer.
    ///
    /// # Errors
    ///
    /// Returns an error when the selected row cannot be decoded.
    pub fn active_client_session(
        &self,
        node_id: &NodeId,
        now: &str,
    ) -> Result<Option<ClientSessionRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT * FROM client_sessions
                 WHERE peer_node_id = ?1 AND disabled = 0
                   AND revocation_state = 'not_needed' AND expires_at > ?2
                 ORDER BY created_at DESC, session_id DESC LIMIT 1",
                params![node_id.as_str(), now],
                row_to_client_session,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Returns every credential reference currently owned by a client-session row.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query fails.
    pub fn client_credential_refs(&self) -> Result<BTreeSet<String>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT access_credential_ref FROM client_sessions
             WHERE access_credential_ref IS NOT NULL
             UNION SELECT revoke_credential_ref FROM client_sessions
             WHERE revoke_credential_ref IS NOT NULL",
        )?;
        statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<BTreeSet<_>, _>>()
            .map_err(Into::into)
    }

    /// Disables one outbound session before credential files are removed.
    ///
    /// # Errors
    ///
    /// Returns an error for an illegal state transition or a missing session.
    pub fn disable_client_session(
        &mut self,
        node_id: &NodeId,
        session_id: &str,
        state: ClientRevocationState,
        next_retry_at: Option<&str>,
        updated_at: &str,
    ) -> Result<(), RegistryError> {
        if !matches!(
            state,
            ClientRevocationState::Pending
                | ClientRevocationState::Revoked
                | ClientRevocationState::Expired
        ) || updated_at.is_empty()
            || (state == ClientRevocationState::Pending) != next_retry_at.is_some()
        {
            return Err(RegistryError::InvalidData(
                "invalid disabled client session transition".to_owned(),
            ));
        }
        let keep_revoke = state == ClientRevocationState::Pending;
        let changed = self.connection.execute(
            "UPDATE client_sessions
             SET access_credential_ref = NULL,
                 revoke_credential_ref = CASE WHEN ?1 THEN revoke_credential_ref ELSE NULL END,
                 disabled = 1, revocation_state = ?2, next_retry_at = ?3, updated_at = ?4
             WHERE peer_node_id = ?5 AND session_id = ?6",
            params![
                keep_revoke,
                client_revocation_state_name(state),
                next_retry_at,
                updated_at,
                node_id.as_str(),
                session_id,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "client session was not found".to_owned(),
            ));
        }
        Ok(())
    }

    /// Returns disabled sessions whose pending revocation retry is due.
    ///
    /// # Errors
    ///
    /// Returns an error when a row cannot be decoded.
    pub fn due_client_revocations(
        &self,
        now: &str,
        limit: usize,
    ) -> Result<Vec<ClientSessionRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM client_sessions
             WHERE disabled = 1 AND revocation_state = 'pending'
               AND next_retry_at <= ?1
             ORDER BY next_retry_at ASC, peer_node_id ASC, session_id ASC LIMIT ?2",
        )?;
        statement
            .query_map(params![now, to_query_limit(limit)?], row_to_client_session)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Atomically publishes an identity and the settings for a socket that has already bound.
    ///
    /// # Errors
    ///
    /// Returns an error without changing either row when validation, identity matching, or the
    /// transaction fails.
    pub fn publish_server_settings(
        &mut self,
        identity: &RemoteIdentityRecord,
        settings: &ServerSettingsRecord,
    ) -> Result<(), RegistryError> {
        validate_remote_identity(identity)?;
        validate_server_settings(settings)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_or_verify_remote_identity(&transaction, identity)?;
        transaction.execute(
            "INSERT INTO server_settings (
                singleton, desired_running, host, port, foreground, key_generation,
                bootstrap_key_ref, tls_mode, tls_cert_ref, tls_key_ref,
                tls_spki_sha256, last_error_code, last_error_message, updated_at
             ) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
             ON CONFLICT(singleton) DO UPDATE SET
                desired_running = excluded.desired_running,
                host = excluded.host,
                port = excluded.port,
                foreground = excluded.foreground,
                key_generation = excluded.key_generation,
                bootstrap_key_ref = excluded.bootstrap_key_ref,
                tls_mode = excluded.tls_mode,
                tls_cert_ref = excluded.tls_cert_ref,
                tls_key_ref = excluded.tls_key_ref,
                tls_spki_sha256 = excluded.tls_spki_sha256,
                last_error_code = excluded.last_error_code,
                last_error_message = excluded.last_error_message,
                updated_at = excluded.updated_at",
            params![
                settings.desired_running,
                settings.host,
                i64::from(settings.port),
                settings.foreground,
                i64::try_from(settings.key_generation)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                settings.bootstrap_key_ref,
                tls_mode_name(settings.tls_mode),
                settings.tls_cert_ref,
                settings.tls_key_ref,
                settings.tls_spki_sha256,
                settings.last_error_code,
                settings.last_error_message,
                settings.updated_at,
            ],
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Updates desired-running state without changing the last successful bind configuration.
    ///
    /// # Errors
    ///
    /// Returns an error when no server settings exist or the update cannot be committed.
    pub fn set_server_desired_running(
        &mut self,
        desired_running: bool,
        foreground: bool,
        updated_at: &str,
    ) -> Result<(), RegistryError> {
        if updated_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "server settings timestamp cannot be empty".to_owned(),
            ));
        }
        let changed = self.connection.execute(
            "UPDATE server_settings
             SET desired_running = ?1, foreground = ?2,
                 last_error_code = NULL, last_error_message = NULL, updated_at = ?3
             WHERE singleton = 1",
            params![desired_running, foreground, updated_at],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "server settings are not initialized".to_owned(),
            ));
        }
        Ok(())
    }

    /// Records one listener recovery failure without changing the last successful bind settings.
    ///
    /// # Errors
    ///
    /// Returns an error when settings do not exist or the message is empty.
    pub fn record_server_error(
        &mut self,
        code: ErrorCode,
        message: &str,
        updated_at: &str,
    ) -> Result<(), RegistryError> {
        if message.is_empty() || updated_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "server error and timestamp must be non-empty".to_owned(),
            ));
        }
        let changed = self.connection.execute(
            "UPDATE server_settings
             SET last_error_code = ?1, last_error_message = ?2, updated_at = ?3
             WHERE singleton = 1",
            params![code.as_str(), message, updated_at],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "server settings are not initialized".to_owned(),
            ));
        }
        Ok(())
    }

    /// Advances the bootstrap-key generation after its atomic file replacement succeeds.
    ///
    /// # Errors
    ///
    /// Returns a state conflict for a stale generation or a failed Registry update.
    pub fn rotate_server_key_generation(
        &mut self,
        expected_generation: u64,
        next_generation: u64,
        updated_at: &str,
    ) -> Result<(), RegistryError> {
        if next_generation != expected_generation.saturating_add(1) || updated_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "server key generation must advance by exactly one".to_owned(),
            ));
        }
        let expected = i64::try_from(expected_generation)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let next = i64::try_from(next_generation)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let changed = self.connection.execute(
            "UPDATE server_settings
             SET key_generation = ?1, last_error_code = NULL,
                 last_error_message = NULL, updated_at = ?2
             WHERE singleton = 1 AND key_generation = ?3",
            params![next, updated_at, expected],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "server key generation changed concurrently or is not initialized".to_owned(),
            ));
        }
        Ok(())
    }

    /// Inserts a model whose identity is already fully resolved.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid input, an existing identity, or a failed
    /// Registry transaction.
    pub fn create_model(&mut self, model: &NewModel) -> Result<(), RegistryError> {
        validate_new_model(model)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_model(&transaction, model)?;
        transaction.commit()?;
        Ok(())
    }

    /// Atomically creates a remote pending model and its required pull task.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task binds the supplied pending remote
    /// model, or when the atomic Registry transaction fails.
    pub fn create_remote_pull(
        &mut self,
        model: &NewModel,
        task: &NewTask,
    ) -> Result<(), RegistryError> {
        self.create_remote_pull_internal(model, task, None, None, None)
    }

    /// Atomically creates a P3 remote task and its immutable persisted input.
    ///
    /// # Errors
    ///
    /// Returns an error when the input is not a pull input or any Registry
    /// invariant rejects the transaction.
    pub fn create_remote_pull_with_input(
        &mut self,
        model: &NewModel,
        task: &NewTask,
        input: &TaskInput,
    ) -> Result<(), RegistryError> {
        if !matches!(input, TaskInput::Pull { .. }) {
            return Err(RegistryError::InvalidData(
                "pull task requires a persisted pull input".to_owned(),
            ));
        }
        self.create_remote_pull_internal(model, task, Some(input), None, None)
    }

    /// Atomically creates a pending remote model, pull task, immutable input,
    /// and its resolved source manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest or pull identity is invalid, or the
    /// transaction cannot be committed.
    pub fn create_remote_pull_with_manifest(
        &mut self,
        model: &NewModel,
        task: &NewTask,
        input: &TaskInput,
        files: &[ManifestFile],
        source_attempts: &[SourceAttempt],
    ) -> Result<(), RegistryError> {
        if !matches!(input, TaskInput::Pull { .. }) {
            return Err(RegistryError::InvalidData(
                "pull task requires a persisted pull input".to_owned(),
            ));
        }
        validate_manifest(files).map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        validate_source_attempts(input, source_attempts)?;
        self.create_remote_pull_internal(
            model,
            task,
            Some(input),
            Some(files),
            Some(source_attempts),
        )
    }

    fn create_remote_pull_internal(
        &mut self,
        model: &NewModel,
        task: &NewTask,
        input: Option<&TaskInput>,
        files: Option<&[ManifestFile]>,
        source_attempts: Option<&[SourceAttempt]>,
    ) -> Result<(), RegistryError> {
        validate_new_model(model)?;
        validate_new_task(task)?;
        if !matches!(model.identity, ModelIdentity::Remote { .. })
            || model.state != ModelState::Pending
            || task.kind != TaskKind::Pull
            || task.model_id.as_ref() != Some(&model.model_id)
        {
            return Err(RegistryError::InvalidData(
                "remote pull must bind a pending remote model at creation".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_model(&transaction, model)?;
        insert_task(&transaction, task)?;
        if let Some(input) = input {
            insert_task_input(&transaction, task, input)?;
        }
        if let Some(files) = files {
            insert_task_files(&transaction, &task.task_id, files)?;
            set_task_totals(&transaction, &task.task_id, files)?;
        }
        if let Some(source_attempts) = source_attempts {
            insert_source_attempts(&transaction, &task.task_id, source_attempts)?;
        }
        transaction.execute(
            "UPDATE models SET latest_task_id = ?1 WHERE model_id = ?2",
            params![task.task_id.as_str(), model.model_id.as_str()],
        )?;
        insert_event(
            &transaction,
            &task.task_id,
            0,
            "task_created",
            "{\"status\":\"queued\"}",
            &task.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Creates a queued task. Import tasks may intentionally have no model ID.
    ///
    /// # Errors
    ///
    /// Returns an error when the task profile is invalid, its bound model does
    /// not exist, or the Registry transaction fails.
    pub fn create_task(&mut self, task: &NewTask) -> Result<(), RegistryError> {
        self.create_task_internal(task, None)
    }

    /// Creates a queued P3 task together with immutable persisted input.
    ///
    /// # Errors
    ///
    /// Returns an error when the input kind differs from the task kind or the
    /// Registry transaction fails.
    pub fn create_task_with_input(
        &mut self,
        task: &NewTask,
        input: &TaskInput,
    ) -> Result<(), RegistryError> {
        let input_matches = matches!(
            (task.kind, input),
            (TaskKind::Pull, TaskInput::Pull { .. }) | (TaskKind::Import, TaskInput::Import { .. })
        );
        if !input_matches {
            return Err(RegistryError::InvalidData(
                "task kind differs from its persisted input".to_owned(),
            ));
        }
        self.create_task_internal(task, Some(input))
    }

    /// Finds the active preparation attempt for one remote model and local root.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted task input cannot be decoded.
    pub fn active_modelship_pull_task(
        &self,
        peer_id: &NodeId,
        remote_model_id: &ModelId,
        storage_root: &CanonicalPath,
    ) -> Result<Option<(TaskRecord, TaskInput)>, RegistryError> {
        self.connection
            .query_row(
                "SELECT tasks.*, task_requests.request_json AS request_json
                 FROM tasks JOIN task_requests USING (task_id)
                 WHERE tasks.kind = 'pull'
                   AND tasks.remote_peer_id = ?1
                   AND tasks.remote_model_id = ?2
                   AND json_extract(task_requests.request_json, '$.storage_root') = ?3
                   AND tasks.status IN (
                       'queued', 'resolving', 'downloading', 'verifying'
                   )
                 ORDER BY tasks.created_at ASC, tasks.task_id ASC LIMIT 1",
                params![
                    peer_id.as_str(),
                    remote_model_id.as_str(),
                    storage_root.as_str()
                ],
                |row| {
                    let input_json = row.get::<_, String>("request_json")?;
                    let input = serde_json::from_str(&input_json).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            input_json.len(),
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?;
                    Ok((row_to_task(row)?, input))
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Finds the active push for one source model and destination peer.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted task input cannot be decoded.
    pub fn active_modelship_push_task(
        &self,
        source_model_id: &ModelId,
        peer_id: &NodeId,
    ) -> Result<Option<(TaskRecord, TaskInput)>, RegistryError> {
        self.connection
            .query_row(
                "SELECT tasks.*, task_requests.request_json AS request_json
                 FROM tasks JOIN task_requests USING (task_id)
                 WHERE tasks.kind = 'push'
                   AND tasks.model_id = ?1
                   AND tasks.remote_peer_id = ?2
                   AND tasks.status IN ('queued', 'resolving', 'uploading', 'committing')
                 ORDER BY tasks.created_at ASC, tasks.task_id ASC LIMIT 1",
                params![source_model_id.as_str(), peer_id.as_str()],
                |row| {
                    let input_json = row.get::<_, String>("request_json")?;
                    let input = serde_json::from_str(&input_json).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            input_json.len(),
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?;
                    Ok((row_to_task(row)?, input))
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Persists an unbound remote `ModelShip` pull before any export request.
    ///
    /// # Errors
    ///
    /// Returns an error for an incompatible task/input pair, a duplicate active
    /// preparation, or a Registry transaction failure.
    pub fn create_modelship_pull_task(
        &mut self,
        task: &NewTask,
        input: &TaskInput,
    ) -> Result<(), RegistryError> {
        let TaskInput::ModelshipPull(details) = input else {
            return Err(RegistryError::InvalidData(
                "remote ModelShip pull requires its persisted input".to_owned(),
            ));
        };
        if task.kind != TaskKind::Pull
            || task.model_id.is_some()
            || task.import_ownership.is_some()
            || task.created_at.is_empty()
            || details.staging_key.is_empty()
            || details.staging_key.contains('/')
            || details.source_endpoint.is_empty()
            || details.source_ip.is_empty()
            || details.preparation_generation == 0
        {
            return Err(RegistryError::InvalidData(
                "invalid unbound remote ModelShip pull task".to_owned(),
            ));
        }
        if self
            .active_modelship_pull_task(
                &details.remote_peer_id,
                &details.remote_model_id,
                &details.storage_root,
            )?
            .is_some()
        {
            return Err(RegistryError::InvalidData(
                "an active remote pull already owns this peer/model/root preparation".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "INSERT INTO tasks (
                task_id, kind, model_id, parent_task_id, import_ownership,
                remote_peer_id, remote_model_id, operation_id, progress_phase,
                status, created_at, updated_at
             ) VALUES (?1, 'pull', NULL, ?2, NULL, ?3, ?4, ?5,
                       'preparing', 'queued', ?6, ?6)",
            params![
                task.task_id.as_str(),
                task.parent_task_id.as_ref().map(TaskId::as_str),
                details.remote_peer_id.as_str(),
                details.remote_model_id.as_str(),
                details.operation_id.as_str(),
                task.created_at,
            ],
        )?;
        insert_task_input(&transaction, task, input)?;
        insert_event(
            &transaction,
            &task.task_id,
            0,
            "task_created",
            "{\"status\":\"queued\"}",
            &task.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Persists a push task before any local snapshot preparation starts. Creating or advancing
    /// a push task never changes the source model's acquisition pointer.
    ///
    /// # Errors
    ///
    /// Returns an error for a non-ready source model, incompatible immutable input, duplicate
    /// active destination, or Registry failure.
    pub fn create_modelship_push_task(
        &mut self,
        task: &NewTask,
        input: &TaskInput,
    ) -> Result<(), RegistryError> {
        let TaskInput::ModelshipPush(details) = input else {
            return Err(RegistryError::InvalidData(
                "ModelShip push requires its persisted input".to_owned(),
            ));
        };
        if task.kind != TaskKind::Push
            || task.model_id.as_ref() != Some(&details.source_model_id)
            || task.import_ownership.is_some()
            || task.created_at.is_empty()
            || details.staging_key.is_empty()
            || details.staging_key.contains('/')
            || details.idempotency_key.is_empty()
            || details.idempotency_key.len() > 128
            || details.preparation_generation == 0
        {
            return Err(RegistryError::InvalidData(
                "invalid ModelShip push task".to_owned(),
            ));
        }
        if self
            .active_modelship_push_task(&details.source_model_id, &details.remote_peer_id)?
            .is_some()
        {
            return Err(RegistryError::InvalidData(
                "an active push already owns this source model and destination".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let model = model_by_id(&transaction, &details.source_model_id)?
            .ok_or_else(|| RegistryError::ModelNotFound(details.source_model_id.clone()))?;
        if model.state != ModelState::Ready
            || model.removed_at.is_some()
            || model.superseded_at.is_some()
            || model
                .file_count
                .is_none_or(|count| !(1..=MAX_REMOTE_FILES).contains(&count))
        {
            return Err(RegistryError::ModelNotFound(
                details.source_model_id.clone(),
            ));
        }
        transaction.execute(
            "INSERT INTO tasks (
                task_id, kind, model_id, parent_task_id, import_ownership,
                remote_peer_id, operation_id, remote_commit_status,
                progress_phase, status, created_at, updated_at
             ) VALUES (
                ?1, 'push', ?2, ?3, NULL, ?4, ?5, 'not_started',
                'preparing', 'queued', ?6, ?6
             )",
            params![
                task.task_id.as_str(),
                details.source_model_id.as_str(),
                task.parent_task_id.as_ref().map(TaskId::as_str),
                details.remote_peer_id.as_str(),
                details.operation_id.as_str(),
                task.created_at,
            ],
        )?;
        insert_task_input(&transaction, task, input)?;
        insert_event(
            &transaction,
            &task.task_id,
            0,
            "task_created",
            "{\"status\":\"queued\"}",
            &task.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Returns the persistent export preparation owned by a push task.
    ///
    /// # Errors
    ///
    /// Returns an error when export data cannot be decoded.
    pub fn push_export_for_task(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<ExportRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT * FROM export_sessions WHERE local_task_id = ?1
                 ORDER BY preparation_generation DESC, export_id DESC LIMIT 1",
                [task_id.as_str()],
                row_to_export,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Resolves a frozen transfer through the validated retry ancestry without reading sources.
    ///
    /// # Errors
    ///
    /// Returns an error for inconsistent operation ownership or malformed frozen metadata.
    pub fn modelship_push_reconciliation_context(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<PushReconciliationContext>, RegistryError> {
        push_reconciliation_context(&self.connection, task_id)
    }

    /// Binds a ready local export snapshot to its resolving push task and advances the task to
    /// upload without materializing the complete file index in application memory.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale task, non-ready/mismatched export, or Registry failure.
    pub fn activate_modelship_push_export(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        export_id: &ExportId,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        let TaskInput::ModelshipPush(details) = task_input_by_id(&transaction, task_id)? else {
            return Err(RegistryError::InvalidData(
                "push task lost its immutable input".to_owned(),
            ));
        };
        let export = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("export {export_id} was not found"))
        })?;
        if task.kind != TaskKind::Push
            || task.status != TaskStatus::Resolving
            || task.state_version != expected_version
            || task.model_id.as_ref() != Some(&details.source_model_id)
            || export.state != ExportState::Ready
            || export.local_task_id.as_ref() != Some(task_id)
            || export.owner_node_id != details.remote_peer_id
            || export.source_model_id != details.source_model_id
            || export.preparation_generation != details.preparation_generation
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let content_digest = export.content_digest.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("ready push export is missing its digest".to_owned())
        })?;
        let file_count = export.file_count.ok_or_else(|| {
            RegistryError::InvalidData("ready push export is missing its file count".to_owned())
        })?;
        let size_bytes = export.size_bytes.ok_or_else(|| {
            RegistryError::InvalidData("ready push export is missing its byte size".to_owned())
        })?;
        transaction.execute(
            "DELETE FROM task_files WHERE task_id = ?1",
            [task_id.as_str()],
        )?;
        transaction.execute(
            "INSERT INTO task_files (
                task_id, relative_path, size_bytes, checksum_kind, checksum_value,
                source_etag, status, bytes_completed
             )
             SELECT ?1, relative_path, size_bytes, 'sha256', sha256,
                    char(34) || 'sha256:' || sha256 || char(34), 'uploading', 0
             FROM export_files WHERE export_id = ?2 ORDER BY file_index ASC",
            params![task_id.as_str(), export_id.as_str()],
        )?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'uploading', state_version = ?1, progress_phase = 'uploading',
                 bytes_total = ?2, bytes_completed = 0,
                 files_total = ?3, files_completed = 0,
                 current_file = NULL, speed_bytes_per_second = NULL,
                 eta_seconds = NULL, updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND kind = 'push' AND status = 'resolving'
               AND state_version = ?6",
            params![
                next_version,
                to_required_i64(size_bytes)?,
                to_required_i64(file_count)?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "push_export_ready",
            &serde_json::to_string(&json!({
                "export_id": export_id,
                "content_digest": content_digest,
            }))
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Returns one push manifest page with the task operation ID substituted into the frozen
    /// page digest framing.
    ///
    /// # Errors
    ///
    /// Returns an error for a non-push task, missing ready export, or malformed page.
    pub fn modelship_push_manifest_page(
        &self,
        task_id: &TaskId,
        page_index: u32,
    ) -> Result<Option<RemoteManifestPage>, RegistryError> {
        let task = self.task(task_id)?;
        let TaskInput::ModelshipPush(details) = self.task_input(task_id)? else {
            return Err(RegistryError::InvalidData(
                "manifest was requested for a non-push task".to_owned(),
            ));
        };
        if !matches!(task.status, TaskStatus::Uploading | TaskStatus::Committing) {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let Some(export) = self.push_export_for_task(task_id)? else {
            return Err(RegistryError::InvalidData(
                "push task has no persistent export".to_owned(),
            ));
        };
        let transfer_id = push_transfer_id(&self.connection, task_id)?.ok_or_else(|| {
            RegistryError::InvalidData(
                "push task must bind its remote transfer before sending manifest pages".to_owned(),
            )
        })?;
        let Some(mut page) =
            self.export_manifest_page(&export.export_id, &details.remote_peer_id, page_index)?
        else {
            return Ok(None);
        };
        page.operation_id = transfer_id.to_string();
        page.page_digest = page
            .computed_page_digest()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        page.validate()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        Ok(Some(page))
    }

    /// Reads a bounded range from the frozen push file index independently of wire manifest pages.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid range, task state, or missing ready export.
    pub fn modelship_push_file_range(
        &self,
        task_id: &TaskId,
        start_index: u64,
        limit: usize,
    ) -> Result<Vec<RemoteManifestFile>, RegistryError> {
        if !(1..=MAX_REMOTE_PAGE_ITEMS).contains(&limit) {
            return Err(RegistryError::InvalidData(
                "invalid push file range limit".to_owned(),
            ));
        }
        let task = self.task(task_id)?;
        if !matches!(task.status, TaskStatus::Uploading | TaskStatus::Committing)
            || !matches!(self.task_input(task_id)?, TaskInput::ModelshipPush(..))
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let export = self.push_export_for_task(task_id)?.ok_or_else(|| {
            RegistryError::InvalidData("push task has no persistent export".to_owned())
        })?;
        if export.state != ExportState::Ready
            || export.file_count.is_none_or(|count| start_index >= count)
        {
            return Err(RegistryError::InvalidData(
                "push file range exceeds its ready export".to_owned(),
            ));
        }
        query_export_file_batch(&self.connection, &export.export_id, start_index, limit)
    }

    /// Persists the remote transfer ID needed to resume/reconcile a push after restart.
    ///
    /// # Errors
    ///
    /// Returns an error when an existing binding differs or the task is not uploading.
    pub fn bind_modelship_push_transfer(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        transfer_id: &TransferId,
        remote_task_id: Option<&TaskId>,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Push
            || !matches!(task.status, TaskStatus::Uploading | TaskStatus::Committing)
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if let Some(existing) = push_transfer_id(&transaction, task_id)? {
            if existing != *transfer_id {
                return Err(RegistryError::InvalidData(
                    "push task is already bound to another transfer".to_owned(),
                ));
            }
        } else {
            insert_event(
                &transaction,
                task_id,
                expected_version,
                "remote_transfer_bound",
                &serde_json::to_string(&json!({"transfer_id": transfer_id}))
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                changed_at,
            )?;
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, remote_task_id = coalesce(?2, remote_task_id),
                 remote_commit_status = CASE
                     WHEN remote_commit_status = 'pending' OR status = 'committing'
                         THEN 'pending'
                     ELSE 'not_started'
                 END,
                 updated_at = ?3, heartbeat_at = ?3
             WHERE task_id = ?4 AND state_version = ?5
               AND status IN ('uploading', 'committing')",
            params![
                next_version,
                remote_task_id.map(TaskId::as_str),
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.commit()?;
        self.task(task_id)
    }

    /// Persists that the commit request is about to cross the network while the push remains in
    /// its upload state. A remote commit acknowledgement is required before entering committing.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale task, missing transfer, or incomplete upload progress.
    pub fn mark_modelship_push_commit_requested(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Push
            || task.status != TaskStatus::Uploading
            || task.state_version != expected_version
            || push_transfer_id(&transaction, task_id)?.is_none()
            || task.bytes_total != Some(task.bytes_completed)
            || task.files_total != Some(task.files_completed)
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if task.remote_commit_status.as_deref() == Some("pending") {
            transaction.commit()?;
            return Ok(task);
        }
        if task.remote_commit_status.as_deref() != Some("not_started") {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, remote_commit_status = 'pending',
                 updated_at = ?2, heartbeat_at = ?2
             WHERE task_id = ?3 AND kind = 'push' AND status = 'uploading'
               AND state_version = ?4 AND remote_commit_status = 'not_started'",
            params![next_version, changed_at, task_id.as_str(), expected_version],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "remote_commit_requested",
            "{\"remote_commit_status\":\"pending\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Returns the transfer bound to a push task, if transfer creation was already acknowledged.
    ///
    /// # Errors
    ///
    /// Returns an error when the persisted event payload is malformed.
    pub fn modelship_push_transfer_id(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<TransferId>, RegistryError> {
        push_transfer_id(&self.connection, task_id)
    }

    /// Moves an uploaded push into receipt reconciliation without changing its source model.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale task or incomplete upload progress.
    pub fn mark_modelship_push_committing(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Push
            || task.status != TaskStatus::Uploading
            || task.state_version != expected_version
            || push_transfer_id(&transaction, task_id)?.is_none()
            || task.remote_commit_status.as_deref() != Some("pending")
            || task.bytes_total != Some(task.bytes_completed)
            || task.files_total != Some(task.files_completed)
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'committing', state_version = ?1,
                 remote_commit_status = 'pending', progress_phase = 'committing',
                 current_file = NULL, updated_at = ?2, heartbeat_at = ?2
             WHERE task_id = ?3 AND kind = 'push' AND status = 'uploading'
               AND state_version = ?4",
            params![next_version, changed_at, task_id.as_str(), expected_version],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_transitioned",
            "{\"from\":\"uploading\",\"to\":\"committing\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Records a local cancel intent before stopping upload I/O or contacting the destination.
    ///
    /// # Errors
    ///
    /// Returns an error for a terminal, non-push, or stale task.
    pub fn mark_modelship_push_cancel_pending(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Push
            || !task.status.is_active()
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if task.remote_cancel_pending {
            transaction.commit()?;
            return Ok(task);
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, remote_cancel_pending = 1,
                 updated_at = ?2, heartbeat_at = ?2
             WHERE task_id = ?3 AND kind = 'push' AND state_version = ?4
               AND status IN ('queued', 'resolving', 'uploading', 'committing')",
            params![next_version, changed_at, task_id.as_str(), expected_version],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "remote_cancel_requested",
            "{\"remote_cancel_pending\":true}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Completes a push cancellation only when commit was never sent or the destination proved
    /// that it did not cross the commit decision point.
    ///
    /// # Errors
    ///
    /// Returns an error for a committing, terminal, non-push, or stale task.
    pub fn confirm_modelship_push_canceled(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        keep_remote_pending: bool,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Push
            || !matches!(
                task.status,
                TaskStatus::Queued | TaskStatus::Resolving | TaskStatus::Uploading
            )
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'canceled', state_version = ?1,
                 remote_commit_status = 'not_committed', remote_cancel_pending = ?2,
                 progress_phase = 'canceled', current_file = NULL,
                 error_code = NULL, error_message = NULL, error_retryable = NULL,
                 error_action = NULL, updated_at = ?3, finished_at = ?3,
                 heartbeat_at = NULL
             WHERE task_id = ?4 AND kind = 'push' AND state_version = ?5
               AND status IN ('queued', 'resolving', 'uploading')",
            params![
                next_version,
                keep_remote_pending,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_transitioned",
            &format!("{{\"from\":\"{}\",\"to\":\"canceled\"}}", task.status),
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Fails a push while preserving the destination commit/cancel truth needed by retry.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid remote state, incomplete failure metadata, or a stale task.
    #[allow(clippy::too_many_arguments)]
    pub fn fail_modelship_push_remote(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        remote_commit_status: &str,
        remote_cancel_pending: bool,
        error_code: ErrorCode,
        error_message: &str,
        error_retryable: bool,
        error_action: Option<&str>,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        if !matches!(remote_commit_status, "unknown" | "not_committed") || error_message.is_empty()
        {
            return Err(RegistryError::InvalidData(
                "invalid remote push failure truth".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Push
            || !task.status.is_active()
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'failed', state_version = ?1,
                 remote_commit_status = ?2, remote_cancel_pending = ?3,
                 progress_phase = 'failed', current_file = NULL,
                 error_code = ?4, error_message = ?5, error_retryable = ?6,
                 error_action = ?7, updated_at = ?8, finished_at = ?8,
                 heartbeat_at = NULL
             WHERE task_id = ?9 AND kind = 'push' AND state_version = ?10
               AND status IN ('queued', 'resolving', 'uploading', 'committing')",
            params![
                next_version,
                remote_commit_status,
                remote_cancel_pending,
                error_code.as_str(),
                error_message,
                error_retryable,
                error_action,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_transitioned",
            &format!("{{\"from\":\"{}\",\"to\":\"failed\"}}", task.status),
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Reconciles an immutable destination receipt using the task's frozen operation identity.
    ///
    /// # Errors
    ///
    /// Returns an error for a receipt mismatch or stale task. The source model row is untouched.
    pub fn reconcile_modelship_push_receipt(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        receipt: &TransferReceipt,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        let TaskInput::ModelshipPush(details) = task_input_by_id(&transaction, task_id)? else {
            return Err(RegistryError::InvalidData(
                "push task lost its immutable input".to_owned(),
            ));
        };
        let context = push_reconciliation_context(&transaction, task_id)?.ok_or_else(|| {
            RegistryError::InvalidData("push task lost its frozen transfer identity".to_owned())
        })?;
        if task.kind != TaskKind::Push
            || !matches!(
                task.status,
                TaskStatus::Queued
                    | TaskStatus::Resolving
                    | TaskStatus::Uploading
                    | TaskStatus::Committing
            )
            || task.state_version != expected_version
            || receipt.operation_id != details.operation_id
            || context.content_digest != receipt.content_digest
            || task.remote_peer_id.as_ref() != Some(&details.remote_peer_id)
            || (task.remote_task_id.is_some()
                && task.remote_task_id.as_ref() != Some(&receipt.receive_task_id))
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        validate_push_receipt_manifest(&transaction, &context)?;
        prepare_push_receipt_task(&transaction, &mut task, &context, &receipt.committed_at)?;
        advance_push_receipt_commit(&transaction, &mut task, &receipt.committed_at)?;
        let next_version = task.state_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'completed', state_version = ?1,
                 remote_task_id = ?2, remote_model_id = ?3,
                 remote_commit_status = 'completed', remote_cancel_pending = 0,
                 progress_phase = 'completed', current_file = NULL,
                 bytes_completed = bytes_total, files_completed = files_total,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?4, finished_at = ?4, heartbeat_at = NULL
             WHERE task_id = ?5 AND kind = 'push' AND status = 'committing'
               AND state_version = ?6",
            params![
                next_version,
                receipt.receive_task_id.as_str(),
                receipt.model_id.as_str(),
                receipt.committed_at,
                task_id.as_str(),
                task.state_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE task_files SET status = 'completed', bytes_completed = size_bytes
             WHERE task_id = ?1",
            [task_id.as_str()],
        )?;
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_completed",
            &serde_json::to_string(&json!({
                "status": "completed",
                "remote_model_id": receipt.model_id,
                "remote_task_id": receipt.receive_task_id,
            }))
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
            &receipt.committed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Persists bounded export preparation progress for an unbound remote pull.
    ///
    /// # Errors
    ///
    /// Returns a state conflict unless the task is the expected resolving
    /// `ModelShip` pull, or an error for inconsistent progress totals.
    #[allow(clippy::too_many_arguments)]
    pub fn record_modelship_export_progress(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        bytes_total: Option<u64>,
        bytes_completed: u64,
        files_total: Option<u64>,
        files_completed: u64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        if bytes_total.is_some_and(|total| bytes_completed > total)
            || files_total.is_some_and(|total| files_completed > total)
            || files_total.is_some_and(|total| total > MAX_REMOTE_FILES)
        {
            return Err(RegistryError::InvalidData(
                "remote export preparation progress is inconsistent".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status != TaskStatus::Resolving
            || task.state_version != expected_version
            || task.model_id.is_some()
            || task.remote_peer_id.is_none()
            || !matches!(
                task_input_by_id(&transaction, task_id)?,
                TaskInput::ModelshipPull(..)
            )
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_total = ?2, bytes_completed = ?3,
                 files_total = ?4, files_completed = ?5,
                 progress_phase = 'preparing', updated_at = ?6, heartbeat_at = ?6
             WHERE task_id = ?7 AND status = 'resolving' AND state_version = ?8
               AND model_id IS NULL",
            params![
                next_version,
                to_i64(bytes_total)?,
                to_required_i64(bytes_completed)?,
                to_i64(files_total)?,
                to_required_i64(files_completed)?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "remote_export_progress",
            "{\"phase\":\"preparing\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Appends one verified remote manifest page to an unbound resolving task.
    ///
    /// # Errors
    ///
    /// Returns an error for page replay/change, ordering gaps, digest mismatch,
    /// or stale task state.
    #[allow(clippy::too_many_lines)]
    pub fn append_modelship_manifest_page(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        page: &RemoteManifestPage,
        changed_at: &str,
    ) -> Result<(), RegistryError> {
        page.validate()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        let input = task_input_by_id(&transaction, task_id)?;
        let TaskInput::ModelshipPull(details) = input else {
            return Err(RegistryError::InvalidData(
                "manifest page belongs to a non-ModelShip task".to_owned(),
            ));
        };
        if task.status != TaskStatus::Resolving
            || task.state_version != expected_version
            || task.model_id.is_some()
            || details
                .expected_content_digest
                .as_ref()
                .is_some_and(|expected| expected != &page.content_digest)
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let existing_pages: i64 = transaction.query_row(
            "SELECT count(*) FROM task_events
             WHERE task_id = ?1 AND event_type = 'remote_manifest_page'",
            [task_id.as_str()],
            |row| row.get(0),
        )?;
        if u32::try_from(existing_pages).ok() != Some(page.page_index) {
            return Err(RegistryError::InvalidData(
                "remote manifest pages must be appended in order".to_owned(),
            ));
        }
        if page.page_index > 0 {
            let first: String = transaction.query_row(
                "SELECT payload_json FROM task_events
                 WHERE task_id = ?1 AND event_type = 'remote_manifest_page'
                 ORDER BY event_seq ASC LIMIT 1",
                [task_id.as_str()],
                |row| row.get(0),
            )?;
            let first: serde_json::Value = serde_json::from_str(&first)
                .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
            let invariant_matches = first
                .get("operation_id")
                .and_then(serde_json::Value::as_str)
                == Some(page.operation_id.as_str())
                && first.get("total_files").and_then(serde_json::Value::as_u64)
                    == Some(page.total_files)
                && first
                    .get("total_size_bytes")
                    .and_then(serde_json::Value::as_u64)
                    == Some(page.total_size_bytes)
                && first
                    .get("content_digest")
                    .and_then(serde_json::Value::as_str)
                    == Some(page.content_digest.as_str());
            if !invariant_matches {
                return Err(RegistryError::InvalidData(
                    "remote manifest page changed its frozen aggregate identity".to_owned(),
                ));
            }
        }
        let (file_count, _, previous_path) = task_file_aggregate(&transaction, task_id)?;
        if page.items.first().map(|item| item.file_index) != Some(file_count)
            || previous_path.as_deref().is_some_and(|path| {
                page.items
                    .first()
                    .is_some_and(|item| path.as_bytes() >= item.relative_path.as_bytes())
            })
        {
            return Err(RegistryError::InvalidData(
                "remote manifest page does not continue the persisted task index".to_owned(),
            ));
        }
        for item in &page.items {
            let manifest = item.as_manifest_file();
            transaction.execute(
                "INSERT INTO task_files (
                    task_id, relative_path, size_bytes, checksum_kind, checksum_value,
                    source_etag, status, bytes_completed
                 ) VALUES (?1, ?2, ?3, 'sha256', ?4, ?5, 'pending', 0)",
                params![
                    task_id.as_str(),
                    manifest.relative_path,
                    to_i64(manifest.size_bytes)?,
                    manifest.checksum_value,
                    manifest.source_etag,
                ],
            )?;
        }
        insert_event(
            &transaction,
            task_id,
            expected_version,
            "remote_manifest_page",
            &serde_json::to_string(&json!({
                "operation_id": page.operation_id,
                "page_index": page.page_index,
                "page_digest": page.page_digest,
                "final_page": page.final_page,
                "total_files": page.total_files,
                "total_size_bytes": page.total_size_bytes,
                "content_digest": page.content_digest,
            }))
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
            changed_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Returns the next remote manifest page and whether the final page was
    /// already durably appended before an interrupted preparation resumed.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted page events are malformed or overflow.
    pub fn modelship_manifest_resume(
        &self,
        task_id: &TaskId,
    ) -> Result<ModelshipManifestResume, RegistryError> {
        let (count, final_page): (i64, i64) = self.connection.query_row(
            "SELECT count(*), coalesce(max(CASE
                        WHEN json_extract(payload_json, '$.final_page') = 1 THEN 1 ELSE 0 END), 0)
             FROM task_events
             WHERE task_id = ?1 AND event_type = 'remote_manifest_page'",
            [task_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(ModelshipManifestResume {
            next_page_index: u32::try_from(count)
                .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
            final_page_persisted: final_page != 0,
        })
    }

    /// Verifies the complete remote manifest, creates/reuses the logical model,
    /// and binds the resolving task without advancing its public status.
    ///
    /// # Errors
    ///
    /// Returns an error for incomplete pages, aggregate/digest mismatch, identity
    /// conflict, or stale task state.
    #[allow(clippy::too_many_lines)]
    pub fn bind_modelship_pull_manifest(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        content_digest: &ContentDigest,
        total_files: u64,
        total_size_bytes: u64,
        changed_at: &str,
    ) -> Result<ModelshipPullBinding, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        let input = task_input_by_id(&transaction, task_id)?;
        let TaskInput::ModelshipPull(details) = &input else {
            return Err(RegistryError::InvalidData(
                "cannot bind a non-ModelShip pull manifest".to_owned(),
            ));
        };
        if task.status != TaskStatus::Resolving
            || task.state_version != expected_version
            || task.model_id.is_some()
            || !(1..=MAX_REMOTE_FILES).contains(&total_files)
            || details
                .expected_content_digest
                .as_ref()
                .is_some_and(|expected| expected != content_digest)
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        validate_task_manifest_digest(
            &transaction,
            task_id,
            total_files,
            total_size_bytes,
            content_digest,
        )?;
        let final_path = CanonicalPath::new(
            details
                .storage_root
                .as_path()
                .join("local")
                .join(content_digest.as_str()),
        )
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let identity = ModelIdentity::modelship(
            details.remote_peer_id.clone(),
            details.name.clone(),
            content_digest.clone(),
            details.storage_root.clone(),
        );
        let existing = find_model_by_identity(&transaction, &identity)?;
        let (model_id, model_created) = if let Some(existing) = existing {
            if !matches!(existing.state, ModelState::Ready | ModelState::Failed)
                || existing.superseded_at.is_some()
            {
                return Err(RegistryError::IdentityConflict(existing.model_id));
            }
            (existing.model_id, false)
        } else {
            let model_id = ModelId::new();
            insert_modelship_model(
                &transaction,
                &model_id,
                &identity,
                &final_path,
                &details.source_ip,
                Some(&details.source_endpoint),
                details.remote_origin.as_ref(),
                changed_at,
            )?;
            (model_id, true)
        };
        let changed = transaction.execute(
            "UPDATE tasks
             SET model_id = ?1, bytes_total = ?2, bytes_completed = 0,
                 files_total = ?3, files_completed = 0, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 progress_phase = 'downloading', updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND status = 'resolving' AND state_version = ?6
               AND model_id IS NULL",
            params![
                model_id.as_str(),
                to_required_i64(total_size_bytes)?,
                to_required_i64(total_files)?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE models
             SET state = CASE WHEN state = 'failed' THEN 'pending' ELSE state END,
                 latest_task_id = ?1, removed_at = NULL, updated_at = ?2,
                 state_version = state_version + 1
             WHERE model_id = ?3",
            params![task_id.as_str(), changed_at, model_id.as_str()],
        )?;
        insert_event(
            &transaction,
            task_id,
            expected_version,
            "remote_manifest_bound",
            &format!("{{\"model_id\":\"{model_id}\"}}"),
            changed_at,
        )?;
        let object = local_managed_object(&transaction, &details.storage_root, content_digest)?;
        transaction.commit()?;
        Ok(ModelshipPullBinding {
            model_id,
            model_created,
            object,
        })
    }

    /// Restores durable offsets from the immediately preceding retry attempt.
    ///
    /// Progress is inherited only when both attempts use the same staging key,
    /// every immutable file field matches, and the parent did not fail content
    /// verification. The update is set based so a 100,000-file retry does not
    /// materialize its manifest or issue one query per file.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task is the expected active `ModelShip`
    /// download or when persisted retry inputs are inconsistent.
    #[allow(clippy::too_many_lines)]
    pub fn restore_modelship_retry_progress(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status != TaskStatus::Downloading
            || task.state_version != expected_version
            || task.remote_peer_id.is_none()
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let TaskInput::ModelshipPull(details) = task_input_by_id(&transaction, task_id)? else {
            return Err(RegistryError::InvalidData(
                "remote retry does not have ModelShip pull input".to_owned(),
            ));
        };
        let Some(parent_id) = task.parent_task_id.as_ref() else {
            transaction.commit()?;
            return Ok(task);
        };
        let parent = task_by_id(&transaction, parent_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(parent_id.clone()))?;
        let TaskInput::ModelshipPull(parent_details) = task_input_by_id(&transaction, parent_id)?
        else {
            return Err(RegistryError::InvalidData(
                "remote retry parent does not have ModelShip pull input".to_owned(),
            ));
        };
        let can_restore = details.staging_key == parent_details.staging_key
            && parent.status.is_terminal()
            && parent.error_code.as_deref() != Some(ErrorCode::IntegrityError.as_str())
            && parent.error_code.as_deref() != Some(ErrorCode::SourceChanged.as_str());
        if can_restore {
            let child_count: i64 = transaction.query_row(
                "SELECT count(*) FROM task_files WHERE task_id = ?1",
                [task_id.as_str()],
                |row| row.get(0),
            )?;
            let matching_count: i64 = transaction.query_row(
                "SELECT count(*)
                 FROM task_files child
                 JOIN task_files parent
                   ON parent.task_id = ?1
                  AND parent.relative_path = child.relative_path
                  AND parent.size_bytes = child.size_bytes
                  AND parent.checksum_kind = child.checksum_kind
                  AND parent.checksum_value = child.checksum_value
                  AND parent.source_etag = child.source_etag
                 WHERE child.task_id = ?2",
                params![parent_id.as_str(), task_id.as_str()],
                |row| row.get(0),
            )?;
            if child_count == 0 || matching_count != child_count {
                return Err(RegistryError::InvalidData(
                    "remote retry manifest differs from its parent".to_owned(),
                ));
            }
            transaction.execute(
                "UPDATE task_files AS child
                 SET status = (SELECT parent.status FROM task_files parent
                               WHERE parent.task_id = ?1
                                 AND parent.relative_path = child.relative_path),
                     bytes_completed = (SELECT parent.bytes_completed FROM task_files parent
                                        WHERE parent.task_id = ?1
                                          AND parent.relative_path = child.relative_path)
                 WHERE child.task_id = ?2",
                params![parent_id.as_str(), task_id.as_str()],
            )?;
        }
        let (bytes_completed, files_completed): (i64, i64) = transaction.query_row(
            "SELECT coalesce(sum(bytes_completed), 0),
                    coalesce(sum(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0)
             FROM task_files WHERE task_id = ?1",
            [task_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = NULL, speed_bytes_per_second = NULL,
                 eta_seconds = NULL, updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND status = 'downloading' AND state_version = ?6",
            params![
                next_version,
                bytes_completed,
                files_completed,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "remote_retry_progress_restored",
            if can_restore {
                "{\"restored\":true}"
            } else {
                "{\"restored\":false}"
            },
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Creates a complete import batch in one immediate transaction.
    ///
    /// # Errors
    ///
    /// Returns an error without creating any task when one item is invalid or
    /// any insert, request persistence, or event write fails.
    pub fn create_import_batch(&mut self, items: &[NewImportTask]) -> Result<(), RegistryError> {
        if items.is_empty() {
            return Err(RegistryError::InvalidData(
                "import batch cannot be empty".to_owned(),
            ));
        }
        for item in items {
            validate_new_task(&item.task)?;
            let TaskInput::Import { ownership, .. } = &item.input else {
                return Err(RegistryError::InvalidData(
                    "import batch contains a non-import input".to_owned(),
                ));
            };
            if item.task.kind != TaskKind::Import
                || item.task.model_id.is_some()
                || item.task.import_ownership != Some(*ownership)
            {
                return Err(RegistryError::InvalidData(
                    "import batch task and input differ".to_owned(),
                ));
            }
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for item in items {
            insert_task(&transaction, &item.task)?;
            insert_task_input(&transaction, &item.task, &item.input)?;
            insert_event(
                &transaction,
                &item.task.task_id,
                0,
                "task_created",
                "{\"status\":\"queued\"}",
                &item.task.created_at,
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Creates a queued task for an existing remote model and persists the
    /// immutable manifest used by retry, replace, and removed recovery.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid manifest, incompatible task/input, or
    /// any failed Registry transaction.
    pub fn create_pull_task_with_manifest(
        &mut self,
        task: &NewTask,
        input: &TaskInput,
        files: &[ManifestFile],
        source_attempts: &[SourceAttempt],
    ) -> Result<(), RegistryError> {
        if task.kind != TaskKind::Pull || !matches!(input, TaskInput::Pull { .. }) {
            return Err(RegistryError::InvalidData(
                "pull manifest requires a pull task and input".to_owned(),
            ));
        }
        validate_manifest(files).map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        validate_source_attempts(input, source_attempts)?;
        validate_new_task(task)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_task(&transaction, task)?;
        insert_task_input(&transaction, task, input)?;
        insert_task_files(&transaction, &task.task_id, files)?;
        set_task_totals(&transaction, &task.task_id, files)?;
        insert_source_attempts(&transaction, &task.task_id, source_attempts)?;
        let model_id = task.model_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("pull task requires a model ID".to_owned())
        })?;
        let changed = transaction.execute(
            "UPDATE models
             SET latest_task_id = ?1, updated_at = ?2, state_version = state_version + 1
             WHERE model_id = ?3",
            params![task.task_id.as_str(), task.created_at, model_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        insert_event(
            &transaction,
            &task.task_id,
            0,
            "task_created",
            "{\"status\":\"queued\"}",
            &task.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    fn create_task_internal(
        &mut self,
        task: &NewTask,
        input: Option<&TaskInput>,
    ) -> Result<(), RegistryError> {
        validate_new_task(task)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_task(&transaction, task)?;
        if let Some(input) = input {
            insert_task_input(&transaction, task, input)?;
        }
        if let Some(model_id) = &task.model_id {
            let changed = transaction.execute(
                "UPDATE models
                 SET latest_task_id = ?1, updated_at = ?2, state_version = state_version + 1
                 WHERE model_id = ?3",
                params![task.task_id.as_str(), task.created_at, model_id.as_str()],
            )?;
            if changed != 1 {
                return Err(RegistryError::ModelNotFound(model_id.clone()));
            }
        }
        insert_event(
            &transaction,
            &task.task_id,
            0,
            "task_created",
            "{\"status\":\"queued\"}",
            &task.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Stores a metadata-only import plan and resets its progress counters.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale/non-resolving import task, a plan containing
    /// content checksums, or a failed Registry transaction.
    pub fn prepare_import_plan(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        files: &[ManifestFile],
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let total = validate_manifest(files)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if files.iter().any(|file| {
            file.checksum_kind != super::pull::ChecksumKind::None
                || file.checksum_value.is_some()
                || file.source_etag.is_some()
        }) {
            return Err(RegistryError::InvalidData(
                "import plan must not contain content checksums or source etags".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Import
            || task.status != TaskStatus::Resolving
            || task.state_version != expected_version
            || task.model_id.is_some()
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "DELETE FROM task_files WHERE task_id = ?1",
            [task_id.as_str()],
        )?;
        insert_task_files(&transaction, task_id, files)?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_total = ?2, bytes_completed = 0,
                 files_total = ?3, files_completed = 0, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND kind = 'import' AND model_id IS NULL
               AND status = 'resolving' AND state_version = ?6",
            params![
                next_version,
                to_required_i64(total)?,
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "import_plan_resolved",
            "{\"status\":\"resolving\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Replaces a verified import plan with its final SHA-256 manifest.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task is the expected verifying import and
    /// every final path and size matches the provisional plan.
    pub fn seal_import_manifest(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        files: &[ManifestFile],
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let total = validate_manifest(files)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        content_digest(files).map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Import
            || task.status != TaskStatus::Verifying
            || task.state_version != expected_version
            || task.model_id.is_some()
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let planned = query_task_files(&transaction, task_id)?;
        let matches_plan = planned.len() == files.len()
            && planned.iter().zip(files).all(|(planned, verified)| {
                planned.status == FileStatus::Pending
                    && planned.bytes_completed == 0
                    && planned.manifest.relative_path == verified.relative_path
                    && planned.manifest.size_bytes == verified.size_bytes
                    && planned.manifest.checksum_kind == super::pull::ChecksumKind::None
            });
        if !matches_plan {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} verified manifest differs from its import plan"
            )));
        }
        for file in files {
            let changed = transaction.execute(
                "UPDATE task_files
                 SET checksum_kind = ?1, checksum_value = ?2, source_etag = ?3,
                     status = 'completed', bytes_completed = size_bytes
                 WHERE task_id = ?4 AND relative_path = ?5 AND size_bytes = ?6
                   AND checksum_kind = 'none' AND checksum_value IS NULL",
                params![
                    file.checksum_kind.as_str(),
                    file.checksum_value,
                    file.source_etag,
                    task_id.as_str(),
                    file.relative_path,
                    to_i64(file.size_bytes)?,
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_total = ?2, bytes_completed = ?2,
                 files_total = ?3, files_completed = ?3, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND kind = 'import' AND model_id IS NULL
               AND status = 'verifying' AND state_version = ?6",
            params![
                next_version,
                to_required_i64(total)?,
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "import_manifest_verified",
            "{\"status\":\"verifying\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Applies a kind-aware legal transition using optimistic locking.
    ///
    /// # Errors
    ///
    /// Returns an error for a missing task, stale state version, illegal
    /// transition, or failed Registry transaction.
    pub fn transition_task(
        &mut self,
        task_id: &TaskId,
        transition: &TaskTransition,
    ) -> Result<TaskRecord, RegistryError> {
        self.transition_task_internal(task_id, transition, false)
    }

    /// Applies a legal transition and atomically resets aggregate and per-file
    /// progress for the new processing phase.
    ///
    /// # Errors
    ///
    /// Returns an error for a terminal target state, a stale task, an illegal
    /// transition, or a failed Registry transaction.
    pub fn transition_task_reset_progress(
        &mut self,
        task_id: &TaskId,
        transition: &TaskTransition,
    ) -> Result<TaskRecord, RegistryError> {
        if transition.next_status.is_terminal() {
            return Err(RegistryError::InvalidData(
                "cannot reset progress while entering a terminal task state".to_owned(),
            ));
        }
        self.transition_task_internal(task_id, transition, true)
    }

    #[allow(clippy::too_many_lines)]
    fn transition_task_internal(
        &mut self,
        task_id: &TaskId,
        transition: &TaskTransition,
        reset_progress: bool,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status != transition.expected_status
            || task.state_version != transition.expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let ownership = task.ownership();
        if !task
            .status
            .can_transition_to(transition.next_status, task.kind, ownership)
            || (transition.next_status == TaskStatus::Completed && task.model_id.is_none())
        {
            return Err(RegistryError::InvalidData(format!(
                "illegal {} transition {} -> {}",
                task.kind, task.status, transition.next_status
            )));
        }
        let valid_error = if transition.next_status == TaskStatus::Failed {
            transition.error_code.is_some()
                && transition
                    .error_message
                    .as_deref()
                    .is_some_and(|message| !message.is_empty())
                && transition.error_retryable.is_some()
        } else {
            transition.error_code.is_none()
                && transition.error_message.is_none()
                && transition.error_retryable.is_none()
                && transition.error_action.is_none()
        };
        if !valid_error {
            return Err(RegistryError::InvalidData(
                "task failure metadata is incomplete or set on a non-failed state".to_owned(),
            ));
        }

        let next_version = transition.expected_version + 1;
        let finished_at = transition
            .next_status
            .is_terminal()
            .then_some(transition.changed_at.as_str());
        let started_at =
            (!transition.next_status.is_terminal()).then_some(transition.changed_at.as_str());
        let heartbeat_at =
            (!transition.next_status.is_terminal()).then_some(transition.changed_at.as_str());
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = ?1, state_version = ?2, error_code = ?3, error_message = ?4,
                 error_retryable = ?5, error_action = ?6,
                 updated_at = ?7, finished_at = ?8,
                 started_at = coalesce(started_at, ?9), heartbeat_at = ?10,
                 bytes_completed = CASE WHEN ?11 THEN 0 ELSE bytes_completed END,
                 files_completed = CASE WHEN ?11 THEN 0 ELSE files_completed END,
                 current_file = CASE WHEN ?11 THEN NULL ELSE current_file END,
                 speed_bytes_per_second = CASE WHEN ?11 THEN NULL ELSE speed_bytes_per_second END,
                 eta_seconds = CASE WHEN ?11 THEN NULL ELSE eta_seconds END
             WHERE task_id = ?12 AND status = ?13 AND state_version = ?14",
            params![
                transition.next_status.as_str(),
                next_version,
                transition.error_code.map(ErrorCode::as_str),
                transition.error_message,
                transition.error_retryable,
                transition.error_action,
                transition.changed_at,
                finished_at,
                started_at,
                heartbeat_at,
                reset_progress,
                task_id.as_str(),
                transition.expected_status.as_str(),
                transition.expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if reset_progress {
            transaction.execute(
                "UPDATE task_files SET status = 'pending', bytes_completed = 0
                 WHERE task_id = ?1",
                [task_id.as_str()],
            )?;
        }

        if let Some(model_id) = &task.model_id {
            update_model_after_transition(
                &transaction,
                model_id,
                transition.next_status,
                task.kind,
                task_id,
                &transition.changed_at,
            )?;
        }
        let payload = format!(
            "{{\"from\":\"{}\",\"to\":\"{}\"}}",
            transition.expected_status, transition.next_status
        );
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_transitioned",
            &payload,
            &transition.changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Atomically stores a verified local manifest, creates or reuses its
    /// snapshot, applies external replacement semantics, binds the import
    /// task, and moves it from verifying to completed.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid snapshot, a stale or incompatible task,
    /// an unusable existing identity, or a failed Registry transaction.
    #[allow(clippy::too_many_lines)]
    pub fn complete_import_snapshot(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        model: &NewModel,
        completed_at: &str,
    ) -> Result<ModelId, RegistryError> {
        self.complete_import_snapshot_guarded(task_id, expected_version, model, None, completed_at)
    }

    /// Completes an import while requiring an identity lookup performed before
    /// filesystem I/O to still describe the same existing model record.
    ///
    /// # Errors
    ///
    /// Returns an error for all ordinary import completion failures or when the
    /// guarded model changed version, state, removal, or supersede markers.
    #[allow(clippy::too_many_lines)]
    pub fn complete_import_snapshot_guarded(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        model: &NewModel,
        existing_guard: Option<&ExistingModelGuard>,
        completed_at: &str,
    ) -> Result<ModelId, RegistryError> {
        validate_new_model(model)?;
        if model.state != ModelState::Ready
            || !matches!(
                model.identity,
                ModelIdentity::LocalExternal { .. } | ModelIdentity::LocalManaged { .. }
            )
        {
            return Err(RegistryError::InvalidData(
                "completed import must bind a ready local model".to_owned(),
            ));
        }

        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Import
            || task.status != TaskStatus::Verifying
            || task.state_version != expected_version
            || task.model_id.is_some()
            || task.ownership() != model.identity.ownership()
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }

        let input = task_input_by_id(&transaction, task_id)?;
        validate_import_completion_input(&input, model)?;
        let files = query_task_files(&transaction, task_id)?;
        if files.is_empty()
            || files.iter().any(|file| {
                file.status != FileStatus::Completed
                    || file.manifest.size_bytes != Some(file.bytes_completed)
            })
        {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} import manifest is not fully verified"
            )));
        }
        let manifest = files
            .iter()
            .map(|file| file.manifest.clone())
            .collect::<Vec<_>>();
        let digest = content_digest(&manifest)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if local_identity_digest(&model.identity) != &digest {
            return Err(RegistryError::InvalidData(
                "completed import identity differs from its manifest digest".to_owned(),
            ));
        }

        let TaskInput::Import { replace, .. } = &input else {
            unreachable!("validated import completion input");
        };
        let conflicts = external_location_conflicts(&transaction, &model.identity)?;
        if let Some(conflict) = conflicts.first()
            && !replace
        {
            return Err(RegistryError::LocalContentChanged(
                conflict.model_id.clone(),
            ));
        }

        let existing = find_model_by_identity(&transaction, &model.identity)?;
        if let Some(guard) = existing_guard {
            let Some(existing) = existing.as_ref() else {
                return Err(RegistryError::ModelStateConflict(guard.model_id.clone()));
            };
            if existing.model_id != guard.model_id
                || existing.state_version != guard.expected_version
                || existing.state != guard.state
                || existing.removed_at != guard.removed_at
                || existing.superseded_at != guard.superseded_at
            {
                return Err(RegistryError::ModelStateConflict(guard.model_id.clone()));
            }
        }

        let model_id = if let Some(existing) = existing {
            if existing.superseded_at.is_some() || existing.state != ModelState::Ready {
                return Err(RegistryError::IdentityConflict(existing.model_id));
            }
            if existing.model_id != model.model_id {
                return Err(RegistryError::IdentityConflict(existing.model_id));
            }
            transaction.execute(
                "UPDATE models
                     SET removed_at = NULL, label = coalesce(?1, label), latest_task_id = ?2,
                         updated_at = ?3, state_version = state_version + 1
                     WHERE model_id = ?4",
                params![
                    model.label,
                    task_id.as_str(),
                    completed_at,
                    existing.model_id.as_str()
                ],
            )?;
            existing.model_id
        } else {
            insert_model(&transaction, model)?;
            transaction.execute(
                "UPDATE models SET latest_task_id = ?1 WHERE model_id = ?2",
                params![task_id.as_str(), model.model_id.as_str()],
            )?;
            model.model_id.clone()
        };

        for conflict in conflicts {
            let changed = transaction.execute(
                "UPDATE models
                 SET superseded_at = ?1, updated_at = ?1, state_version = state_version + 1
                 WHERE model_id = ?2 AND state_version = ?3 AND state = 'ready'
                   AND removed_at IS NULL AND superseded_at IS NULL",
                params![
                    completed_at,
                    conflict.model_id.as_str(),
                    conflict.state_version
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::ModelStateConflict(conflict.model_id));
            }
        }

        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [model_id.as_str()],
        )?;
        for file in &manifest {
            insert_model_file(&transaction, &model_id, file)?;
        }
        ensure_local_managed_object(&transaction, model, &model_id, &manifest, completed_at)?;
        let size = files.iter().try_fold(0_u64, |total, file| {
            total.checked_add(file.bytes_completed).ok_or_else(|| {
                RegistryError::InvalidData("verified model size overflow".to_owned())
            })
        })?;

        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET model_id = ?1, status = 'completed', state_version = ?2,
                 bytes_completed = ?3, files_completed = ?4, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?5, finished_at = ?5, heartbeat_at = NULL
             WHERE task_id = ?6 AND kind = 'import' AND model_id IS NULL
               AND status = 'verifying' AND state_version = ?7",
            params![
                model_id.as_str(),
                next_version,
                to_required_i64(size)?,
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                completed_at,
                task_id.as_str(),
                expected_version
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE models
             SET state = 'ready', ready_at = coalesce(ready_at, ?1), removed_at = NULL,
                 latest_task_id = ?2, file_count = ?3, size_bytes = ?4,
                 updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?5",
            params![
                completed_at,
                task_id.as_str(),
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                to_required_i64(size)?,
                model_id.as_str(),
            ],
        )?;
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_completed",
            "{\"status\":\"completed\"}",
            completed_at,
        )?;
        transaction.commit()?;
        Ok(model_id)
    }

    /// Returns a model by full ID, including removed or superseded history.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is absent or Registry data is invalid.
    pub fn model(&self, model_id: &ModelId) -> Result<ModelRecord, RegistryError> {
        model_by_id(&self.connection, model_id)?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))
    }

    /// Returns a task by full ID regardless of model visibility.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is absent or Registry data is invalid.
    pub fn task(&self, task_id: &TaskId) -> Result<TaskRecord, RegistryError> {
        task_by_id(&self.connection, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))
    }

    /// Returns direct children of one task in immutable creation order.
    ///
    /// # Errors
    ///
    /// Returns an error when task rows cannot be decoded.
    pub fn task_children(&self, task_id: &TaskId) -> Result<Vec<TaskRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM tasks WHERE parent_task_id = ?1
             ORDER BY created_at ASC, task_id ASC",
        )?;
        let rows = statement.query_map([task_id.as_str()], row_to_task)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Returns the minimum state required to decide whether a watch snapshot changed.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is absent or Registry data is invalid.
    pub fn task_watch_head(&self, task_id: &TaskId) -> Result<(TaskStatus, i64), RegistryError> {
        self.connection
            .query_row(
                "SELECT status, state_version FROM tasks WHERE task_id = ?1",
                [task_id.as_str()],
                |row| Ok((parse_column(row, "status")?, row.get("state_version")?)),
            )
            .optional()?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))
    }

    /// Returns only ready, registered, non-superseded snapshots.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query or data decoding fails.
    pub fn visible_models(&self) -> Result<Vec<ModelRecord>, RegistryError> {
        query_models(
            &self.connection,
            "SELECT * FROM visible_models ORDER BY created_at DESC, model_id DESC",
        )
    }

    /// Returns one bounded, stable model catalog page and a digest of the complete filtered set.
    ///
    /// The complete result is streamed through the digest calculation without being retained in
    /// memory. Only `limit + 1` rows after the keyset cursor are materialized.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid limit or when Registry rows cannot be decoded.
    pub fn remote_catalog_page(
        &self,
        filter: &RemoteCatalogFilter,
        after: Option<&ModelId>,
        limit: usize,
    ) -> Result<RemoteCatalogPage, RegistryError> {
        if !(1..=256).contains(&limit) {
            return Err(RegistryError::InvalidData(
                "remote catalog limit must be between 1 and 256".to_owned(),
            ));
        }
        let mut sql = String::from(
            "SELECT * FROM visible_models
             WHERE size_bytes IS NOT NULL
               AND file_count BETWEEN 1 AND 100000
               AND latest_task_id IS NOT NULL",
        );
        let mut values = Vec::new();
        match filter {
            RemoteCatalogFilter::All | RemoteCatalogFilter::ContentDigest(_) => {}
            RemoteCatalogFilter::Query(query) => {
                if query.is_empty() {
                    return Err(RegistryError::InvalidData(
                        "remote catalog query cannot be empty".to_owned(),
                    ));
                }
                if let Ok(selector) = query.parse::<ModelIdSelector>() {
                    sql.push_str(
                        " AND ((instr(modelship_nfkc_casefold(display_name),
                                     modelship_nfkc_casefold(?)) > 0)
                               OR (namespace IS NOT NULL AND repository IS NOT NULL
                                   AND instr(modelship_nfkc_casefold(namespace || '/' || repository),
                                             modelship_nfkc_casefold(?)) > 0)
                               OR substr(model_id, 1, length(?)) = ?)",
                    );
                    values.push(SqlValue::Text(query.clone()));
                    values.push(SqlValue::Text(query.clone()));
                    values.push(SqlValue::Text(selector.as_str().to_owned()));
                    values.push(SqlValue::Text(selector.as_str().to_owned()));
                } else {
                    sql.push_str(
                        " AND ((instr(modelship_nfkc_casefold(display_name),
                                     modelship_nfkc_casefold(?)) > 0)
                               OR (namespace IS NOT NULL AND repository IS NOT NULL
                                   AND instr(modelship_nfkc_casefold(namespace || '/' || repository),
                                             modelship_nfkc_casefold(?)) > 0))",
                    );
                    values.push(SqlValue::Text(query.clone()));
                    values.push(SqlValue::Text(query.clone()));
                }
            }
            RemoteCatalogFilter::ModelId(model_id) => {
                sql.push_str(" AND model_id = ?");
                values.push(SqlValue::Text(model_id.to_string()));
            }
        }
        sql.push_str(" ORDER BY model_id ASC");

        let mut statement = self.connection.prepare(&sql)?;
        let mut rows = statement.query(params_from_iter(values))?;
        let mut digest = Sha256::new();
        let mut models = Vec::with_capacity(limit.saturating_add(1));
        let mut cursor_found = after.is_none();
        while let Some(row) = rows.next()? {
            let model = row_to_model(row)?;
            let Some(content_digest) = remote_catalog_content_digest(&self.connection, &model)?
            else {
                continue;
            };
            if matches!(
                filter,
                RemoteCatalogFilter::ContentDigest(expected) if expected != &content_digest
            ) {
                continue;
            }
            digest_remote_catalog_model(&mut digest, &model, &content_digest)?;
            if !cursor_found {
                cursor_found = after.is_some_and(|after| after == &model.model_id);
                continue;
            }
            if models.len() <= limit {
                models.push(RemoteCatalogModel {
                    model,
                    content_digest,
                });
            }
        }
        let has_more = models.len() > limit;
        models.truncate(limit);
        Ok(RemoteCatalogPage {
            models,
            has_more,
            cursor_found,
            set_digest: format!("{:x}", digest.finalize()),
        })
    }

    /// Creates an idempotent persistent export before any hashing or copying starts.
    ///
    /// # Errors
    ///
    /// Returns an error for an unavailable model, conflicting idempotency key,
    /// resource-limit violation, or inconsistent staging parameters.
    pub fn create_or_get_export(
        &mut self,
        request: &CreateExport,
    ) -> Result<(ExportRecord, bool), RegistryError> {
        self.create_or_get_export_with_capacity(request, |_| Ok(()))
    }

    /// Creates an operation with capacity inspection and reservation in the same transaction.
    /// The inspector receives all durable claims, including the proposed operation.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid input, resource limits, or an inspector rejection.
    #[allow(clippy::too_many_lines)]
    pub fn create_or_get_export_with_capacity(
        &mut self,
        request: &CreateExport,
        inspect_capacity: impl FnOnce(&[StagingReservation]) -> Result<(), RegistryError>,
    ) -> Result<(ExportRecord, bool), RegistryError> {
        validate_create_export(request)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = export_by_owner_key(
            &transaction,
            &request.owner_node_id,
            &request.idempotency_key,
        )? {
            let released_staging_was_cleaned = existing.state == ExportState::Released
                && existing.staging_root.is_none()
                && existing.staging_key.is_none();
            let model = model_by_id(&transaction, &existing.source_model_id)?
                .ok_or_else(|| RegistryError::ModelNotFound(existing.source_model_id.clone()))?;
            let expected_digest = request
                .expected_content_digest
                .as_ref()
                .or(model.content_digest.as_ref());
            if request.expected_content_digest.is_some()
                && model.content_digest.is_some()
                && request.expected_content_digest != model.content_digest
            {
                return Err(RegistryError::LocalContentChanged(model.model_id));
            }
            let digest_conflicts = match existing.state {
                ExportState::Preparing | ExportState::Failed => {
                    existing.content_digest.as_ref() != expected_digest
                }
                ExportState::Ready | ExportState::Released => expected_digest
                    .is_some_and(|expected| existing.content_digest.as_ref() != Some(expected)),
            };
            if existing.source_model_id != request.source_model_id
                || existing.local_task_id != request.local_task_id
                || existing.preparation_generation != request.preparation_generation
                || (!released_staging_was_cleaned
                    && (existing.staging_root != request.staging_root
                        || existing.staging_key != request.staging_key))
                || digest_conflicts
            {
                return Err(RegistryError::InvalidData(
                    "export idempotency key is bound to different immutable parameters".to_owned(),
                ));
            }
            transaction.commit()?;
            return Ok((existing, false));
        }

        let model = model_by_id(&transaction, &request.source_model_id)?
            .ok_or_else(|| RegistryError::ModelNotFound(request.source_model_id.clone()))?;
        if model.state != ModelState::Ready
            || model.removed_at.is_some()
            || model.superseded_at.is_some()
            || model
                .file_count
                .is_none_or(|count| !(1..=MAX_REMOTE_FILES).contains(&count))
        {
            return Err(RegistryError::ModelNotFound(
                request.source_model_id.clone(),
            ));
        }
        let expected_digest = request
            .expected_content_digest
            .as_ref()
            .or(model.content_digest.as_ref());
        if request.expected_content_digest.is_some()
            && model.content_digest.is_some()
            && request.expected_content_digest != model.content_digest
        {
            return Err(RegistryError::LocalContentChanged(model.model_id));
        }
        let external = model.ownership == Ownership::External;
        if external && model.size_bytes.is_none() {
            return Err(RegistryError::InvalidData(
                "external export has no byte total".to_owned(),
            ));
        }
        if external != request.staging_root.is_some() || external != request.staging_key.is_some() {
            return Err(RegistryError::InvalidData(
                "only external exports require a persistent staging location".to_owned(),
            ));
        }
        let home_operations: i64 = transaction.query_row(
            "SELECT
                 (SELECT count(*) FROM export_sessions WHERE state <> 'released') +
                 (SELECT count(*) FROM transfer_sessions
                  WHERE lifecycle_state NOT IN ('completed', 'expired'))",
            [],
            |row| row.get(0),
        )?;
        let peer_operations: i64 = transaction.query_row(
            "SELECT
                 (SELECT count(*) FROM export_sessions
                  WHERE owner_node_id = ?1 AND state <> 'released') +
                 (SELECT count(*) FROM transfer_sessions
                  WHERE owner_node_id = ?1
                    AND lifecycle_state NOT IN ('completed', 'expired'))",
            [request.owner_node_id.as_str()],
            |row| row.get(0),
        )?;
        if home_operations >= 128 || peer_operations >= 16 {
            return Err(RegistryError::InvalidData(
                "unfinished export operation limit reached".to_owned(),
            ));
        }
        let export_id = ExportId::new();
        transaction.execute(
            "INSERT INTO export_sessions (
                export_id, owner_node_id, idempotency_key, local_task_id,
                preparation_generation, source_model_id, state, content_digest,
                staging_root, staging_key, lease_expires_at, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'preparing', ?7, ?8, ?9, ?10, ?11, ?11)",
            params![
                export_id.as_str(),
                request.owner_node_id.as_str(),
                request.idempotency_key,
                request.local_task_id.as_ref().map(TaskId::as_str),
                to_required_i64(request.preparation_generation)?,
                request.source_model_id.as_str(),
                expected_digest.map(ContentDigest::as_str),
                request.staging_root.as_ref().map(CanonicalPath::as_str),
                request.staging_key,
                request.lease_expires_at,
                request.created_at,
            ],
        )?;
        let created = export_by_id(&transaction, &export_id)?.ok_or_else(|| {
            RegistryError::InvalidData("newly inserted export is not readable".to_owned())
        })?;
        let reservations = staging_reservations(&transaction)?;
        validate_staging_budget(&reservations)?;
        inspect_capacity(&reservations)?;
        transaction.commit()?;
        Ok((created, true))
    }

    /// Returns an export owned by one authenticated client node.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry row is invalid.
    pub fn export_for_owner(
        &self,
        export_id: &ExportId,
        owner: &NodeId,
    ) -> Result<Option<ExportRecord>, RegistryError> {
        let export = export_by_id(&self.connection, export_id)?;
        Ok(export.filter(|record| &record.owner_node_id == owner))
    }

    /// Returns one export by its owner-scoped idempotency key.
    ///
    /// # Errors
    ///
    /// Returns an error when the persisted row is malformed.
    pub fn export_for_owner_key(
        &self,
        owner: &NodeId,
        idempotency_key: &str,
    ) -> Result<Option<ExportRecord>, RegistryError> {
        export_by_owner_key(&self.connection, owner, idempotency_key)
    }

    /// Returns external export bytes reserved or still present in staging.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid aggregate or Registry query failure.
    pub fn export_staging_reserved_bytes(&self) -> Result<u64, RegistryError> {
        let reserved: i64 = self.connection.query_row(
            "SELECT coalesce(sum(model.size_bytes), 0)
             FROM export_sessions export
             JOIN models model ON model.model_id = export.source_model_id
             WHERE export.staging_root IS NOT NULL",
            [],
            |row| row.get(0),
        )?;
        u64::try_from(reserved).map_err(|error| RegistryError::InvalidData(error.to_string()))
    }

    /// Rechecks retained staging claims before writing or resuming an operation.
    ///
    /// # Errors
    ///
    /// Returns an error for over-budget claims or insufficient filesystem capacity.
    pub fn validate_staging_capacity(
        &self,
        inspect_capacity: impl FnOnce(&[StagingReservation]) -> Result<(), RegistryError>,
    ) -> Result<(), RegistryError> {
        let reservations = staging_reservations(&self.connection)?;
        validate_staging_budget(&reservations)?;
        inspect_capacity(&reservations)
    }

    /// Returns every export whose durable preparation must be started or resumed.
    ///
    /// # Errors
    ///
    /// Returns an error when any row is invalid.
    pub fn preparing_exports(&self) -> Result<Vec<ExportRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM export_sessions WHERE state = 'preparing'
             ORDER BY created_at ASC, export_id ASC",
        )?;
        statement
            .query_map([], row_to_export)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Returns active exports whose lease has expired at or before `now`.
    ///
    /// # Errors
    ///
    /// Returns an error when any matching row is invalid.
    pub fn expired_exports(&self, now: &str) -> Result<Vec<ExportRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM export_sessions
             WHERE state IN ('preparing', 'ready') AND lease_expires_at <= ?1
             ORDER BY lease_expires_at ASC, export_id ASC",
        )?;
        statement
            .query_map([now], row_to_export)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Returns released external exports whose staging cleanup is incomplete.
    ///
    /// # Errors
    ///
    /// Returns an error when any matching row is invalid.
    pub fn exports_pending_staging_cleanup(&self) -> Result<Vec<ExportRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM export_sessions
             WHERE state = 'released' AND staging_root IS NOT NULL
             ORDER BY updated_at ASC, export_id ASC",
        )?;
        statement
            .query_map([], row_to_export)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Clears an incomplete export index before the same preparation generation resumes.
    ///
    /// # Errors
    ///
    /// Returns a state conflict unless the export is still preparing at the expected generation.
    pub fn reset_export_preparation(
        &mut self,
        export_id: &ExportId,
        expected_generation: u64,
        changed_at: &str,
    ) -> Result<(), RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = transaction.execute(
            "UPDATE export_sessions
             SET progress_bytes = 0, progress_files = 0, updated_at = ?1
             WHERE export_id = ?2 AND state = 'preparing'
               AND preparation_generation = ?3",
            params![
                changed_at,
                export_id.as_str(),
                to_required_i64(expected_generation)?
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "export preparation state changed concurrently".to_owned(),
            ));
        }
        transaction.execute(
            "DELETE FROM export_manifest_pages WHERE export_id = ?1",
            [export_id.as_str()],
        )?;
        transaction.execute(
            "DELETE FROM export_files WHERE export_id = ?1",
            [export_id.as_str()],
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Appends one bounded, globally ordered batch of hashed export files.
    ///
    /// # Errors
    ///
    /// Returns an error for a gap, duplicate/unsafe path, invalid hash, overflow,
    /// or stale preparation generation.
    pub fn append_export_files(
        &mut self,
        export_id: &ExportId,
        expected_generation: u64,
        files: &[RemoteManifestFile],
        changed_at: &str,
    ) -> Result<ExportRecord, RegistryError> {
        if files.is_empty() || files.len() > EXPORT_HASH_BATCH_FILES {
            return Err(RegistryError::InvalidData(
                "export hash batches must contain between 1 and 256 files".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let export = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("export {export_id} was not found"))
        })?;
        if export.state != ExportState::Preparing
            || export.preparation_generation != expected_generation
        {
            return Err(RegistryError::InvalidData(
                "export preparation state changed concurrently".to_owned(),
            ));
        }
        let mut next_index = export.progress_files;
        let mut total_size = export.progress_bytes;
        let mut previous_path = export_file_tail(&transaction, export_id, next_index)?;
        {
            let mut insert = transaction.prepare(
                "INSERT INTO export_files (
                    export_id, file_index, relative_path, size_bytes, sha256
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for file in files {
                file.validate()
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
                if file.file_index != next_index
                    || previous_path
                        .as_deref()
                        .is_some_and(|path| path.as_bytes() >= file.relative_path.as_bytes())
                {
                    return Err(RegistryError::InvalidData(
                        "export files must be globally ordered with consecutive indexes".to_owned(),
                    ));
                }
                insert.execute(params![
                    export_id.as_str(),
                    to_required_i64(file.file_index)?,
                    file.relative_path,
                    to_required_i64(file.size_bytes)?,
                    file.sha256,
                ])?;
                next_index = next_index
                    .checked_add(1)
                    .ok_or_else(|| RegistryError::InvalidData("file count overflow".to_owned()))?;
                total_size = total_size
                    .checked_add(file.size_bytes)
                    .ok_or_else(|| RegistryError::InvalidData("export size overflow".to_owned()))?;
                previous_path = Some(file.relative_path.clone());
            }
        }
        if next_index > MAX_REMOTE_FILES {
            return Err(RegistryError::InvalidData(
                "export exceeds the 100000 file limit".to_owned(),
            ));
        }
        transaction.execute(
            "UPDATE export_sessions
             SET progress_files = ?1, progress_bytes = ?2, updated_at = ?3
             WHERE export_id = ?4 AND state = 'preparing'
               AND preparation_generation = ?5",
            params![
                to_required_i64(next_index)?,
                to_required_i64(total_size)?,
                changed_at,
                export_id.as_str(),
                to_required_i64(expected_generation)?,
            ],
        )?;
        let result = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData("updated export is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(result)
    }

    /// Independently validates the complete hashed index, creates bounded page
    /// metadata, and atomically publishes the export as ready.
    ///
    /// # Errors
    ///
    /// Returns an error for incomplete aggregates, digest mismatch, an oversized
    /// page item, or stale preparation state.
    #[allow(clippy::too_many_lines)]
    pub fn seal_export(
        &mut self,
        export_id: &ExportId,
        expected_generation: u64,
        expected_digest: Option<&ContentDigest>,
        lease_expires_at: &str,
        changed_at: &str,
    ) -> Result<ExportRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let export = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("export {export_id} was not found"))
        })?;
        if export.state != ExportState::Preparing
            || export.preparation_generation != expected_generation
        {
            return Err(RegistryError::InvalidData(
                "export preparation state changed concurrently".to_owned(),
            ));
        }
        let mut builder = ContentDigestBuilder::new();
        {
            let mut statement = transaction.prepare(
                "SELECT file_index, relative_path, size_bytes, sha256
                 FROM export_files WHERE export_id = ?1 ORDER BY file_index ASC",
            )?;
            let mut rows = statement.query([export_id.as_str()])?;
            while let Some(row) = rows.next()? {
                let file = row_to_export_file(row)?;
                builder
                    .push(&file)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
            }
        }
        let total_files = builder.file_count();
        let total_size = builder.total_size_bytes();
        if !(1..=MAX_REMOTE_FILES).contains(&total_files)
            || total_files != export.progress_files
            || total_size != export.progress_bytes
        {
            return Err(RegistryError::InvalidData(
                "export hash progress does not match its complete file index".to_owned(),
            ));
        }
        let content_digest = builder
            .finish(total_files, total_size, None)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if expected_digest.is_some_and(|expected| expected != &content_digest) {
            return Err(RegistryError::LocalContentChanged(export.source_model_id));
        }
        transaction.execute(
            "DELETE FROM export_manifest_pages WHERE export_id = ?1",
            [export_id.as_str()],
        )?;

        let mut next_index = 0_u64;
        let mut page_index = 0_u32;
        while next_index < total_files {
            let candidates = query_export_file_batch(
                &transaction,
                export_id,
                next_index,
                MAX_REMOTE_PAGE_ITEMS,
            )?;
            if candidates.is_empty() {
                return Err(RegistryError::InvalidData(
                    "export file index ended before the declared total".to_owned(),
                ));
            }
            let item_count = fitting_export_page_prefix(
                export_id,
                page_index,
                total_files,
                total_size,
                &content_digest,
                &candidates,
            )?;
            if item_count == 0 {
                return Err(RegistryError::InvalidData(
                    "one export manifest item exceeds the 256 KiB page limit".to_owned(),
                ));
            }
            let items = candidates.into_iter().take(item_count).collect::<Vec<_>>();
            let final_page = items
                .last()
                .is_some_and(|item| item.file_index + 1 == total_files);
            let digest = page_digest(
                export_id.as_str(),
                page_index,
                final_page,
                total_files,
                total_size,
                &content_digest,
                &items,
            )
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
            let page = RemoteManifestPage {
                schema_version: "1".to_owned(),
                operation_id: export_id.to_string(),
                page_index,
                final_page,
                total_files,
                total_size_bytes: total_size,
                content_digest: content_digest.clone(),
                page_digest: digest,
                items,
            };
            page.validate()
                .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
            transaction.execute(
                "INSERT INTO export_manifest_pages (
                    export_id, page_index, page_digest, final_page, item_count
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    export_id.as_str(),
                    i64::from(page_index),
                    page.page_digest,
                    page.final_page,
                    i64::try_from(page.items.len())
                        .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                ],
            )?;
            next_index = page
                .items
                .last()
                .ok_or_else(|| {
                    RegistryError::InvalidData("export manifest page is empty".to_owned())
                })?
                .file_index
                + 1;
            page_index = page_index
                .checked_add(1)
                .ok_or_else(|| RegistryError::InvalidData("page index overflow".to_owned()))?;
        }
        let changed = transaction.execute(
            "UPDATE export_sessions
             SET state = 'ready', content_digest = ?1, file_count = ?2,
                 size_bytes = ?3, progress_files = ?2, progress_bytes = ?3,
                 lease_expires_at = ?4, error_code = NULL, error_message = NULL,
                 updated_at = ?5
             WHERE export_id = ?6 AND state = 'preparing'
               AND preparation_generation = ?7",
            params![
                content_digest.as_str(),
                to_required_i64(total_files)?,
                to_required_i64(total_size)?,
                lease_expires_at,
                changed_at,
                export_id.as_str(),
                to_required_i64(expected_generation)?,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "export preparation state changed concurrently".to_owned(),
            ));
        }
        let ready = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData("sealed export is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(ready)
    }

    /// Marks one preparing export failed without discarding its durable record.
    ///
    /// # Errors
    ///
    /// Returns an error when the update cannot be persisted.
    pub fn fail_export(
        &mut self,
        export_id: &ExportId,
        error_code: ErrorCode,
        message: &str,
        changed_at: &str,
    ) -> Result<ExportRecord, RegistryError> {
        if message.is_empty() {
            return Err(RegistryError::InvalidData(
                "failed export requires an error message".to_owned(),
            ));
        }
        self.connection.execute(
            "UPDATE export_sessions
             SET state = 'failed', error_code = ?1, error_message = ?2, updated_at = ?3
             WHERE export_id = ?4 AND state = 'preparing'",
            params![error_code.as_str(), message, changed_at, export_id.as_str()],
        )?;
        export_by_id(&self.connection, export_id)?
            .ok_or_else(|| RegistryError::InvalidData(format!("export {export_id} was not found")))
    }

    /// Extends the sliding lease of an active export.
    ///
    /// # Errors
    ///
    /// Returns an error when the export is absent, released, or failed.
    pub fn renew_export_lease(
        &mut self,
        export_id: &ExportId,
        owner: &NodeId,
        lease_expires_at: &str,
        changed_at: &str,
    ) -> Result<ExportRecord, RegistryError> {
        let changed = self.connection.execute(
            "UPDATE export_sessions SET lease_expires_at = ?1, updated_at = ?2
             WHERE export_id = ?3 AND owner_node_id = ?4
               AND state IN ('preparing', 'ready')",
            params![
                lease_expires_at,
                changed_at,
                export_id.as_str(),
                owner.as_str()
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "export lease cannot be renewed".to_owned(),
            ));
        }
        export_by_id(&self.connection, export_id)?
            .ok_or_else(|| RegistryError::InvalidData(format!("export {export_id} was not found")))
    }

    /// Releases an export idempotently while preserving its bounded status record.
    ///
    /// # Errors
    ///
    /// Returns an error when the export does not belong to the authenticated owner.
    pub fn release_export(
        &mut self,
        export_id: &ExportId,
        owner: &NodeId,
        changed_at: &str,
    ) -> Result<ExportRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let export = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("export {export_id} was not found"))
        })?;
        if &export.owner_node_id != owner {
            return Err(RegistryError::InvalidData(
                "export belongs to another client node".to_owned(),
            ));
        }
        if export.state != ExportState::Released {
            transaction.execute(
                "UPDATE export_sessions
                 SET state = 'released', error_code = NULL, error_message = NULL, updated_at = ?1
                 WHERE export_id = ?2",
                params![changed_at, export_id.as_str()],
            )?;
        }
        let released = export_by_id(&transaction, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData("released export is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(released)
    }

    /// Records that the external staging owned by a released export was deleted.
    ///
    /// # Errors
    ///
    /// Returns a state conflict unless the export is released. Repeating cleanup
    /// completion after both staging fields were cleared is idempotent.
    pub fn complete_export_staging_cleanup(
        &mut self,
        export_id: &ExportId,
        changed_at: &str,
    ) -> Result<ExportRecord, RegistryError> {
        let export = export_by_id(&self.connection, export_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("export {export_id} was not found"))
        })?;
        if export.state != ExportState::Released {
            return Err(RegistryError::InvalidData(
                "export staging cleanup requires released state".to_owned(),
            ));
        }
        if export.staging_root.is_some() || export.staging_key.is_some() {
            if export.staging_root.is_none() || export.staging_key.is_none() {
                return Err(RegistryError::InvalidData(
                    "export staging cleanup marker is incomplete".to_owned(),
                ));
            }
            self.connection.execute(
                "UPDATE export_sessions
                 SET staging_root = NULL, staging_key = NULL, updated_at = ?1
                 WHERE export_id = ?2 AND state = 'released'",
                params![changed_at, export_id.as_str()],
            )?;
        }
        export_by_id(&self.connection, export_id)?
            .ok_or_else(|| RegistryError::InvalidData(format!("export {export_id} was not found")))
    }

    /// Returns one frozen manifest page for a ready export.
    ///
    /// # Errors
    ///
    /// Returns an error for a missing page or inconsistent persisted metadata.
    pub fn export_manifest_page(
        &self,
        export_id: &ExportId,
        owner: &NodeId,
        page_index: u32,
    ) -> Result<Option<RemoteManifestPage>, RegistryError> {
        let Some(export) = self.export_for_owner(export_id, owner)? else {
            return Ok(None);
        };
        if export.state != ExportState::Ready {
            return Ok(None);
        }
        let metadata = self
            .connection
            .query_row(
                "SELECT page_digest, final_page, item_count,
                        coalesce((SELECT sum(previous.item_count)
                                  FROM export_manifest_pages previous
                                  WHERE previous.export_id = page.export_id
                                    AND previous.page_index < page.page_index), 0)
                 FROM export_manifest_pages page
                 WHERE export_id = ?1 AND page_index = ?2",
                params![export_id.as_str(), i64::from(page_index)],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .optional()?;
        let Some((page_digest, final_page, item_count, start_index)) = metadata else {
            return Ok(None);
        };
        let item_count = usize::try_from(item_count)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let start_index = u64::try_from(start_index)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let items = query_export_file_batch(&self.connection, export_id, start_index, item_count)?;
        let total_files = export.file_count.ok_or_else(|| {
            RegistryError::InvalidData("ready export is missing its file count".to_owned())
        })?;
        let total_size_bytes = export.size_bytes.ok_or_else(|| {
            RegistryError::InvalidData("ready export is missing its size".to_owned())
        })?;
        let content_digest = export.content_digest.ok_or_else(|| {
            RegistryError::InvalidData("ready export is missing its content digest".to_owned())
        })?;
        let page = RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: export_id.to_string(),
            page_index,
            final_page,
            total_files,
            total_size_bytes,
            content_digest,
            page_digest,
            items,
        };
        page.validate()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        Ok(Some(page))
    }

    /// Returns one indexed immutable file from a ready export.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted file metadata is invalid.
    pub fn export_file(
        &self,
        export_id: &ExportId,
        owner: &NodeId,
        file_index: u64,
    ) -> Result<Option<RemoteManifestFile>, RegistryError> {
        let Some(export) = self.export_for_owner(export_id, owner)? else {
            return Ok(None);
        };
        if export.state != ExportState::Ready {
            return Ok(None);
        }
        self.connection
            .query_row(
                "SELECT file_index, relative_path, size_bytes, sha256
                 FROM export_files WHERE export_id = ?1 AND file_index = ?2",
                params![export_id.as_str(), to_required_i64(file_index)?],
                row_to_export_file,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Creates the durable upload placeholder before any manifest or file body is accepted.
    ///
    /// Repeating the same owner/idempotency tuple returns the original transfer. Every
    /// immutable declaration must still match so a lost response cannot retarget an operation.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid declarations, operation limits, idempotency conflicts, or
    /// Registry failures.
    pub fn create_or_get_transfer(
        &mut self,
        request: &CreateTransfer,
    ) -> Result<(TransferRecord, bool), RegistryError> {
        self.create_or_get_transfer_with_capacity(request, |_| Ok(()))
    }

    /// Creates an operation with capacity inspection and reservation in the same transaction.
    /// The inspector receives all durable claims, including the proposed operation.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid input, resource limits, or an inspector rejection.
    #[allow(clippy::too_many_lines)]
    pub fn create_or_get_transfer_with_capacity(
        &mut self,
        request: &CreateTransfer,
        inspect_capacity: impl FnOnce(&[StagingReservation]) -> Result<(), RegistryError>,
    ) -> Result<(TransferRecord, bool), RegistryError> {
        validate_create_transfer(request)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = transfer_by_owner_key(
            &transaction,
            &request.owner_node_id,
            &request.idempotency_key,
        )? {
            if existing.operation_id != request.operation_id
                || existing.display_name != request.name.display()
                || existing.normalized_name != request.name.normalized()
                || existing.content_digest != request.content_digest
                || existing.total_files != request.total_files
                || existing.total_size_bytes != request.total_size_bytes
                || existing.canonical_storage_root != request.canonical_storage_root
                || existing.reserved_payload_bytes != request.reserved_payload_bytes
                || existing.reserved_metadata_bytes != request.reserved_metadata_bytes
            {
                return Err(RegistryError::InvalidData(
                    "transfer idempotency key is bound to different immutable parameters"
                        .to_owned(),
                ));
            }
            transaction.commit()?;
            return Ok((existing, false));
        }
        if transfer_by_operation(&transaction, &request.operation_id)?.is_some() {
            return Err(RegistryError::InvalidData(
                "transfer operation ID is already bound to another idempotency key".to_owned(),
            ));
        }
        if request.total_size_bytes > REMOTE_STAGING_OPERATION_BYTES {
            return Err(RegistryError::StorageLimit {
                resource: "payload",
                required: request.total_size_bytes,
                available: REMOTE_STAGING_OPERATION_BYTES,
            });
        }
        let home_operations: i64 = transaction.query_row(
            "SELECT
                 (SELECT count(*) FROM export_sessions WHERE state <> 'released') +
                 (SELECT count(*) FROM transfer_sessions
                  WHERE lifecycle_state NOT IN ('completed', 'expired'))",
            [],
            |row| row.get(0),
        )?;
        let peer_operations: i64 = transaction.query_row(
            "SELECT
                 (SELECT count(*) FROM export_sessions
                  WHERE owner_node_id = ?1 AND state <> 'released') +
                 (SELECT count(*) FROM transfer_sessions
                  WHERE owner_node_id = ?1
                    AND lifecycle_state NOT IN ('completed', 'expired'))",
            [request.owner_node_id.as_str()],
            |row| row.get(0),
        )?;
        if home_operations >= 128 || peer_operations >= 16 {
            return Err(RegistryError::InvalidData(
                "unfinished remote operation limit reached".to_owned(),
            ));
        }
        transaction.execute(
            "INSERT INTO transfer_sessions (
                transfer_id, operation_id, owner_node_id, bound_session_id,
                idempotency_key, display_name, normalized_name, content_digest,
                total_files, total_size_bytes, canonical_storage_root,
                lifecycle_state, reserved_payload_bytes, reserved_metadata_bytes,
                expires_at, created_at, updated_at
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11,
                'awaiting_manifest', ?12, ?13, ?14, ?15, ?15
             )",
            params![
                request.transfer_id.as_str(),
                request.operation_id.as_str(),
                request.owner_node_id.as_str(),
                request.bound_session_id,
                request.idempotency_key,
                request.name.display(),
                request.name.normalized(),
                request.content_digest.as_str(),
                to_required_i64(request.total_files)?,
                to_required_i64(request.total_size_bytes)?,
                request.canonical_storage_root.as_str(),
                to_required_i64(request.reserved_payload_bytes)?,
                to_required_i64(request.reserved_metadata_bytes)?,
                request.expires_at,
                request.created_at,
            ],
        )?;
        let created = transfer_by_id(&transaction, &request.transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("created transfer is not readable".to_owned())
        })?;
        let reservations = staging_reservations(&transaction)?;
        validate_staging_budget(&reservations)?;
        inspect_capacity(&reservations)?;
        transaction.commit()?;
        Ok((created, true))
    }

    /// Returns a transfer by ID without applying authorization policy.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted transfer data is malformed.
    pub fn transfer(
        &self,
        transfer_id: &TransferId,
    ) -> Result<Option<TransferRecord>, RegistryError> {
        transfer_by_id(&self.connection, transfer_id)
    }

    /// Returns a transfer by its globally unique operation ID.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted transfer data is malformed.
    pub fn transfer_for_operation(
        &self,
        operation_id: &OperationId,
    ) -> Result<Option<TransferRecord>, RegistryError> {
        transfer_by_operation(&self.connection, operation_id)
    }

    /// Returns a bounded keyset page of durable offsets.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid limit, unknown transfer, or malformed row.
    pub fn transfer_offset_page(
        &self,
        transfer_id: &TransferId,
        after_file_index: Option<u64>,
        limit: usize,
    ) -> Result<TransferOffsetPage, RegistryError> {
        if !(1..=MAX_REMOTE_PAGE_ITEMS).contains(&limit) {
            return Err(RegistryError::InvalidData(
                "transfer offset page limit must be between 1 and 256".to_owned(),
            ));
        }
        if transfer_by_id(&self.connection, transfer_id)?.is_none() {
            return Err(RegistryError::InvalidData(format!(
                "transfer {transfer_id} was not found"
            )));
        }
        let after = after_file_index
            .map(to_required_i64)
            .transpose()?
            .unwrap_or(-1);
        let mut statement = self.connection.prepare(
            "SELECT * FROM transfer_files
             WHERE transfer_id = ?1 AND file_index > ?2
             ORDER BY file_index ASC LIMIT ?3",
        )?;
        let rows = statement.query_map(
            params![
                transfer_id.as_str(),
                after,
                to_query_limit(limit.saturating_add(1))?
            ],
            row_to_transfer_file,
        )?;
        let mut items = rows.collect::<Result<Vec<_>, _>>()?;
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok(TransferOffsetPage { items, has_more })
    }

    /// Appends or replays one manifest page and creates the receive task exactly once when the
    /// final page closes the declared manifest.
    ///
    /// # Errors
    ///
    /// Returns an error for ownership/session mismatches, page gaps or changes, invalid
    /// aggregates, identity conflicts, or Registry failures.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub fn append_transfer_manifest_page(
        &mut self,
        transfer_id: &TransferId,
        owner: &NodeId,
        bound_session_id: &str,
        page: &RemoteManifestPage,
        receive_input: &ModelshipReceiveInput,
        changed_at: &str,
    ) -> Result<TransferManifestAppend, RegistryError> {
        page.validate()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        validate_transfer_owner(&transfer, owner, bound_session_id)?;
        if page.operation_id != transfer.transfer_id.to_string()
            || page.total_files != transfer.total_files
            || page.total_size_bytes != transfer.total_size_bytes
            || page.content_digest != transfer.content_digest
            || receive_input.transfer_id != *transfer_id
            || receive_input.operation_id != transfer.operation_id
            || receive_input.remote_peer_id != transfer.owner_node_id
            || receive_input.name.normalized() != transfer.normalized_name
            || receive_input.content_digest != transfer.content_digest
            || receive_input.storage_root != transfer.canonical_storage_root
            || receive_input.staging_key.is_empty()
            || receive_input.staging_key.contains('/')
            || receive_input
                .source_endpoint
                .as_deref()
                .is_some_and(str::is_empty)
            || receive_input.source_ip.is_empty()
        {
            return Err(RegistryError::InvalidData(
                "transfer manifest differs from its immutable declaration".to_owned(),
            ));
        }
        if let Some((page_digest, final_page, item_count)) = transaction
            .query_row(
                "SELECT page_digest, final_page, item_count
                 FROM transfer_manifest_pages
                 WHERE transfer_id = ?1 AND page_index = ?2",
                params![transfer_id.as_str(), i64::from(page.page_index)],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?
        {
            if page_digest != page.page_digest
                || final_page != page.final_page
                || usize::try_from(item_count).ok() != Some(page.items.len())
            {
                return Err(RegistryError::InvalidData(
                    "replayed transfer manifest page changed".to_owned(),
                ));
            }
            let persisted = query_transfer_file_batch(
                &transaction,
                transfer_id,
                page.items.first().map_or(0, |item| item.file_index),
                page.items.len(),
            )?;
            if persisted.len() != page.items.len()
                || persisted
                    .iter()
                    .zip(&page.items)
                    .any(|(stored, requested)| {
                        stored.file_index != requested.file_index
                            || stored.relative_path != requested.relative_path
                            || stored.size_bytes != requested.size_bytes
                            || stored.sha256 != requested.sha256
                    })
            {
                return Err(RegistryError::InvalidData(
                    "replayed transfer manifest page differs from its file index".to_owned(),
                ));
            }
            transaction.commit()?;
            return Ok(TransferManifestAppend {
                transfer,
                replayed: true,
                receive_task_created: false,
            });
        }
        if transfer.lifecycle_state != TransferLifecycleState::AwaitingManifest
            || u64::from(page.page_index) != transfer.manifest_pages_received
        {
            return Err(RegistryError::InvalidData(
                "transfer manifest pages must be appended in order before receiving starts"
                    .to_owned(),
            ));
        }
        let (file_count, size_bytes, previous_path) =
            transfer_file_aggregate(&transaction, transfer_id)?;
        if page.items.first().map(|item| item.file_index) != Some(file_count)
            || previous_path.as_deref().is_some_and(|path| {
                page.items
                    .first()
                    .is_some_and(|item| path.as_bytes() >= item.relative_path.as_bytes())
            })
        {
            return Err(RegistryError::InvalidData(
                "transfer manifest page does not continue the persisted index".to_owned(),
            ));
        }
        let page_size = page.items.iter().try_fold(0_u64, |total, item| {
            total
                .checked_add(item.size_bytes)
                .ok_or_else(|| RegistryError::InvalidData("manifest size overflow".to_owned()))
        })?;
        if size_bytes
            .checked_add(page_size)
            .is_none_or(|total| total > transfer.total_size_bytes)
        {
            return Err(RegistryError::InvalidData(
                "transfer manifest exceeds its declared byte size".to_owned(),
            ));
        }
        for item in &page.items {
            transaction.execute(
                "INSERT INTO transfer_files (
                    transfer_id, file_index, relative_path, size_bytes, sha256,
                    durable_offset, completed
                 ) VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6)",
                params![
                    transfer_id.as_str(),
                    to_required_i64(item.file_index)?,
                    item.relative_path,
                    to_required_i64(item.size_bytes)?,
                    item.sha256,
                    item.size_bytes == 0,
                ],
            )?;
        }
        transaction.execute(
            "INSERT INTO transfer_manifest_pages (
                transfer_id, page_index, page_digest, final_page, item_count
             ) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                transfer_id.as_str(),
                i64::from(page.page_index),
                page.page_digest,
                page.final_page,
                i64::try_from(page.items.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
            ],
        )?;
        transaction.execute(
            "UPDATE transfer_sessions
             SET manifest_pages_received = manifest_pages_received + 1, updated_at = ?1
             WHERE transfer_id = ?2 AND lifecycle_state = 'awaiting_manifest'",
            params![changed_at, transfer_id.as_str()],
        )?;

        let mut receive_task_created = false;
        if page.final_page {
            let (final_count, final_size, _) = transfer_file_aggregate(&transaction, transfer_id)?;
            if final_count != transfer.total_files || final_size != transfer.total_size_bytes {
                return Err(RegistryError::InvalidData(
                    "final transfer manifest does not match its declared aggregates".to_owned(),
                ));
            }
            validate_transfer_manifest_digest(&transaction, &transfer)?;
            let final_path = CanonicalPath::new(
                transfer
                    .canonical_storage_root
                    .as_path()
                    .join("local")
                    .join(transfer.content_digest.as_str()),
            )
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
            let identity = ModelIdentity::modelship(
                transfer.owner_node_id.clone(),
                receive_input.name.clone(),
                transfer.content_digest.clone(),
                transfer.canonical_storage_root.clone(),
            );
            let existing = find_model_by_identity(&transaction, &identity)?;
            let model_id = if let Some(existing) = existing {
                if !matches!(existing.state, ModelState::Ready | ModelState::Failed)
                    || existing.superseded_at.is_some()
                {
                    return Err(RegistryError::IdentityConflict(existing.model_id));
                }
                existing.model_id
            } else {
                let model_id = ModelId::new();
                insert_modelship_model(
                    &transaction,
                    &model_id,
                    &identity,
                    &final_path,
                    &receive_input.source_ip,
                    receive_input.source_endpoint.as_deref(),
                    receive_input.remote_origin.as_ref(),
                    changed_at,
                )?;
                model_id
            };
            if let Some(object) = local_managed_object(
                &transaction,
                &transfer.canonical_storage_root,
                &transfer.content_digest,
            )? {
                if object.final_path != final_path
                    || !transfer_manifest_matches_model(
                        &transaction,
                        transfer_id,
                        &object.manifest_model_id,
                    )?
                {
                    return Err(RegistryError::InvalidData(
                        "existing managed object conflicts with the transfer manifest".to_owned(),
                    ));
                }
                transaction.execute(
                    "UPDATE transfer_files
                     SET durable_offset = size_bytes, completed = 1
                     WHERE transfer_id = ?1",
                    [transfer_id.as_str()],
                )?;
            }
            let receive_task_id = TaskId::new();
            let (durable_bytes, completed_files) = transfer_progress(&transaction, transfer_id)?;
            transaction.execute(
                "INSERT INTO tasks (
                    task_id, kind, model_id, parent_task_id, import_ownership,
                    remote_peer_id, operation_id, remote_commit_status,
                    progress_phase, status, state_version,
                    bytes_total, bytes_completed, files_total, files_completed,
                    created_at, updated_at, started_at, heartbeat_at
                 ) VALUES (
                    ?1, 'receive', ?2, NULL, NULL, ?3, ?4, 'not_started',
                    'receiving', 'receiving', 1, ?5, ?6, ?7, ?8, ?9, ?9, ?9, ?9
                 )",
                params![
                    receive_task_id.as_str(),
                    model_id.as_str(),
                    transfer.owner_node_id.as_str(),
                    transfer.operation_id.as_str(),
                    to_required_i64(transfer.total_size_bytes)?,
                    durable_bytes,
                    to_required_i64(transfer.total_files)?,
                    completed_files,
                    changed_at,
                ],
            )?;
            let task = NewTask {
                task_id: receive_task_id.clone(),
                kind: TaskKind::Receive,
                model_id: Some(model_id.clone()),
                parent_task_id: None,
                import_ownership: None,
                created_at: changed_at.to_owned(),
            };
            insert_task_input(
                &transaction,
                &task,
                &TaskInput::ModelshipReceive(Box::new(receive_input.clone())),
            )?;
            transaction.execute(
                "INSERT INTO task_files (
                    task_id, relative_path, size_bytes, checksum_kind, checksum_value,
                    source_etag, status, bytes_completed
                 )
                 SELECT ?1, relative_path, size_bytes, 'sha256', sha256,
                        char(34) || 'sha256:' || sha256 || char(34),
                        CASE WHEN completed = 1 THEN 'completed' ELSE 'receiving' END,
                        durable_offset
                 FROM transfer_files WHERE transfer_id = ?2 ORDER BY file_index ASC",
                params![receive_task_id.as_str(), transfer_id.as_str()],
            )?;
            transaction.execute(
                "UPDATE models
                 SET state = CASE WHEN state = 'failed' THEN 'pending' ELSE state END,
                     latest_task_id = ?1, removed_at = NULL, updated_at = ?2,
                     state_version = state_version + 1
                 WHERE model_id = ?3",
                params![receive_task_id.as_str(), changed_at, model_id.as_str()],
            )?;
            transaction.execute(
                "UPDATE transfer_sessions
                 SET lifecycle_state = 'active', current_receive_task_id = ?1,
                     updated_at = ?2
                 WHERE transfer_id = ?3 AND lifecycle_state = 'awaiting_manifest'",
                params![receive_task_id.as_str(), changed_at, transfer_id.as_str()],
            )?;
            insert_event(
                &transaction,
                &receive_task_id,
                0,
                "task_created",
                "{\"status\":\"queued\"}",
                changed_at,
            )?;
            insert_event(
                &transaction,
                &receive_task_id,
                1,
                "task_transitioned",
                "{\"from\":\"queued\",\"to\":\"receiving\"}",
                changed_at,
            )?;
            receive_task_created = true;
        }
        let updated = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("updated transfer is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(TransferManifestAppend {
            transfer: updated,
            replayed: false,
            receive_task_created,
        })
    }

    /// Returns one transfer file after checking the authenticated owner and bound session.
    ///
    /// # Errors
    ///
    /// Returns an error for a missing transfer, ownership mismatch, or malformed file row.
    pub fn transfer_file_for_upload(
        &self,
        transfer_id: &TransferId,
        owner: &NodeId,
        bound_session_id: &str,
        file_index: u64,
    ) -> Result<Option<TransferFileRecord>, RegistryError> {
        let transfer = transfer_by_id(&self.connection, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        validate_transfer_owner(&transfer, owner, bound_session_id)?;
        if transfer.lifecycle_state != TransferLifecycleState::Active {
            return Err(RegistryError::InvalidData(
                "transfer is not accepting file chunks".to_owned(),
            ));
        }
        let file = transfer_file_by_index(&self.connection, transfer_id, file_index)?;
        let first_incomplete = self
            .connection
            .query_row(
                "SELECT min(file_index) FROM transfer_files
                 WHERE transfer_id = ?1 AND completed = 0",
                [transfer_id.as_str()],
                |row| row.get::<_, Option<i64>>(0),
            )?
            .map(u64::try_from)
            .transpose()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if first_incomplete.is_some_and(|first| file_index > first) {
            return Err(RegistryError::InvalidData(format!(
                "transfer offset conflict: file {first_incomplete:?} must complete before file {file_index}"
            )));
        }
        Ok(file)
    }

    /// Publishes a chunk acknowledgement only after the caller has durably written the bytes.
    /// The last acknowledged chunk is replayable without advancing the offset a second time.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale offset, changed replay, invalid chunk declaration, or task
    /// state conflict.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub fn acknowledge_transfer_chunk(
        &mut self,
        transfer_id: &TransferId,
        owner: &NodeId,
        bound_session_id: &str,
        file_index: u64,
        offset: u64,
        length: u64,
        chunk_sha256: &str,
        changed_at: &str,
    ) -> Result<TransferChunkAck, RegistryError> {
        if !(1..=8 * 1024 * 1024).contains(&length)
            || chunk_sha256.len() != 64
            || !chunk_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
            || changed_at.is_empty()
        {
            return Err(RegistryError::InvalidData(
                "invalid transfer chunk acknowledgement".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        validate_transfer_owner(&transfer, owner, bound_session_id)?;
        if transfer.lifecycle_state != TransferLifecycleState::Active {
            return Err(RegistryError::InvalidData(
                "transfer is not accepting file chunks".to_owned(),
            ));
        }
        let file =
            transfer_file_by_index(&transaction, transfer_id, file_index)?.ok_or_else(|| {
                RegistryError::InvalidData(format!(
                    "transfer {transfer_id} has no file index {file_index}"
                ))
            })?;
        let earlier_incomplete: i64 = transaction.query_row(
            "SELECT count(*) FROM transfer_files
             WHERE transfer_id = ?1 AND file_index < ?2 AND completed = 0",
            params![transfer_id.as_str(), to_required_i64(file_index)?],
            |row| row.get(0),
        )?;
        if earlier_incomplete != 0 {
            return Err(RegistryError::InvalidData(
                "transfer files must be acknowledged in index order".to_owned(),
            ));
        }
        let end = offset
            .checked_add(length)
            .ok_or_else(|| RegistryError::InvalidData("chunk offset overflow".to_owned()))?;
        let replayed = file.durable_offset == end
            && file.last_chunk_offset == Some(offset)
            && file.last_chunk_length == Some(length)
            && file.last_chunk_sha256.as_deref() == Some(chunk_sha256);
        if replayed {
            transaction.commit()?;
            return Ok(TransferChunkAck {
                file,
                replayed: true,
            });
        }
        if file.durable_offset != offset || end > file.size_bytes || file.completed {
            return Err(RegistryError::InvalidData(format!(
                "transfer offset conflict: durable_offset={}",
                file.durable_offset
            )));
        }
        let completed = end == file.size_bytes;
        let changed = transaction.execute(
            "UPDATE transfer_files
             SET durable_offset = ?1, last_chunk_offset = ?2,
                 last_chunk_length = ?3, last_chunk_sha256 = ?4, completed = ?5
             WHERE transfer_id = ?6 AND file_index = ?7 AND durable_offset = ?8
               AND completed = 0",
            params![
                to_required_i64(end)?,
                to_required_i64(offset)?,
                to_required_i64(length)?,
                chunk_sha256,
                completed,
                transfer_id.as_str(),
                to_required_i64(file_index)?,
                to_required_i64(offset)?,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "transfer offset changed concurrently".to_owned(),
            ));
        }
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("active transfer has no receive task".to_owned())
        })?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Receive || task.status != TaskStatus::Receiving {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE task_files
             SET status = CASE WHEN ?1 THEN 'completed' ELSE 'receiving' END,
                 bytes_completed = ?2
             WHERE task_id = ?3 AND relative_path = ?4",
            params![
                completed,
                to_required_i64(end)?,
                task_id.as_str(),
                file.relative_path
            ],
        )?;
        let (bytes_completed, files_completed) = transfer_progress(&transaction, transfer_id)?;
        let next_version = task.state_version + 1;
        let task_changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = CASE WHEN ?4 THEN NULL ELSE ?5 END,
                 progress_phase = 'receiving', updated_at = ?6, heartbeat_at = ?6
             WHERE task_id = ?7 AND kind = 'receive' AND status = 'receiving'
               AND state_version = ?8",
            params![
                next_version,
                bytes_completed,
                files_completed,
                completed,
                file.relative_path,
                changed_at,
                task_id.as_str(),
                task.state_version,
            ],
        )?;
        if task_changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE transfer_sessions SET updated_at = ?1 WHERE transfer_id = ?2",
            params![changed_at, transfer_id.as_str()],
        )?;
        let file =
            transfer_file_by_index(&transaction, transfer_id, file_index)?.ok_or_else(|| {
                RegistryError::InvalidData("acknowledged transfer file disappeared".to_owned())
            })?;
        transaction.commit()?;
        Ok(TransferChunkAck {
            file,
            replayed: false,
        })
    }

    /// Resets a corrupt receive checkpoint and every later file so sequential upload can resume.
    /// The caller must first truncate or remove the corresponding staging bytes.
    ///
    /// # Errors
    ///
    /// Returns an error unless the transfer has an active receive task in receiving state.
    pub fn reset_transfer_progress_from(
        &mut self,
        transfer_id: &TransferId,
        file_index: u64,
        changed_at: &str,
    ) -> Result<TransferRecord, RegistryError> {
        if changed_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "transfer recovery requires a timestamp".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        if transfer.lifecycle_state != TransferLifecycleState::Active {
            return Err(RegistryError::InvalidData(
                "only an active transfer can reset receive progress".to_owned(),
            ));
        }
        if transfer_file_by_index(&transaction, transfer_id, file_index)?.is_none() {
            return Err(RegistryError::InvalidData(format!(
                "transfer {transfer_id} has no file index {file_index}"
            )));
        }
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("active transfer has no receive task".to_owned())
        })?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Receive || task.status != TaskStatus::Receiving {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE transfer_files
             SET durable_offset = 0, last_chunk_offset = NULL,
                 last_chunk_length = NULL, last_chunk_sha256 = NULL,
                 completed = CASE WHEN size_bytes = 0 THEN 1 ELSE 0 END
             WHERE transfer_id = ?1 AND file_index >= ?2",
            params![transfer_id.as_str(), to_required_i64(file_index)?],
        )?;
        transaction.execute(
            "UPDATE task_files
             SET status = CASE WHEN size_bytes = 0 THEN 'completed' ELSE 'receiving' END,
                 bytes_completed = 0
             WHERE task_id = ?1 AND relative_path IN (
                 SELECT relative_path FROM transfer_files
                 WHERE transfer_id = ?2 AND file_index >= ?3
             )",
            params![
                task_id.as_str(),
                transfer_id.as_str(),
                to_required_i64(file_index)?
            ],
        )?;
        let (bytes_completed, files_completed) = transfer_progress(&transaction, transfer_id)?;
        let next_version = task.state_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = NULL, progress_phase = 'receiving',
                 updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND kind = 'receive' AND status = 'receiving'
               AND state_version = ?6",
            params![
                next_version,
                bytes_completed,
                files_completed,
                changed_at,
                task_id.as_str(),
                task.state_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "transfer_progress_repaired",
            &json!({"from_file_index": file_index}).to_string(),
            changed_at,
        )?;
        transaction.execute(
            "UPDATE transfer_sessions SET updated_at = ?1 WHERE transfer_id = ?2",
            params![changed_at, transfer_id.as_str()],
        )?;
        let result = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("repaired transfer is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(result)
    }

    /// Linearizes the commit decision with cancel/reclaim and advances the receive task to
    /// verification. Repeating the decision is idempotent.
    ///
    /// # Errors
    ///
    /// Returns an error unless every file is durable and the receive task is current.
    pub fn decide_transfer_commit(
        &mut self,
        transfer_id: &TransferId,
        owner: &NodeId,
        bound_session_id: &str,
        decided_at: &str,
    ) -> Result<TransferRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        validate_transfer_owner(&transfer, owner, bound_session_id)?;
        if matches!(
            transfer.lifecycle_state,
            TransferLifecycleState::CommitDecided | TransferLifecycleState::Completed
        ) {
            transaction.commit()?;
            return Ok(transfer);
        }
        if transfer.lifecycle_state != TransferLifecycleState::Active {
            return Err(RegistryError::InvalidData(
                "only an active transfer can decide commit".to_owned(),
            ));
        }
        let (count, size, incomplete) = transfer_completion_aggregate(&transaction, transfer_id)?;
        if count != transfer.total_files || size != transfer.total_size_bytes || incomplete != 0 {
            return Err(RegistryError::InvalidData(
                "transfer commit requires every declared byte to be durable".to_owned(),
            ));
        }
        validate_transfer_manifest_digest(&transaction, &transfer)?;
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("active transfer has no receive task".to_owned())
        })?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Receive || task.status != TaskStatus::Receiving {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        validate_task_manifest_digest(
            &transaction,
            task_id,
            transfer.total_files,
            transfer.total_size_bytes,
            &transfer.content_digest,
        )?;
        let next_version = task.state_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'verifying', state_version = ?1,
                 remote_commit_status = 'pending', progress_phase = 'verifying',
                 current_file = NULL, updated_at = ?2, heartbeat_at = ?2
             WHERE task_id = ?3 AND kind = 'receive' AND status = 'receiving'
               AND state_version = ?4",
            params![
                next_version,
                decided_at,
                task_id.as_str(),
                task.state_version
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_transitioned",
            "{\"from\":\"receiving\",\"to\":\"verifying\"}",
            decided_at,
        )?;
        transaction.execute(
            "UPDATE transfer_sessions
             SET lifecycle_state = 'commit_decided', commit_decided_at = ?1,
                 error_code = NULL, error_message = NULL, updated_at = ?1
             WHERE transfer_id = ?2 AND lifecycle_state = 'active'",
            params![decided_at, transfer_id.as_str()],
        )?;
        let result = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("commit-decided transfer is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(result)
    }

    /// Atomically records the published managed object, completes the receive task, and stores
    /// the immutable receipt used to reconcile a lost commit response.
    ///
    /// # Errors
    ///
    /// Returns an error for an incomplete manifest, stale task, identity conflict, or Registry
    /// failure.
    #[allow(clippy::too_many_lines)]
    pub fn complete_transfer_commit(
        &mut self,
        transfer_id: &TransferId,
        committed_at: &str,
    ) -> Result<TransferReceipt, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        if transfer.lifecycle_state == TransferLifecycleState::Completed {
            let receipt = transfer_receipt_from_record(&transfer)?;
            transaction.commit()?;
            return Ok(receipt);
        }
        if transfer.lifecycle_state != TransferLifecycleState::CommitDecided {
            return Err(RegistryError::InvalidData(
                "transfer commit has not been decided".to_owned(),
            ));
        }
        validate_transfer_manifest_digest(&transaction, &transfer)?;
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("commit-decided transfer has no receive task".to_owned())
        })?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Receive || task.status != TaskStatus::Verifying {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        validate_task_manifest_digest(
            &transaction,
            task_id,
            transfer.total_files,
            transfer.total_size_bytes,
            &transfer.content_digest,
        )?;
        let TaskInput::ModelshipReceive(details) = task_input_by_id(&transaction, task_id)? else {
            return Err(RegistryError::InvalidData(
                "receive task lost its immutable input".to_owned(),
            ));
        };
        let model_id = task.model_id.clone().ok_or_else(|| {
            RegistryError::InvalidData("receive task lost its model binding".to_owned())
        })?;
        let model = model_by_id(&transaction, &model_id)?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
        let expected_identity = ModelIdentity::modelship(
            details.remote_peer_id.clone(),
            details.name.clone(),
            details.content_digest.clone(),
            details.storage_root.clone(),
        );
        if find_model_by_identity(&transaction, &expected_identity)?
            .is_none_or(|expected| expected.model_id != model_id)
            || model.final_path.as_path()
                != details
                    .storage_root
                    .as_path()
                    .join("local")
                    .join(details.content_digest.as_str())
        {
            return Err(RegistryError::IdentityConflict(model_id));
        }
        let (file_count, size_bytes, incomplete) =
            task_completion_aggregate(&transaction, task_id)?;
        if file_count != transfer.total_files
            || size_bytes != transfer.total_size_bytes
            || incomplete != 0
        {
            return Err(RegistryError::InvalidData(
                "receive task manifest is not fully verified".to_owned(),
            ));
        }
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [model_id.as_str()],
        )?;
        transaction.execute(
            "INSERT INTO model_files (
                model_id, relative_path, size_bytes, checksum_kind,
                checksum_value, source_etag
             )
             SELECT ?1, relative_path, size_bytes, 'sha256', sha256,
                    char(34) || 'sha256:' || sha256 || char(34)
             FROM transfer_files WHERE transfer_id = ?2 ORDER BY relative_path ASC",
            params![model_id.as_str(), transfer_id.as_str()],
        )?;
        if let Some(object) = local_managed_object(
            &transaction,
            &transfer.canonical_storage_root,
            &transfer.content_digest,
        )? {
            if object.final_path != model.final_path
                || !model_manifests_equal(&transaction, &model_id, &object.manifest_model_id)?
            {
                return Err(RegistryError::InvalidData(
                    "managed object conflicts with the received manifest".to_owned(),
                ));
            }
        } else {
            transaction.execute(
                "INSERT INTO local_managed_objects (
                    canonical_storage_root, content_digest, final_path,
                    manifest_model_id, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    transfer.canonical_storage_root.as_str(),
                    transfer.content_digest.as_str(),
                    model.final_path.as_str(),
                    model_id.as_str(),
                    committed_at,
                ],
            )?;
        }
        let next_version = task.state_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'completed', state_version = ?1,
                 remote_commit_status = 'completed', progress_phase = 'completed',
                 bytes_completed = ?2, files_completed = ?3, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?4, finished_at = ?4, heartbeat_at = NULL
             WHERE task_id = ?5 AND kind = 'receive' AND status = 'verifying'
               AND state_version = ?6",
            params![
                next_version,
                to_required_i64(size_bytes)?,
                to_required_i64(file_count)?,
                committed_at,
                task_id.as_str(),
                task.state_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE models
             SET state = 'ready', ready_at = coalesce(ready_at, ?1), removed_at = NULL,
                 latest_task_id = ?2, file_count = ?3, size_bytes = ?4,
                 updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?5",
            params![
                committed_at,
                task_id.as_str(),
                to_required_i64(file_count)?,
                to_required_i64(size_bytes)?,
                model_id.as_str(),
            ],
        )?;
        transaction.execute(
            "UPDATE transfer_sessions
             SET lifecycle_state = 'completed', receipt_model_id = ?1,
                 receipt_task_id = ?2, receipt_committed_at = ?3,
                 error_code = NULL, error_message = NULL, updated_at = ?3
             WHERE transfer_id = ?4 AND lifecycle_state = 'commit_decided'",
            params![
                model_id.as_str(),
                task_id.as_str(),
                committed_at,
                transfer_id.as_str(),
            ],
        )?;
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_completed",
            "{\"status\":\"completed\"}",
            committed_at,
        )?;
        let completed = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("completed transfer is not readable".to_owned())
        })?;
        let receipt = transfer_receipt_from_record(&completed)?;
        transaction.commit()?;
        Ok(receipt)
    }

    /// Cancels a transfer before its commit decision. Once commit is decided the durable truth is
    /// returned unchanged so the caller can reconcile the receipt.
    ///
    /// # Errors
    ///
    /// Returns an error for an ownership/session mismatch or a stale receive task.
    pub fn cancel_transfer(
        &mut self,
        transfer_id: &TransferId,
        owner: &NodeId,
        bound_session_id: &str,
        changed_at: &str,
    ) -> Result<TransferRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        validate_transfer_owner(&transfer, owner, bound_session_id)?;
        if matches!(
            transfer.lifecycle_state,
            TransferLifecycleState::CommitDecided
                | TransferLifecycleState::Completed
                | TransferLifecycleState::Canceled
                | TransferLifecycleState::Expired
        ) {
            transaction.commit()?;
            return Ok(transfer);
        }
        if let Some(task_id) = transfer.current_receive_task_id.as_ref() {
            let task = task_by_id(&transaction, task_id)?
                .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
            if task.status == TaskStatus::Receiving {
                let next_version = task.state_version + 1;
                transaction.execute(
                    "UPDATE tasks
                     SET status = 'canceled', state_version = ?1,
                         remote_commit_status = 'not_committed',
                         progress_phase = 'canceled', updated_at = ?2,
                         finished_at = ?2, heartbeat_at = NULL
                     WHERE task_id = ?3 AND status = 'receiving' AND state_version = ?4",
                    params![
                        next_version,
                        changed_at,
                        task_id.as_str(),
                        task.state_version
                    ],
                )?;
                insert_event(
                    &transaction,
                    task_id,
                    next_version,
                    "task_transitioned",
                    "{\"from\":\"receiving\",\"to\":\"canceled\"}",
                    changed_at,
                )?;
            } else if !task.status.is_terminal() {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
        }
        transaction.execute(
            "UPDATE transfer_sessions
             SET lifecycle_state = 'canceled', error_code = NULL,
                 error_message = NULL, updated_at = ?1
             WHERE transfer_id = ?2
               AND lifecycle_state IN ('awaiting_manifest', 'active')",
            params![changed_at, transfer_id.as_str()],
        )?;
        let result = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("canceled transfer is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(result)
    }

    /// Rebinds an unfinished transfer to a new authenticated session belonging to the same node.
    /// A fresh reclaim resets all pre-commit offsets and creates a new receive attempt when the
    /// old attempt was terminal.
    ///
    /// # Errors
    ///
    /// Returns an error for another node, expired state, invalid session data, or Registry
    /// conflicts.
    #[allow(clippy::too_many_lines)]
    pub fn reclaim_transfer(
        &mut self,
        transfer_id: &TransferId,
        owner: &NodeId,
        new_session_id: &str,
        fresh: bool,
        changed_at: &str,
    ) -> Result<TransferReclaim, RegistryError> {
        if new_session_id.is_empty() || changed_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "transfer reclaim requires a session and timestamp".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        if &transfer.owner_node_id != owner {
            return Err(RegistryError::InvalidData(
                "transfer belongs to another client node".to_owned(),
            ));
        }
        if transfer.lifecycle_state == TransferLifecycleState::Expired {
            return Err(RegistryError::InvalidData(
                "expired transfer cannot be reclaimed".to_owned(),
            ));
        }
        if matches!(
            transfer.lifecycle_state,
            TransferLifecycleState::CommitDecided | TransferLifecycleState::Completed
        ) {
            transaction.commit()?;
            return Ok(TransferReclaim {
                transfer,
                reset_staging: false,
            });
        }
        transaction.execute(
            "UPDATE transfer_sessions
             SET bound_session_id = ?1, updated_at = ?2
             WHERE transfer_id = ?3",
            params![new_session_id, changed_at, transfer_id.as_str()],
        )?;
        if fresh || transfer.lifecycle_state == TransferLifecycleState::Canceled {
            if transfer.current_receive_task_id.is_none() {
                if fresh {
                    transaction.execute(
                        "DELETE FROM transfer_manifest_pages WHERE transfer_id = ?1",
                        [transfer_id.as_str()],
                    )?;
                    transaction.execute(
                        "DELETE FROM transfer_files WHERE transfer_id = ?1",
                        [transfer_id.as_str()],
                    )?;
                }
                transaction.execute(
                    "UPDATE transfer_sessions
                     SET manifest_pages_received = CASE WHEN ?1 THEN 0
                                                       ELSE manifest_pages_received END,
                         lifecycle_state = 'awaiting_manifest',
                         current_receive_task_id = NULL, error_code = NULL,
                         error_message = NULL, updated_at = ?2
                     WHERE transfer_id = ?3",
                    params![fresh, changed_at, transfer_id.as_str()],
                )?;
            } else {
                let old_task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
                    RegistryError::InvalidData("transfer lost its receive task".to_owned())
                })?;
                let old_task = task_by_id(&transaction, old_task_id)?
                    .ok_or_else(|| RegistryError::TaskNotFound(old_task_id.clone()))?;
                let input = task_input_by_id(&transaction, old_task_id)?;
                let TaskInput::ModelshipReceive(details) = input else {
                    return Err(RegistryError::InvalidData(
                        "receive task lost its immutable input".to_owned(),
                    ));
                };
                if old_task.status == TaskStatus::Receiving {
                    let version = old_task.state_version + 1;
                    transaction.execute(
                        "UPDATE tasks
                         SET status = 'canceled', state_version = ?1,
                             remote_commit_status = 'not_committed',
                             progress_phase = 'canceled', updated_at = ?2,
                             finished_at = ?2, heartbeat_at = NULL
                         WHERE task_id = ?3 AND status = 'receiving' AND state_version = ?4",
                        params![
                            version,
                            changed_at,
                            old_task_id.as_str(),
                            old_task.state_version
                        ],
                    )?;
                    insert_event(
                        &transaction,
                        old_task_id,
                        version,
                        "task_transitioned",
                        "{\"from\":\"receiving\",\"to\":\"canceled\"}",
                        changed_at,
                    )?;
                } else if !old_task.status.is_terminal() {
                    return Err(RegistryError::StateConflict(old_task_id.clone()));
                }
                if fresh {
                    transaction.execute(
                        "UPDATE transfer_files
                         SET durable_offset = 0, last_chunk_offset = NULL,
                             last_chunk_length = NULL, last_chunk_sha256 = NULL,
                             completed = CASE WHEN size_bytes = 0 THEN 1 ELSE 0 END
                         WHERE transfer_id = ?1",
                        [transfer_id.as_str()],
                    )?;
                }
                let task_id = TaskId::new();
                let model_id = old_task.model_id.as_ref().ok_or_else(|| {
                    RegistryError::InvalidData("receive task lost its model binding".to_owned())
                })?;
                let (durable_bytes, completed_files) =
                    transfer_progress(&transaction, transfer_id)?;
                transaction.execute(
                    "INSERT INTO tasks (
                        task_id, kind, model_id, parent_task_id, import_ownership,
                        remote_peer_id, operation_id, remote_commit_status,
                        progress_phase, status, state_version,
                        bytes_total, bytes_completed, files_total, files_completed,
                        created_at, updated_at, started_at, heartbeat_at
                     ) VALUES (
                        ?1, 'receive', ?2, ?3, NULL, ?4, ?5, 'not_started',
                        'receiving', 'receiving', 1, ?6, ?7, ?8, ?9, ?10, ?10, ?10, ?10
                     )",
                    params![
                        task_id.as_str(),
                        model_id.as_str(),
                        old_task_id.as_str(),
                        owner.as_str(),
                        transfer.operation_id.as_str(),
                        to_required_i64(transfer.total_size_bytes)?,
                        durable_bytes,
                        to_required_i64(transfer.total_files)?,
                        completed_files,
                        changed_at,
                    ],
                )?;
                let new_task = NewTask {
                    task_id: task_id.clone(),
                    kind: TaskKind::Receive,
                    model_id: Some(model_id.clone()),
                    parent_task_id: Some(old_task_id.clone()),
                    import_ownership: None,
                    created_at: changed_at.to_owned(),
                };
                insert_task_input(
                    &transaction,
                    &new_task,
                    &TaskInput::ModelshipReceive(details),
                )?;
                transaction.execute(
                    "INSERT INTO task_files (
                        task_id, relative_path, size_bytes, checksum_kind, checksum_value,
                        source_etag, status, bytes_completed
                     )
                     SELECT ?1, relative_path, size_bytes, 'sha256', sha256,
                            char(34) || 'sha256:' || sha256 || char(34),
                            CASE WHEN completed = 1 THEN 'completed' ELSE 'receiving' END,
                            durable_offset
                     FROM transfer_files WHERE transfer_id = ?2 ORDER BY file_index ASC",
                    params![task_id.as_str(), transfer_id.as_str()],
                )?;
                transaction.execute(
                    "UPDATE models SET latest_task_id = ?1, removed_at = NULL,
                         updated_at = ?2, state_version = state_version + 1
                     WHERE model_id = ?3",
                    params![task_id.as_str(), changed_at, model_id.as_str()],
                )?;
                transaction.execute(
                    "UPDATE transfer_sessions
                     SET lifecycle_state = 'active', current_receive_task_id = ?1,
                         error_code = NULL, error_message = NULL, updated_at = ?2
                     WHERE transfer_id = ?3",
                    params![task_id.as_str(), changed_at, transfer_id.as_str()],
                )?;
                insert_event(
                    &transaction,
                    &task_id,
                    0,
                    "task_created",
                    "{\"status\":\"queued\"}",
                    changed_at,
                )?;
                insert_event(
                    &transaction,
                    &task_id,
                    1,
                    "task_transitioned",
                    "{\"from\":\"queued\",\"to\":\"receiving\"}",
                    changed_at,
                )?;
            }
        }
        let result = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("reclaimed transfer is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(TransferReclaim {
            transfer: result,
            reset_staging: fresh,
        })
    }

    /// Marks idle manifest placeholders expired without deleting their reconciliation record.
    ///
    /// # Errors
    ///
    /// Returns an error when the update or result query fails.
    pub fn expire_transfer_placeholders(
        &mut self,
        now: &str,
    ) -> Result<Vec<TransferRecord>, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "UPDATE transfer_sessions
             SET lifecycle_state = 'expired', updated_at = ?1
             WHERE lifecycle_state = 'awaiting_manifest' AND expires_at <= ?1",
            [now],
        )?;
        let mut statement = transaction.prepare(
            "SELECT * FROM transfer_sessions
             WHERE lifecycle_state = 'expired' AND updated_at = ?1
             ORDER BY transfer_id ASC",
        )?;
        let expired = statement
            .query_map([now], row_to_transfer)?
            .collect::<Result<Vec<_>, _>>()?;
        drop(statement);
        transaction.commit()?;
        Ok(expired)
    }

    /// Returns the payload bytes reserved by transfers that can still receive or publish data.
    ///
    /// # Errors
    ///
    /// Returns an error when the aggregate overflows or the query fails.
    pub fn transfer_reserved_payload_bytes(&self) -> Result<u64, RegistryError> {
        let reserved: i64 = self.connection.query_row(
            "SELECT coalesce(sum(reserved_payload_bytes), 0)
             FROM transfer_sessions
             WHERE lifecycle_state IN ('awaiting_manifest', 'active', 'commit_decided', 'canceled')",
            [],
            |row| row.get(0),
        )?;
        u64::try_from(reserved).map_err(|error| RegistryError::InvalidData(error.to_string()))
    }

    /// Returns commit/index metadata bytes reserved by unfinished transfers.
    ///
    /// # Errors
    ///
    /// Returns an error when the aggregate overflows or the query fails.
    pub fn transfer_reserved_metadata_bytes(&self) -> Result<u64, RegistryError> {
        let reserved: i64 = self.connection.query_row(
            "SELECT coalesce(sum(reserved_metadata_bytes), 0)
             FROM transfer_sessions
             WHERE lifecycle_state IN ('awaiting_manifest', 'active', 'commit_decided', 'canceled')",
            [],
            |row| row.get(0),
        )?;
        u64::try_from(reserved).map_err(|error| RegistryError::InvalidData(error.to_string()))
    }

    /// Returns every transfer whose receive task or commit decision needs listener recovery.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted transfer rows cannot be decoded.
    pub fn transfers_requiring_recovery(&self) -> Result<Vec<TransferRecord>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM transfer_sessions
             WHERE lifecycle_state IN ('active', 'commit_decided')
             ORDER BY created_at ASC, transfer_id ASC",
        )?;
        statement
            .query_map([], row_to_transfer)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Restores a receive task that generic daemon recovery returned to queued state.
    ///
    /// # Errors
    ///
    /// Returns an error when the transfer/task relationship is stale.
    #[allow(clippy::too_many_lines)]
    pub fn resume_transfer_receive_task(
        &mut self,
        transfer_id: &TransferId,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("recoverable transfer has no receive task".to_owned())
        })?;
        let mut result_task_id = task_id.clone();
        let mut task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Receive
            || task.operation_id.as_ref() != Some(&transfer.operation_id)
            || task.model_id.is_none()
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if task.status == TaskStatus::Queued {
            let receiving_version = task.state_version + 1;
            let changed = transaction.execute(
                "UPDATE tasks
                 SET status = 'receiving', state_version = ?1,
                     progress_phase = 'receiving', updated_at = ?2,
                     started_at = coalesce(started_at, ?2), heartbeat_at = ?2
                 WHERE task_id = ?3 AND kind = 'receive' AND status = 'queued'
                   AND state_version = ?4",
                params![
                    receiving_version,
                    changed_at,
                    task_id.as_str(),
                    task.state_version,
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
            insert_event(
                &transaction,
                task_id,
                receiving_version,
                "task_transitioned",
                "{\"from\":\"queued\",\"to\":\"receiving\"}",
                changed_at,
            )?;
            task = task_by_id(&transaction, task_id)?
                .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        }
        if transfer.lifecycle_state == TransferLifecycleState::CommitDecided
            && task.status == TaskStatus::Receiving
        {
            let verifying_version = task.state_version + 1;
            let changed = transaction.execute(
                "UPDATE tasks
                 SET status = 'verifying', state_version = ?1,
                     remote_commit_status = 'pending', progress_phase = 'verifying',
                     current_file = NULL, updated_at = ?2, heartbeat_at = ?2
                 WHERE task_id = ?3 AND kind = 'receive' AND status = 'receiving'
                   AND state_version = ?4",
                params![
                    verifying_version,
                    changed_at,
                    task_id.as_str(),
                    task.state_version,
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
            insert_event(
                &transaction,
                task_id,
                verifying_version,
                "task_transitioned",
                "{\"from\":\"receiving\",\"to\":\"verifying\"}",
                changed_at,
            )?;
        } else if transfer.lifecycle_state == TransferLifecycleState::CommitDecided
            && task.status == TaskStatus::Failed
            && task.error_retryable == Some(true)
        {
            let TaskInput::ModelshipReceive(details) = task_input_by_id(&transaction, task_id)?
            else {
                return Err(RegistryError::InvalidData(
                    "failed receive task lost its immutable input".to_owned(),
                ));
            };
            let retry_task_id = TaskId::new();
            let model_id = task.model_id.as_ref().ok_or_else(|| {
                RegistryError::InvalidData("failed receive task lost its model binding".to_owned())
            })?;
            transaction.execute(
                "INSERT INTO tasks (
                    task_id, kind, model_id, parent_task_id, import_ownership,
                    remote_peer_id, operation_id, remote_commit_status,
                    progress_phase, status, state_version,
                    bytes_total, bytes_completed, files_total, files_completed,
                    created_at, updated_at, started_at, heartbeat_at
                 ) VALUES (
                    ?1, 'receive', ?2, ?3, NULL, ?4, ?5, 'pending',
                    'verifying', 'verifying', 1, ?6, ?6, ?7, ?7, ?8, ?8, ?8, ?8
                 )",
                params![
                    retry_task_id.as_str(),
                    model_id.as_str(),
                    task_id.as_str(),
                    transfer.owner_node_id.as_str(),
                    transfer.operation_id.as_str(),
                    to_required_i64(transfer.total_size_bytes)?,
                    to_required_i64(transfer.total_files)?,
                    changed_at,
                ],
            )?;
            let retry_task = NewTask {
                task_id: retry_task_id.clone(),
                kind: TaskKind::Receive,
                model_id: Some(model_id.clone()),
                parent_task_id: Some(task_id.clone()),
                import_ownership: None,
                created_at: changed_at.to_owned(),
            };
            insert_task_input(
                &transaction,
                &retry_task,
                &TaskInput::ModelshipReceive(details),
            )?;
            transaction.execute(
                "INSERT INTO task_files (
                    task_id, relative_path, size_bytes, checksum_kind, checksum_value,
                    source_etag, status, bytes_completed
                 )
                 SELECT ?1, relative_path, size_bytes, checksum_kind, checksum_value,
                        source_etag, 'completed', size_bytes
                 FROM task_files WHERE task_id = ?2 ORDER BY relative_path ASC",
                params![retry_task_id.as_str(), task_id.as_str()],
            )?;
            transaction.execute(
                "UPDATE models SET latest_task_id = ?1, updated_at = ?2,
                     state_version = state_version + 1
                 WHERE model_id = ?3",
                params![retry_task_id.as_str(), changed_at, model_id.as_str()],
            )?;
            transaction.execute(
                "UPDATE transfer_sessions
                 SET current_receive_task_id = ?1, error_code = NULL, error_message = NULL,
                     updated_at = ?2
                 WHERE transfer_id = ?3 AND lifecycle_state = 'commit_decided'",
                params![retry_task_id.as_str(), changed_at, transfer_id.as_str()],
            )?;
            insert_event(
                &transaction,
                &retry_task_id,
                0,
                "task_created",
                "{\"status\":\"queued\"}",
                changed_at,
            )?;
            insert_event(
                &transaction,
                &retry_task_id,
                1,
                "task_transitioned",
                "{\"from\":\"queued\",\"to\":\"verifying\"}",
                changed_at,
            )?;
            result_task_id = retry_task_id;
        }
        let result = task_by_id(&transaction, &result_task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(result_task_id.clone()))?;
        transaction.commit()?;
        Ok(result)
    }

    /// Marks that filesystem verification/publication is running while keeping the receive task
    /// in its frozen verifying state.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale transfer or task.
    pub fn mark_transfer_committing(
        &mut self,
        transfer_id: &TransferId,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        if transfer.lifecycle_state != TransferLifecycleState::CommitDecided {
            return Err(RegistryError::InvalidData(
                "transfer commit has not been decided".to_owned(),
            ));
        }
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("commit-decided transfer has no task".to_owned())
        })?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status != TaskStatus::Verifying {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if task.progress_phase.as_deref() != Some("committing") {
            let next_version = task.state_version + 1;
            let changed = transaction.execute(
                "UPDATE tasks
                 SET state_version = ?1, progress_phase = 'committing',
                     updated_at = ?2, heartbeat_at = ?2
                 WHERE task_id = ?3 AND status = 'verifying' AND state_version = ?4",
                params![
                    next_version,
                    changed_at,
                    task_id.as_str(),
                    task.state_version
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
            insert_event(
                &transaction,
                task_id,
                next_version,
                "transfer_commit_started",
                "{\"phase\":\"committing\"}",
                changed_at,
            )?;
        }
        let result = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        transaction.commit()?;
        Ok(result)
    }

    /// Persists a receive commit failure while retaining the commit decision and offsets for
    /// diagnosis and receipt reconciliation.
    ///
    /// # Errors
    ///
    /// Returns an error for incomplete failure metadata or a stale task.
    pub fn fail_transfer_commit(
        &mut self,
        transfer_id: &TransferId,
        error_code: ErrorCode,
        message: &str,
        retryable: bool,
        action: Option<&str>,
        changed_at: &str,
    ) -> Result<TransferRecord, RegistryError> {
        if message.is_empty() {
            return Err(RegistryError::InvalidData(
                "transfer failure requires a message".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let transfer = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("transfer {transfer_id} was not found"))
        })?;
        if transfer.lifecycle_state == TransferLifecycleState::Completed {
            transaction.commit()?;
            return Ok(transfer);
        }
        if transfer.lifecycle_state != TransferLifecycleState::CommitDecided {
            return Err(RegistryError::InvalidData(
                "only a decided commit can record commit failure".to_owned(),
            ));
        }
        let task_id = transfer.current_receive_task_id.as_ref().ok_or_else(|| {
            RegistryError::InvalidData("commit-decided transfer has no task".to_owned())
        })?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status == TaskStatus::Verifying {
            let next_version = task.state_version + 1;
            let changed = transaction.execute(
                "UPDATE tasks
                 SET status = 'failed', state_version = ?1,
                     remote_commit_status = 'not_committed',
                     progress_phase = 'failed', error_code = ?2,
                     error_message = ?3, error_retryable = ?4, error_action = ?5,
                     updated_at = ?6, finished_at = ?6, heartbeat_at = NULL
                 WHERE task_id = ?7 AND status = 'verifying' AND state_version = ?8",
                params![
                    next_version,
                    error_code.as_str(),
                    message,
                    retryable,
                    action,
                    changed_at,
                    task_id.as_str(),
                    task.state_version,
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
            insert_event(
                &transaction,
                task_id,
                next_version,
                "task_transitioned",
                "{\"from\":\"verifying\",\"to\":\"failed\"}",
                changed_at,
            )?;
        } else if task.status != TaskStatus::Failed {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE transfer_sessions
             SET error_code = ?1, error_message = ?2, updated_at = ?3
             WHERE transfer_id = ?4 AND lifecycle_state = 'commit_decided'",
            params![
                error_code.as_str(),
                message,
                changed_at,
                transfer_id.as_str()
            ],
        )?;
        let result = transfer_by_id(&transaction, transfer_id)?.ok_or_else(|| {
            RegistryError::InvalidData("failed transfer is not readable".to_owned())
        })?;
        transaction.commit()?;
        Ok(result)
    }

    /// Returns a bounded keyset page of one model's registered manifest.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid page size, absent model, or malformed row.
    pub fn model_file_page(
        &self,
        model_id: &ModelId,
        after_path: Option<&str>,
        limit: usize,
    ) -> Result<ModelFilePage, RegistryError> {
        if !(1..=256).contains(&limit) {
            return Err(RegistryError::InvalidData(
                "model file page limit must be between 1 and 256".to_owned(),
            ));
        }
        if model_by_id(&self.connection, model_id)?.is_none() {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        let mut statement = self.connection.prepare(
            "SELECT relative_path, size_bytes, checksum_kind, checksum_value, source_etag
             FROM model_files
             WHERE model_id = ?1 AND (?2 IS NULL OR relative_path > ?2)
             ORDER BY relative_path ASC LIMIT ?3",
        )?;
        let rows = statement.query_map(
            params![
                model_id.as_str(),
                after_path,
                to_query_limit(limit.saturating_add(1))?
            ],
            row_to_manifest_file,
        )?;
        let mut items = rows.collect::<Result<Vec<_>, _>>()?;
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok(ModelFilePage { items, has_more })
    }

    /// Also includes a removed snapshot while a recovery task is active.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query or data decoding fails.
    pub fn listable_models(&self) -> Result<Vec<ModelRecord>, RegistryError> {
        query_models(
            &self.connection,
            "SELECT * FROM listable_models ORDER BY created_at DESC, model_id DESC",
        )
    }

    /// Returns every model, including removed and superseded history.
    ///
    /// # Errors
    ///
    /// Returns an error when Registry data cannot be decoded.
    pub fn models(&self) -> Result<Vec<ModelRecord>, RegistryError> {
        query_models(
            &self.connection,
            "SELECT * FROM models ORDER BY created_at DESC, model_id DESC",
        )
    }

    /// Returns every task in stable newest-first order.
    ///
    /// # Errors
    ///
    /// Returns an error when Registry data cannot be decoded.
    pub fn tasks(&self) -> Result<Vec<TaskRecord>, RegistryError> {
        query_tasks(
            &self.connection,
            "SELECT * FROM tasks ORDER BY created_at DESC, task_id DESC",
        )
    }

    /// Enumerates the original journal recovery roots without materializing model/task histories.
    /// Every model, task and input is still decoded before recovery starts.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted records or paths are invalid.
    pub fn commit_recovery_roots(&self) -> Result<Vec<CanonicalPath>, RegistryError> {
        let mut roots = BTreeSet::new();
        {
            let mut statement = self.connection.prepare("SELECT * FROM models")?;
            for model in statement.query_map([], row_to_model)? {
                if let Some(root) = model?.canonical_storage_root {
                    roots.insert(root.as_str().to_owned());
                }
            }
        }
        {
            let mut statement = self.connection.prepare(
                "SELECT tasks.*, task_requests.request_json FROM tasks
                 LEFT JOIN task_requests USING (task_id)",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let _task = row_to_task(row)?;
                let json = row.get::<_, String>("request_json")?;
                let input: TaskInput = serde_json::from_str(&json)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
                let root = match input {
                    TaskInput::Import {
                        ownership: Ownership::Managed,
                        storage_root,
                        ..
                    } => storage_root,
                    TaskInput::ModelshipPull(details) => details.storage_root,
                    TaskInput::ModelshipPush(details) => details.storage_root,
                    TaskInput::ModelshipReceive(details) => details.storage_root,
                    TaskInput::Pull { .. }
                    | TaskInput::Import {
                        ownership: Ownership::External,
                        ..
                    } => continue,
                };
                roots.insert(root.as_str().to_owned());
            }
        }
        roots
            .into_iter()
            .map(|root| {
                CanonicalPath::new(root)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))
            })
            .collect()
    }

    /// Returns every task and its immutable input in stable newest-first order.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails or persisted rows are invalid.
    pub fn tasks_with_inputs(&self) -> Result<Vec<(TaskRecord, TaskInput)>, RegistryError> {
        query_tasks_with_inputs(
            &self.connection,
            "SELECT tasks.*, task_requests.request_json AS request_json
             FROM tasks LEFT JOIN task_requests USING (task_id)
             ORDER BY tasks.created_at DESC, tasks.task_id DESC",
            Vec::new(),
        )
    }

    /// Returns the complete selector-specific resolution set with task inputs.
    ///
    /// The result is a semantic superset of the selector's direct candidates:
    /// it also includes tasks bound to matching models and models bound to
    /// matching task IDs, which lets the action-specific resolver preserve its
    /// frozen show/watch/cancel/retry rules without full-table scans or N+1
    /// input lookups.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails or persisted rows are invalid.
    pub fn target_resolution_rows(
        &self,
        target: &TargetSelector,
    ) -> Result<TargetResolutionRows, RegistryError> {
        let queries = target_resolution_queries(target);
        let models = query_models_with_values(
            &self.connection,
            &format!(
                "SELECT models.* FROM models WHERE {} \
                 ORDER BY models.updated_at DESC, models.model_id DESC",
                queries.model_filter
            ),
            queries.model_values,
        )?;
        let tasks = query_tasks_with_inputs(
            &self.connection,
            &format!(
                "SELECT tasks.*, task_requests.request_json AS request_json \
                 FROM tasks JOIN task_requests USING (task_id) WHERE {} \
                 ORDER BY tasks.updated_at DESC, tasks.task_id DESC",
                queries.task_filter
            ),
            queries.task_values,
        )?;
        Ok(TargetResolutionRows { models, tasks })
    }

    /// Loads the structured SQL superset required by a closed P16 target query.
    ///
    /// Name containment, ID, remote-reference, and source branches are combined
    /// in `SQLite`. The action resolver applies resource projection and task-state
    /// eligibility to this bounded semantic scope.
    ///
    /// # Errors
    ///
    /// Returns an error when the query shape or persisted rows are invalid.
    pub fn target_query_resolution_rows(
        &self,
        query: &TargetQuery,
    ) -> Result<TargetResolutionRows, RegistryError> {
        self.query_resolution_rows(query, false)
    }

    /// Loads complete source groups for all-revisions candidate summaries.
    ///
    /// # Errors
    ///
    /// Returns an error when the query shape or persisted rows are invalid.
    pub fn remove_group_resolution_rows(
        &self,
        query: &TargetQuery,
    ) -> Result<TargetResolutionRows, RegistryError> {
        self.query_resolution_rows(query, true)
    }

    fn query_resolution_rows(
        &self,
        query: &TargetQuery,
        expand_groups: bool,
    ) -> Result<TargetResolutionRows, RegistryError> {
        let queries = target_query_resolution_queries(query)?;
        let mut model_values = queries.model_values;
        let model_sql = if expand_groups {
            format!(
                "WITH matched AS (SELECT models.* FROM models WHERE {})
                 SELECT models.* FROM models
                 WHERE models.state = 'ready' AND models.superseded_at IS NULL
                   AND EXISTS (
                     SELECT 1 FROM matched
                     WHERE matched.state = 'ready' AND matched.superseded_at IS NULL
                       AND models.source = matched.source
                       AND ((models.source = 'local'
                             AND models.normalized_name = matched.normalized_name)
                            OR (models.source IN ('huggingface', 'modelscope')
                                AND models.namespace = matched.namespace
                                AND models.repository = matched.repository)))
                 ORDER BY models.updated_at DESC, models.model_id DESC",
                queries.model_filter
            )
        } else {
            // Task candidates inherit model metadata even when only their task ID/name matched.
            model_values.extend(queries.task_values.iter().cloned());
            format!(
                "SELECT models.* FROM models WHERE ({}) OR models.model_id IN (\
                     SELECT tasks.model_id FROM tasks JOIN task_requests USING (task_id)\
                     WHERE {}) \
                 ORDER BY models.updated_at DESC, models.model_id DESC",
                queries.model_filter, queries.task_filter
            )
        };
        let models = query_models_with_values(&self.connection, &model_sql, model_values)?;
        let tasks = query_tasks_with_inputs(
            &self.connection,
            &format!(
                "SELECT tasks.*, task_requests.request_json AS request_json \
                 FROM tasks JOIN task_requests USING (task_id) WHERE {} \
                 ORDER BY tasks.updated_at DESC, tasks.task_id DESC",
                queries.task_filter
            ),
            queries.task_values,
        )?;
        Ok(TargetResolutionRows { models, tasks })
    }

    /// Returns one compact, globally ordered page of model and task IDs.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query fails.
    pub fn ids_after(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT identifier
             FROM (
                 SELECT model_id AS identifier FROM models
                 UNION ALL
                 SELECT task_id AS identifier FROM tasks
             )
             WHERE ?1 IS NULL OR identifier > ?1
             ORDER BY identifier ASC
             LIMIT ?2",
        )?;
        let rows = statement.query_map(
            params![
                after,
                i64::try_from(limit)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?
            ],
            |row| row.get(0),
        )?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Returns bounded model-list candidates with their latest tasks.
    ///
    /// Filtering, keyset positioning, and the SQL limit are applied before
    /// records are decoded. Unbound active imports are returned separately so
    /// the daemon can merge both already-bounded streams by the public order.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query or task input is invalid.
    pub fn model_list_rows(
        &self,
        request: &ListRequest,
        position: Option<&RegistryListPosition>,
        limit: usize,
    ) -> Result<ModelListRows, RegistryError> {
        Ok(ModelListRows {
            models: query_model_list_rows(&self.connection, request, position, limit)?,
            unbound_imports: query_unbound_import_rows(&self.connection, request, position, limit)?,
        })
    }

    /// Returns task-list rows with persisted display names loaded by the same query.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query or persisted display name is invalid.
    pub fn task_list_rows(
        &self,
        request: &TaskListRequest,
        position: Option<&RegistryListPosition>,
        terminal_limit: usize,
    ) -> Result<TaskListRows, RegistryError> {
        let include_active = position.is_none()
            && matches!(
                request.state,
                TaskListState::Default | TaskListState::Active | TaskListState::All
            );
        let active = if include_active {
            query_task_list_rows(&self.connection, request, true, None, None)?
        } else {
            Vec::new()
        };
        let terminal = if request.state == TaskListState::Active {
            Vec::new()
        } else {
            query_task_list_rows(
                &self.connection,
                request,
                false,
                position,
                Some(terminal_limit),
            )?
        };
        Ok(TaskListRows { active, terminal })
    }

    /// Returns whether any queued or running task exists.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query fails.
    pub fn has_active_tasks(&self) -> Result<bool, RegistryError> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM tasks
                     WHERE status IN (
                         'queued', 'resolving', 'downloading', 'copying',
                         'uploading', 'receiving', 'committing', 'verifying'
                     )
                 )",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(Into::into)
    }

    /// Returns the oldest queued task.
    ///
    /// # Errors
    ///
    /// Returns an error when Registry data cannot be decoded.
    pub fn next_queued_task(&self) -> Result<Option<TaskRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT * FROM tasks
                 WHERE status = 'queued'
                 ORDER BY created_at ASC, task_id ASC
                 LIMIT 1",
                [],
                row_to_task,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Returns the oldest queued task that the current scheduler capacity permits.
    ///
    /// Imports and pushes are always eligible. Pulls are eligible only when `allow_pull` is true.
    /// Receive tasks are advanced by their inbound transfer owner rather than this scheduler.
    ///
    /// # Errors
    ///
    /// Returns an error when Registry data cannot be decoded.
    pub fn next_schedulable_queued_task(
        &self,
        allow_pull: bool,
    ) -> Result<Option<TaskRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT * FROM tasks
                 WHERE status = 'queued'
                   AND (kind IN ('import', 'push') OR (kind = 'pull' AND ?1 = 1))
                 ORDER BY created_at ASC, task_id ASC
                 LIMIT 1",
                [i64::from(allow_pull)],
                row_to_task,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Loads the immutable input associated with a P3 task.
    ///
    /// # Errors
    ///
    /// Returns an error when no input exists or its JSON is invalid.
    pub fn task_input(&self, task_id: &TaskId) -> Result<TaskInput, RegistryError> {
        let json = self
            .connection
            .query_row(
                "SELECT request_json FROM task_requests WHERE task_id = ?1",
                [task_id.as_str()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| RegistryError::InvalidData(format!("task {task_id} has no input")))?;
        serde_json::from_str(&json).map_err(|error| {
            RegistryError::InvalidData(format!("task {task_id} input is invalid: {error}"))
        })
    }

    /// Finds a remote snapshot by its complete immutable identity.
    ///
    /// # Errors
    ///
    /// Returns an error when Registry data cannot be decoded.
    pub fn model_by_identity(
        &self,
        identity: &ModelIdentity,
    ) -> Result<Option<ModelRecord>, RegistryError> {
        find_model_by_identity(&self.connection, identity)
    }

    /// Returns whether the storage root has any registered managed object.
    /// This is an I/O strategy hint, not an identity lookup.
    ///
    /// # Errors
    ///
    /// Returns an error when Registry data cannot be queried.
    pub fn has_local_managed_objects(
        &self,
        storage_root: &CanonicalPath,
    ) -> Result<bool, RegistryError> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM local_managed_objects
                    WHERE canonical_storage_root = ?1
                 )",
                [storage_root.as_str()],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// Finds the registered physical object for one storage root and full
    /// content digest.
    ///
    /// # Errors
    ///
    /// Returns an error when the object row contains invalid identity data.
    pub fn local_managed_object(
        &self,
        storage_root: &CanonicalPath,
        digest: &ContentDigest,
    ) -> Result<Option<LocalManagedObject>, RegistryError> {
        local_managed_object(&self.connection, storage_root, digest)
    }

    /// Returns a model's immutable verified manifest in bytewise path order.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is absent or file metadata is invalid.
    pub fn model_files(&self, model_id: &ModelId) -> Result<Vec<ManifestFile>, RegistryError> {
        if model_by_id(&self.connection, model_id)?.is_none() {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        query_model_files(&self.connection, model_id)
    }

    /// Returns the immutable manifest and latest persisted progress for a task.
    ///
    /// # Errors
    ///
    /// Returns an error when file metadata cannot be decoded.
    pub fn task_files(&self, task_id: &TaskId) -> Result<Vec<TaskFileProgress>, RegistryError> {
        query_task_files(&self.connection, task_id)
    }

    /// Returns a bounded keyset page of one task's immutable file progress.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid limit, absent task, or malformed row.
    pub fn task_file_page(
        &self,
        task_id: &TaskId,
        after_path: Option<&str>,
        limit: usize,
    ) -> Result<TaskFilePage, RegistryError> {
        if !(1..=256).contains(&limit) {
            return Err(RegistryError::InvalidData(
                "task file page limit must be between 1 and 256".to_owned(),
            ));
        }
        if task_by_id(&self.connection, task_id)?.is_none() {
            return Err(RegistryError::TaskNotFound(task_id.clone()));
        }
        let mut statement = self.connection.prepare(
            "SELECT relative_path, size_bytes, checksum_kind, checksum_value,
                    source_etag, status, bytes_completed
             FROM task_files
             WHERE task_id = ?1 AND (?2 IS NULL OR relative_path > ?2)
             ORDER BY relative_path ASC LIMIT ?3",
        )?;
        let rows = statement.query_map(
            params![
                task_id.as_str(),
                after_path,
                to_query_limit(limit.saturating_add(1))?
            ],
            row_to_task_file,
        )?;
        let mut items = rows.collect::<Result<Vec<_>, _>>()?;
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok(TaskFilePage { items, has_more })
    }

    /// Returns source attempts in their stable attempt order.
    ///
    /// # Errors
    ///
    /// Returns an error when source attempt metadata cannot be decoded.
    pub fn source_attempts(&self, task_id: &TaskId) -> Result<Vec<SourceAttempt>, RegistryError> {
        query_source_attempts(&self.connection, task_id)
    }

    /// Updates the selected source attempt as the pull worker advances.
    ///
    /// # Errors
    ///
    /// Returns an error for an absent attempt, an illegal status change, or
    /// inconsistent error metadata.
    pub fn update_current_source_attempt(
        &mut self,
        task_id: &TaskId,
        status: SourceAttemptStatus,
        changed_at: &str,
        error: Option<(ErrorCode, &str)>,
    ) -> Result<(), RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Pull {
            return Err(RegistryError::InvalidData(
                "source attempts belong only to pull tasks".to_owned(),
            ));
        }
        let current = query_source_attempts(&transaction, task_id)?
            .pop()
            .ok_or_else(|| {
                RegistryError::InvalidData(format!("task {task_id} has no source attempt"))
            })?;
        let legal = matches!(
            (current.status, status),
            (
                SourceAttemptStatus::Pending | SourceAttemptStatus::Running,
                SourceAttemptStatus::Running | SourceAttemptStatus::Failed
            ) | (SourceAttemptStatus::Running, SourceAttemptStatus::Succeeded)
        );
        if !legal {
            return Err(RegistryError::InvalidData(format!(
                "illegal source attempt transition {} -> {}",
                current.status.as_str(),
                status.as_str()
            )));
        }
        let (error_code, error_message) = match (status, error) {
            (SourceAttemptStatus::Failed, Some((code, message))) if !message.is_empty() => {
                (Some(code.as_str()), Some(message))
            }
            (SourceAttemptStatus::Failed, _) => {
                return Err(RegistryError::InvalidData(
                    "failed source attempt requires an error".to_owned(),
                ));
            }
            (_, None) => (None, None),
            (_, Some(_)) => {
                return Err(RegistryError::InvalidData(
                    "non-failed source attempt cannot store an error".to_owned(),
                ));
            }
        };
        let terminal = matches!(
            status,
            SourceAttemptStatus::Succeeded | SourceAttemptStatus::Failed
        );
        let changed = transaction.execute(
            "UPDATE task_source_attempts
             SET status = ?1, started_at = coalesce(started_at, ?2),
                 finished_at = CASE WHEN ?3 THEN ?2 ELSE NULL END,
                 error_code = ?4, error_message = ?5
             WHERE task_id = ?6 AND attempt_number = ?7 AND status = ?8",
            params![
                status.as_str(),
                changed_at,
                terminal,
                error_code,
                error_message,
                task_id.as_str(),
                to_required_i64(current.attempt_number)?,
                current.status.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            task.state_version,
            "source_attempt",
            &format!(
                "{{\"attempt_number\":{},\"source\":\"{}\",\"status\":\"{}\"}}",
                current.attempt_number,
                current.source.as_str(),
                status.as_str()
            ),
            changed_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Persists one aggregate and all changed file progress in one state version.
    ///
    /// # Errors
    ///
    /// Returns `StateConflict` when the task state/version changed, or an error
    /// when a file is absent or the transaction fails.
    pub fn record_task_progress(
        &mut self,
        task_id: &TaskId,
        update: &TaskProgressUpdate,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        validate_task_progress(&transaction, task_id, update, &current)?;
        let next_version = update.expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_total = ?2, bytes_completed = ?3,
                 files_total = ?4, files_completed = ?5, current_file = ?6,
                 speed_bytes_per_second = ?7, eta_seconds = ?8,
                 updated_at = ?9, heartbeat_at = ?9
             WHERE task_id = ?10 AND status = ?11 AND state_version = ?12",
            params![
                next_version,
                to_i64(update.bytes_total)?,
                to_required_i64(update.bytes_completed)?,
                to_i64(update.files_total)?,
                to_required_i64(update.files_completed)?,
                update.current_file,
                to_i64(update.speed_bytes_per_second)?,
                to_i64(update.eta_seconds)?,
                update.changed_at,
                task_id.as_str(),
                update.expected_status.as_str(),
                update.expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        for file in &update.files {
            let changed = transaction.execute(
                "UPDATE task_files SET status = ?1, bytes_completed = ?2
                 WHERE task_id = ?3 AND relative_path = ?4",
                params![
                    file.status.as_str(),
                    to_required_i64(file.bytes_completed)?,
                    task_id.as_str(),
                    file.manifest.relative_path,
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::InvalidData(format!(
                    "task {task_id} has no manifest file {}",
                    file.manifest.relative_path
                )));
            }
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_progress",
            "{\"changed\":true}",
            &update.changed_at,
        )?;
        let mut result = current;
        result.state_version = next_version;
        result.bytes_total = update.bytes_total;
        result.bytes_completed = update.bytes_completed;
        result.files_total = update.files_total;
        result.files_completed = update.files_completed;
        result.current_file.clone_from(&update.current_file);
        result.speed_bytes_per_second = update.speed_bytes_per_second;
        result.eta_seconds = update.eta_seconds;
        result.updated_at.clone_from(&update.changed_at);
        result.heartbeat_at = Some(update.changed_at.clone());
        transaction.commit()?;
        Ok(result)
    }

    /// Reconciles one interrupted `ModelShip` download with its last durable file
    /// length and recomputes aggregate progress in one transaction.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task is an active `ModelShip` download and the
    /// durable offset fits the immutable manifest entry.
    pub fn repair_modelship_file_progress(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        relative_path: &str,
        durable_offset: u64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status != TaskStatus::Downloading
            || task.state_version != expected_version
            || task.remote_peer_id.is_none()
            || !matches!(
                task_input_by_id(&transaction, task_id)?,
                TaskInput::ModelshipPull(..)
            )
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let size: i64 = transaction
            .query_row(
                "SELECT size_bytes FROM task_files
                 WHERE task_id = ?1 AND relative_path = ?2",
                params![task_id.as_str(), relative_path],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                RegistryError::InvalidData(format!(
                    "task {task_id} has no manifest file {relative_path}"
                ))
            })?;
        let size =
            u64::try_from(size).map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if durable_offset > size {
            return Err(RegistryError::InvalidData(format!(
                "durable offset exceeds manifest size for {relative_path}"
            )));
        }
        let status = if durable_offset == size {
            FileStatus::Completed
        } else if durable_offset == 0 {
            FileStatus::Pending
        } else {
            FileStatus::Downloading
        };
        transaction.execute(
            "UPDATE task_files SET status = ?1, bytes_completed = ?2
             WHERE task_id = ?3 AND relative_path = ?4",
            params![
                status.as_str(),
                to_required_i64(durable_offset)?,
                task_id.as_str(),
                relative_path,
            ],
        )?;
        let (bytes_completed, files_completed): (i64, i64) = transaction.query_row(
            "SELECT coalesce(sum(bytes_completed), 0),
                    coalesce(sum(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0)
             FROM task_files WHERE task_id = ?1",
            [task_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = ?4, speed_bytes_per_second = NULL,
                 eta_seconds = NULL, updated_at = ?5, heartbeat_at = ?5
             WHERE task_id = ?6 AND status = 'downloading' AND state_version = ?7",
            params![
                next_version,
                bytes_completed,
                files_completed,
                (durable_offset < size).then_some(relative_path),
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "remote_download_reconciled",
            "{\"changed\":true}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Marks a validated existing managed object as the completed download for
    /// a `ModelShip` task without copying its bytes.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task is the expected active `ModelShip`
    /// download and its complete manifest is present.
    pub fn reuse_modelship_download(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.status != TaskStatus::Downloading
            || task.state_version != expected_version
            || task.remote_peer_id.is_none()
            || !matches!(
                task_input_by_id(&transaction, task_id)?,
                TaskInput::ModelshipPull(..)
            )
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let (file_count, size_bytes, _) = task_completion_aggregate(&transaction, task_id)?;
        if file_count == 0 {
            return Err(RegistryError::InvalidData(
                "remote task has an empty manifest".to_owned(),
            ));
        }
        transaction.execute(
            "UPDATE task_files SET status = 'completed', bytes_completed = size_bytes
             WHERE task_id = ?1",
            [task_id.as_str()],
        )?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = NULL, speed_bytes_per_second = NULL,
                 eta_seconds = NULL, updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND status = 'downloading' AND state_version = ?6",
            params![
                next_version,
                to_required_i64(size_bytes)?,
                to_required_i64(file_count)?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "remote_object_reused",
            "{\"reused\":true}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Atomically marks every pull manifest file verified and persists exact
    /// final verification totals.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task is the expected verifying pull task
    /// with a complete immutable manifest.
    pub fn seal_pull_verification(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Pull
            || task.status != TaskStatus::Verifying
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let files = query_task_files(&transaction, task_id)?;
        let total = validate_manifest(
            &files
                .iter()
                .map(|file| file.manifest.clone())
                .collect::<Vec<_>>(),
        )
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        transaction.execute(
            "UPDATE task_files
             SET status = 'completed', bytes_completed = size_bytes
             WHERE task_id = ?1",
            [task_id.as_str()],
        )?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = NULL, speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND kind = 'pull' AND status = 'verifying'
               AND state_version = ?6",
            params![
                next_version,
                to_required_i64(total)?,
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "pull_manifest_verified",
            "{\"status\":\"verifying\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Atomically commits a verified remote snapshot and completes its task.
    ///
    /// # Errors
    ///
    /// Returns an error unless every task file is complete and the task is the
    /// expected verifying pull task.
    pub fn complete_pull(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        completed_at: &str,
    ) -> Result<ModelId, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Pull
            || task.status != TaskStatus::Verifying
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let model_id = task.model_id.ok_or_else(|| {
            RegistryError::InvalidData("pull task requires a model ID".to_owned())
        })?;
        let files = query_task_files(&transaction, task_id)?;
        if files.is_empty()
            || files.iter().any(|file| {
                file.status != FileStatus::Completed
                    || file.manifest.size_bytes != Some(file.bytes_completed)
            })
        {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} manifest is not fully verified"
            )));
        }
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [model_id.as_str()],
        )?;
        for file in &files {
            insert_model_file(&transaction, &model_id, &file.manifest)?;
        }
        let size = files.iter().try_fold(0_u64, |total, file| {
            total.checked_add(file.bytes_completed).ok_or_else(|| {
                RegistryError::InvalidData("verified model size overflow".to_owned())
            })
        })?;
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'completed', state_version = ?1, bytes_completed = ?2,
                 files_completed = ?3, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 updated_at = ?4, finished_at = ?4, heartbeat_at = NULL
             WHERE task_id = ?5 AND status = 'verifying' AND state_version = ?6",
            params![
                next_version,
                to_required_i64(size)?,
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                completed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE models
             SET state = 'ready', ready_at = coalesce(ready_at, ?1), removed_at = NULL,
                 latest_task_id = ?2, file_count = ?3, size_bytes = ?4,
                 updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?5",
            params![
                completed_at,
                task_id.as_str(),
                i64::try_from(files.len())
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                to_required_i64(size)?,
                model_id.as_str(),
            ],
        )?;
        let source_changed = transaction.execute(
            "UPDATE task_source_attempts
             SET status = 'succeeded', started_at = coalesce(started_at, ?1),
                 finished_at = ?1, error_code = NULL, error_message = NULL
             WHERE task_id = ?2 AND attempt_number = (
                 SELECT max(attempt_number) FROM task_source_attempts WHERE task_id = ?2
             ) AND status = 'running'",
            params![completed_at, task_id.as_str()],
        )?;
        if source_changed != 1 {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} current source attempt is not running"
            )));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_completed",
            "{\"status\":\"completed\"}",
            completed_at,
        )?;
        transaction.commit()?;
        Ok(model_id)
    }

    /// Seals verification for a potentially very large `ModelShip` manifest using
    /// SQL aggregates rather than materializing every file in memory.
    ///
    /// # Errors
    ///
    /// Returns an error unless the task is the expected verifying `ModelShip` pull
    /// and every persisted file has its exact verified length.
    pub fn seal_modelship_verification(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        changed_at: &str,
    ) -> Result<TaskRecord, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Pull
            || task.remote_peer_id.is_none()
            || task.status != TaskStatus::Verifying
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        if !matches!(
            task_input_by_id(&transaction, task_id)?,
            TaskInput::ModelshipPull(..)
        ) {
            return Err(RegistryError::InvalidData(
                "remote task does not have ModelShip pull input".to_owned(),
            ));
        }
        let (file_count, size_bytes, incomplete) =
            task_completion_aggregate(&transaction, task_id)?;
        if file_count == 0 || incomplete != 0 {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} manifest is not fully verified"
            )));
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET state_version = ?1, bytes_completed = ?2, files_completed = ?3,
                 current_file = NULL, speed_bytes_per_second = NULL, eta_seconds = NULL,
                 progress_phase = 'verifying', updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND status = 'verifying' AND state_version = ?6",
            params![
                next_version,
                to_required_i64(size_bytes)?,
                to_required_i64(file_count)?,
                changed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            next_version,
            "pull_manifest_verified",
            "{\"status\":\"verifying\"}",
            changed_at,
        )?;
        transaction.commit()?;
        self.task(task_id)
    }

    /// Atomically publishes a verified `ModelShip` snapshot, registers/reuses its
    /// physical managed object, and completes the local task using set-based SQL.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale task, incomplete manifest, model identity
    /// mismatch, or conflicting physical object.
    #[allow(clippy::too_many_lines)]
    pub fn complete_modelship_pull(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        completed_at: &str,
    ) -> Result<ModelId, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task = task_by_id(&transaction, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if task.kind != TaskKind::Pull
            || task.remote_peer_id.is_none()
            || task.status != TaskStatus::Verifying
            || task.state_version != expected_version
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        let TaskInput::ModelshipPull(details) = task_input_by_id(&transaction, task_id)? else {
            return Err(RegistryError::InvalidData(
                "remote task does not have ModelShip pull input".to_owned(),
            ));
        };
        let model_id = task.model_id.ok_or_else(|| {
            RegistryError::InvalidData("ModelShip pull task lost model binding".to_owned())
        })?;
        let model = model_by_id(&transaction, &model_id)?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
        let digest = model.content_digest.clone().ok_or_else(|| {
            RegistryError::InvalidData("ModelShip model is missing its content digest".to_owned())
        })?;
        let expected_identity = ModelIdentity::modelship(
            details.remote_peer_id,
            details.name,
            digest.clone(),
            details.storage_root.clone(),
        );
        if find_model_by_identity(&transaction, &expected_identity)?
            .is_none_or(|expected| expected.model_id != model_id)
        {
            return Err(RegistryError::IdentityConflict(model_id));
        }
        let (file_count, size_bytes, incomplete) =
            task_completion_aggregate(&transaction, task_id)?;
        if file_count == 0 || incomplete != 0 {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} manifest is not fully verified"
            )));
        }
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [model_id.as_str()],
        )?;
        transaction.execute(
            "INSERT INTO model_files (
                model_id, relative_path, size_bytes, checksum_kind, checksum_value, source_etag
             )
             SELECT ?1, relative_path, size_bytes, 'sha256', checksum_value, source_etag
             FROM task_files WHERE task_id = ?2 ORDER BY relative_path ASC",
            params![model_id.as_str(), task_id.as_str()],
        )?;
        let final_path = CanonicalPath::new(
            details
                .storage_root
                .as_path()
                .join("local")
                .join(digest.as_str()),
        )
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if final_path != model.final_path {
            return Err(RegistryError::InvalidData(
                "ModelShip final path differs from its managed object identity".to_owned(),
            ));
        }
        if let Some(object) = local_managed_object(&transaction, &details.storage_root, &digest)? {
            if object.final_path != final_path
                || !model_manifests_equal(&transaction, &model_id, &object.manifest_model_id)?
            {
                return Err(RegistryError::InvalidData(
                    "managed object conflicts with the verified ModelShip manifest".to_owned(),
                ));
            }
        } else {
            transaction.execute(
                "INSERT INTO local_managed_objects (
                    canonical_storage_root, content_digest, final_path,
                    manifest_model_id, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    details.storage_root.as_str(),
                    digest.as_str(),
                    final_path.as_str(),
                    model_id.as_str(),
                    completed_at,
                ],
            )?;
        }
        let next_version = expected_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
             SET status = 'completed', state_version = ?1, bytes_completed = ?2,
                 files_completed = ?3, current_file = NULL,
                 speed_bytes_per_second = NULL, eta_seconds = NULL,
                 progress_phase = 'completed', updated_at = ?4, finished_at = ?4,
                 heartbeat_at = NULL
             WHERE task_id = ?5 AND status = 'verifying' AND state_version = ?6",
            params![
                next_version,
                to_required_i64(size_bytes)?,
                to_required_i64(file_count)?,
                completed_at,
                task_id.as_str(),
                expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "UPDATE models
             SET state = 'ready', ready_at = coalesce(ready_at, ?1), removed_at = NULL,
                 latest_task_id = ?2, file_count = ?3, size_bytes = ?4,
                 updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?5",
            params![
                completed_at,
                task_id.as_str(),
                to_required_i64(file_count)?,
                to_required_i64(size_bytes)?,
                model_id.as_str(),
            ],
        )?;
        insert_event(
            &transaction,
            task_id,
            next_version,
            "task_completed",
            "{\"status\":\"completed\"}",
            completed_at,
        )?;
        transaction.commit()?;
        Ok(model_id)
    }

    /// Updates a running task heartbeat without changing its state version.
    ///
    /// # Errors
    ///
    /// Returns `StateConflict` when the task is terminal or changed concurrently.
    pub fn heartbeat_task(
        &mut self,
        task_id: &TaskId,
        expected_version: i64,
        heartbeat_at: &str,
    ) -> Result<(), RegistryError> {
        let changed = self.connection.execute(
            "UPDATE tasks SET heartbeat_at = ?1
             WHERE task_id = ?2 AND state_version = ?3
               AND status IN (
                   'resolving', 'downloading', 'copying', 'uploading', 'committing', 'verifying'
               )",
            params![heartbeat_at, task_id.as_str(), expected_version],
        )?;
        if changed == 1 {
            Ok(())
        } else {
            Err(RegistryError::StateConflict(task_id.clone()))
        }
    }

    /// Requeues all tasks left active by a previous daemon instance.
    ///
    /// This is the only Repository path that opens the schema recovery gate.
    /// Every recovered task retains its ID, increments its state version, and
    /// receives a durable `task_recovered` event in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns an error when any part of the recovery transaction fails.
    pub fn recover_active_tasks(
        &mut self,
        recovered_at: &str,
    ) -> Result<Vec<TaskRecord>, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active = query_tasks(
            &transaction,
            "SELECT * FROM tasks
             WHERE status IN (
                 'resolving', 'downloading', 'copying', 'uploading', 'committing', 'verifying'
             )
             ORDER BY created_at ASC, task_id ASC",
        )?;
        if active.is_empty() {
            transaction.commit()?;
            return Ok(Vec::new());
        }
        transaction.execute(
            "UPDATE registry_runtime SET recovery_mode = 1 WHERE singleton = 1",
            [],
        )?;
        for task in &active {
            let next_version = task.state_version + 1;
            let changed = transaction.execute(
                "UPDATE tasks
                 SET status = 'queued', state_version = ?1, updated_at = ?2,
                     heartbeat_at = NULL, finished_at = NULL,
                     error_code = NULL, error_message = NULL,
                     error_retryable = NULL, error_action = NULL
                 WHERE task_id = ?3 AND status = ?4 AND state_version = ?5",
                params![
                    next_version,
                    recovered_at,
                    task.task_id.as_str(),
                    task.status.as_str(),
                    task.state_version,
                ],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task.task_id.clone()));
            }
            let payload = format!("{{\"from\":\"{}\",\"to\":\"queued\"}}", task.status);
            insert_event(
                &transaction,
                &task.task_id,
                next_version,
                "task_recovered",
                &payload,
                recovered_at,
            )?;
        }
        transaction.execute(
            "UPDATE registry_runtime SET recovery_mode = 0 WHERE singleton = 1",
            [],
        )?;
        transaction.commit()?;
        active
            .into_iter()
            .map(|task| self.task(&task.task_id))
            .collect()
    }

    /// Returns durable events after one state version in sequence order.
    ///
    /// # Errors
    ///
    /// Returns an error when events cannot be decoded.
    pub fn task_events(
        &self,
        task_id: &TaskId,
        after_state_version: Option<i64>,
    ) -> Result<Vec<TaskEvent>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT event_seq, task_id, state_version, event_type, payload_json, created_at
             FROM task_events
             WHERE task_id = ?1 AND state_version > ?2
             ORDER BY event_seq ASC",
        )?;
        let rows = statement.query_map(
            params![task_id.as_str(), after_state_version.unwrap_or(-1)],
            |row| {
                Ok(TaskEvent {
                    event_seq: row.get(0)?,
                    task_id: parse_column(row, "task_id")?,
                    state_version: row.get(2)?,
                    event_type: row.get(3)?,
                    payload_json: row.get(4)?,
                    created_at: row.get(5)?,
                })
            },
        )?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Removes a versioned model batch in one transaction without touching
    /// any snapshot path or task history.
    ///
    /// # Errors
    ///
    /// Returns an error and rolls back the whole batch when any candidate is
    /// missing, stale, superseded, not ready, or has a related active task.
    pub fn remove_models_atomically(
        &mut self,
        candidates: &[RemovalCandidate],
        removed_at: &str,
    ) -> Result<Vec<RemovalResult>, RegistryError> {
        if candidates.is_empty() || removed_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "model removal batch and timestamp cannot be empty".to_owned(),
            ));
        }
        for (index, candidate) in candidates.iter().enumerate() {
            if candidates[..index]
                .iter()
                .any(|previous| previous.model_id == candidate.model_id)
            {
                return Err(RegistryError::InvalidData(format!(
                    "duplicate model removal candidate: {}",
                    candidate.model_id
                )));
            }
        }

        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active = query_active_tasks_with_inputs(&transaction)?;
        let mut models = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            let model = model_by_id(&transaction, &candidate.model_id)?
                .ok_or_else(|| RegistryError::ModelNotFound(candidate.model_id.clone()))?;
            if model.state_version != candidate.expected_version
                || model.state != ModelState::Ready
                || model.superseded_at.is_some()
            {
                return Err(RegistryError::ModelStateConflict(
                    candidate.model_id.clone(),
                ));
            }
            if let Some((task, _)) = active
                .iter()
                .find(|(task, input)| active_task_conflicts_model(task, input, &model))
            {
                return Err(RegistryError::RemovalTaskConflict {
                    model_id: candidate.model_id.clone(),
                    task_id: task.task_id.clone(),
                });
            }
            models.push(model);
        }

        let mut results = Vec::with_capacity(models.len());
        for model in models {
            let changed = model.removed_at.is_none();
            let timestamp = model
                .removed_at
                .clone()
                .unwrap_or_else(|| removed_at.to_owned());
            if changed {
                let updated = transaction.execute(
                    "UPDATE models
                     SET removed_at = ?1, updated_at = ?1, state_version = state_version + 1
                     WHERE model_id = ?2 AND state_version = ?3 AND state = 'ready'
                       AND removed_at IS NULL AND superseded_at IS NULL",
                    params![removed_at, model.model_id.as_str(), model.state_version],
                )?;
                if updated != 1 {
                    return Err(RegistryError::ModelStateConflict(model.model_id));
                }
            }
            results.push(RemovalResult {
                model,
                removed_at: timestamp,
                changed,
            });
        }
        transaction.commit()?;
        Ok(results)
    }

    /// Validates a removal batch without changing Registry state.
    ///
    /// # Errors
    ///
    /// Returns an error when any exact candidate is absent, stale, ineligible,
    /// duplicated, or conflicts with an active related task.
    pub fn validate_removal_candidates(
        &self,
        candidates: &[RemovalCandidate],
    ) -> Result<Vec<ModelRecord>, RegistryError> {
        if candidates.is_empty() {
            return Err(RegistryError::InvalidData(
                "model removal validation batch cannot be empty".to_owned(),
            ));
        }
        for (index, candidate) in candidates.iter().enumerate() {
            if candidates[..index]
                .iter()
                .any(|previous| previous.model_id == candidate.model_id)
            {
                return Err(RegistryError::InvalidData(format!(
                    "duplicate model removal candidate: {}",
                    candidate.model_id
                )));
            }
        }
        let active = query_active_tasks_with_inputs(&self.connection)?;
        candidates
            .iter()
            .map(|candidate| {
                let model = model_by_id(&self.connection, &candidate.model_id)?
                    .ok_or_else(|| RegistryError::ModelNotFound(candidate.model_id.clone()))?;
                if model.state_version != candidate.expected_version
                    || model.state != ModelState::Ready
                    || model.superseded_at.is_some()
                {
                    return Err(RegistryError::ModelStateConflict(
                        candidate.model_id.clone(),
                    ));
                }
                if let Some((task, _)) = active
                    .iter()
                    .find(|(task, input)| active_task_conflicts_model(task, input, &model))
                {
                    return Err(RegistryError::RemovalTaskConflict {
                        model_id: candidate.model_id.clone(),
                        task_id: task.task_id.clone(),
                    });
                }
                Ok(model)
            })
            .collect()
    }

    /// Returns the newest committed deletion intent for a task, if any.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent query or row decoding fails.
    pub fn committed_task_delete_intent(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<TaskDeleteIntent>, RegistryError> {
        query_task_delete_intent(
            &self.connection,
            "task_id = ?1 AND operation = 'task_delete' AND status = 'committed'",
            task_id.as_str(),
        )
    }

    /// Predicts the model-registration effect of deleting the current task.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is absent or its model relationship is invalid.
    pub fn task_delete_model_registration(
        &self,
        task_id: &TaskId,
    ) -> Result<ModelRegistrationAction, RegistryError> {
        let task = task_by_id(&self.connection, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        task_delete_model_registration(&self.connection, &task)
    }

    /// Reports transfer/receipt relationships that prohibit deleting this task.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is absent or its references cannot be read.
    pub fn task_delete_transfer_blocked(&self, task_id: &TaskId) -> Result<bool, RegistryError> {
        let task = self.task(task_id)?;
        Ok(matches!(
            receive_task_deletion(&self.connection, &task)?,
            ReceiveTaskDeletion::Protected
        ))
    }

    /// Returns the model's current latest task for task-delete plan guards.
    ///
    /// # Errors
    ///
    /// Returns an error when the task or its bound model is absent or cannot
    /// be decoded.
    pub fn task_delete_model_latest_task_id(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<TaskId>, RegistryError> {
        let task = task_by_id(&self.connection, task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        let Some(model_id) = task.model_id else {
            return Ok(None);
        };
        let model = model_by_id(&self.connection, &model_id)?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
        Ok(model.latest_task_id)
    }

    /// Returns the unfinished deletion intent for a task, if any.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent query or row decoding fails.
    pub fn unfinished_task_delete_intent(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<TaskDeleteIntent>, RegistryError> {
        query_task_delete_intent(
            &self.connection,
            "task_id = ?1 AND operation = 'task_delete' AND status <> 'committed'",
            task_id.as_str(),
        )
    }

    /// Returns every non-committed task-delete or staging-GC intent for startup recovery.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent query or row decoding fails.
    pub fn unfinished_delete_intents(&self) -> Result<Vec<TaskDeleteIntent>, RegistryError> {
        let mut statement = self.connection.prepare(
            "SELECT * FROM task_delete_intents
             WHERE status <> 'committed' ORDER BY created_at ASC, intent_id ASC",
        )?;
        let rows = statement.query_map([], row_to_task_delete_intent)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Returns whether another unfinished intent owns a staging identity.
    ///
    /// # Errors
    ///
    /// Returns an error when the staging-identity query fails.
    pub fn has_unfinished_staging_intent(
        &self,
        storage_root: &CanonicalPath,
        staging_key: &str,
    ) -> Result<bool, RegistryError> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM task_delete_intents
                    WHERE storage_root = ?1 AND staging_key = ?2 AND status <> 'committed'
                )",
                params![storage_root.as_str(), staging_key],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// Persists phase A of a task deletion or staging GC operation.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid intent, stale task, child task, or failed transaction.
    pub fn prepare_delete_intent(
        &mut self,
        intent: &NewTaskDeleteIntent,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        validate_new_delete_intent(intent)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(task_id) = &intent.task_id {
            let task = task_by_id(&transaction, task_id)?
                .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
            if Some(task.status) != intent.task_state
                || Some(task.state_version) != intent.task_state_version
            {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
            let child_count: i64 = transaction.query_row(
                "SELECT count(*) FROM tasks WHERE parent_task_id = ?1",
                [task_id.as_str()],
                |row| row.get(0),
            )?;
            if child_count != 0 {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
        }
        transaction.execute(
            "INSERT INTO task_delete_intents (
                intent_id, operation, task_id, storage_root, staging_key, staging_path,
                task_state, task_state_version, staging_existed, staging_action,
                staging_bytes_deleted, model_registration, plan_digest, status, attempts,
                last_error_code, last_error_message, created_at, updated_at, completed_at
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                0, ?11, ?12, 'prepared', 0, NULL, NULL, ?13, ?13, NULL
             )",
            params![
                intent.intent_id.as_str(),
                intent.operation.as_str(),
                intent.task_id.as_ref().map(TaskId::as_str),
                intent.storage_root.as_ref().map(CanonicalPath::as_str),
                intent.staging_key,
                intent.staging_path.as_ref().map(CanonicalPath::as_str),
                intent.task_state.map(TaskStatus::as_str),
                intent.task_state_version,
                intent.staging_existed,
                intent.staging_action.as_str(),
                intent
                    .model_registration
                    .map(ModelRegistrationAction::as_str),
                intent.plan_digest,
                intent.created_at,
            ],
        )?;
        transaction.commit()?;
        self.delete_intent(&intent.intent_id)
    }

    /// Marks an intent as actively deleting files and increments its attempt count.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent is absent, committed, or cannot be updated.
    pub fn mark_delete_intent_deleting(
        &mut self,
        intent_id: &DeleteIntentId,
        updated_at: &str,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        let changed = self.connection.execute(
            "UPDATE task_delete_intents
             SET status = 'deleting_files', attempts = attempts + 1,
                 last_error_code = NULL, last_error_message = NULL, updated_at = ?1
             WHERE intent_id = ?2 AND status IN ('prepared', 'deleting_files', 'failed')",
            params![updated_at, intent_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(format!(
                "delete intent {intent_id} is not ready for file deletion"
            )));
        }
        self.delete_intent(intent_id)
    }

    /// Persists the completed physical phase before the Registry commit.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid byte count, intent state, or failed update.
    pub fn mark_delete_intent_files_deleted(
        &mut self,
        intent_id: &DeleteIntentId,
        action: StagingAction,
        staging_existed: bool,
        bytes_deleted: u64,
        updated_at: &str,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        let changed = self.connection.execute(
            "UPDATE task_delete_intents
             SET status = 'files_deleted', staging_action = ?1, staging_existed = ?2,
                 staging_bytes_deleted = ?3, updated_at = ?4,
                 last_error_code = NULL, last_error_message = NULL
             WHERE intent_id = ?5 AND status IN ('deleting_files', 'files_deleted')",
            params![
                action.as_str(),
                staging_existed,
                to_required_i64(bytes_deleted)?,
                updated_at,
                intent_id.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(format!(
                "delete intent {intent_id} did not complete its physical phase"
            )));
        }
        self.delete_intent(intent_id)
    }

    /// Records a recoverable intent failure without deleting Registry history.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent is absent, committed, or cannot be updated.
    pub fn fail_delete_intent(
        &mut self,
        intent_id: &DeleteIntentId,
        code: ErrorCode,
        message: &str,
        updated_at: &str,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        let changed = self.connection.execute(
            "UPDATE task_delete_intents
             SET status = 'failed', last_error_code = ?1, last_error_message = ?2,
                 updated_at = ?3, completed_at = NULL
             WHERE intent_id = ?4 AND status <> 'committed'",
            params![code.as_str(), message, updated_at, intent_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(format!(
                "delete intent {intent_id} cannot be marked failed"
            )));
        }
        self.delete_intent(intent_id)
    }

    /// Commits a staging-only GC intent after its physical phase succeeds.
    ///
    /// # Errors
    ///
    /// Returns an error when the GC intent is not ready or cannot be committed.
    pub fn commit_staging_gc_intent(
        &mut self,
        intent_id: &DeleteIntentId,
        completed_at: &str,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        let changed = self.connection.execute(
            "UPDATE task_delete_intents
             SET status = 'committed', updated_at = ?1, completed_at = ?1
             WHERE intent_id = ?2 AND operation = 'staging_gc' AND status = 'files_deleted'",
            params![completed_at, intent_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(format!(
                "staging GC intent {intent_id} is not ready to commit"
            )));
        }
        self.delete_intent(intent_id)
    }

    /// Atomically revalidates and deletes one task plus its cascade-owned records.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent or task changed, or the transaction fails.
    pub fn commit_task_delete(
        &mut self,
        intent_id: &DeleteIntentId,
        expected_plan_digest: &str,
        expected_model_latest_task_id: Option<&TaskId>,
        completed_at: &str,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let intent = delete_intent_by_id(&transaction, intent_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("delete intent {intent_id} is missing"))
        })?;
        if intent.operation != DeleteOperation::TaskDelete
            || intent.status != DeleteIntentStatus::FilesDeleted
            || intent.plan_digest != expected_plan_digest
        {
            return Err(RegistryError::InvalidData(format!(
                "delete intent {intent_id} is not ready to commit"
            )));
        }
        let task_id = intent.task_id.clone().ok_or_else(|| {
            RegistryError::InvalidData(format!("delete intent {intent_id} has no task"))
        })?;
        let task = task_by_id(&transaction, &task_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;
        if Some(task.status) != intent.task_state
            || Some(task.state_version) != intent.task_state_version
            || !matches!(task.status, TaskStatus::Failed | TaskStatus::Canceled)
        {
            return Err(RegistryError::StateConflict(task_id));
        }
        let actual_model_latest_task_id = if let Some(model_id) = &task.model_id {
            let model = model_by_id(&transaction, model_id)?
                .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
            model.latest_task_id
        } else {
            None
        };
        if actual_model_latest_task_id.as_ref() != expected_model_latest_task_id {
            return Err(RegistryError::StateConflict(task.task_id));
        }
        let child_count: i64 = transaction.query_row(
            "SELECT count(*) FROM tasks WHERE parent_task_id = ?1",
            [task.task_id.as_str()],
            |row| row.get(0),
        )?;
        if child_count != 0 {
            return Err(RegistryError::StateConflict(task.task_id));
        }

        let actual_registration = task_delete_model_registration(&transaction, &task)?;
        if Some(actual_registration) != intent.model_registration {
            return Err(RegistryError::StateConflict(task.task_id));
        }
        detach_receive_task_for_delete(&transaction, &task, completed_at)?;
        let remove_model = update_model_before_task_delete(
            &transaction,
            &task,
            actual_registration,
            completed_at,
        )?;
        let changed = transaction.execute(
            "DELETE FROM tasks WHERE task_id = ?1 AND state_version = ?2
               AND status IN ('failed', 'canceled')",
            params![task.task_id.as_str(), task.state_version],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task.task_id));
        }
        if let Some(model_id) = remove_model {
            let changed = transaction.execute(
                "DELETE FROM models WHERE model_id = ?1 AND latest_task_id IS NULL",
                [model_id.as_str()],
            )?;
            if changed != 1 {
                return Err(RegistryError::ModelStateConflict(model_id));
            }
        }
        let changed = transaction.execute(
            "UPDATE task_delete_intents
             SET status = 'committed', updated_at = ?1, completed_at = ?1
             WHERE intent_id = ?2 AND status = 'files_deleted'",
            params![completed_at, intent_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(format!(
                "delete intent {intent_id} changed during commit"
            )));
        }
        transaction.commit()?;
        self.delete_intent(intent_id)
    }

    /// Returns one intent by its durable identity.
    ///
    /// # Errors
    ///
    /// Returns an error when the intent is absent or its row cannot be decoded.
    pub fn delete_intent(
        &self,
        intent_id: &DeleteIntentId,
    ) -> Result<TaskDeleteIntent, RegistryError> {
        delete_intent_by_id(&self.connection, intent_id)?.ok_or_else(|| {
            RegistryError::InvalidData(format!("delete intent {intent_id} is missing"))
        })
    }

    /// Marks a model removed using optimistic locking.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is absent, stale, or cannot be updated.
    pub fn mark_removed(
        &mut self,
        model_id: &ModelId,
        expected_version: i64,
        removed_at: &str,
    ) -> Result<i64, RegistryError> {
        update_lifecycle_marker(
            &mut self.connection,
            model_id,
            expected_version,
            "removed_at",
            removed_at,
        )
    }

    /// Clears a removed marker using optimistic locking.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is absent, stale, superseded, or not
    /// ready.
    pub fn restore_removed(
        &mut self,
        model_id: &ModelId,
        expected_version: i64,
        restored_at: &str,
    ) -> Result<i64, RegistryError> {
        let changed = self.connection.execute(
            "UPDATE models
             SET removed_at = NULL, updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?2 AND state_version = ?3 AND state = 'ready'
               AND removed_at IS NOT NULL AND superseded_at IS NULL",
            params![restored_at, model_id.as_str(), expected_version],
        )?;
        if changed == 1 {
            Ok(expected_version + 1)
        } else if model_by_id(&self.connection, model_id)?.is_some() {
            Err(RegistryError::ModelStateConflict(model_id.clone()))
        } else {
            Err(RegistryError::ModelNotFound(model_id.clone()))
        }
    }

    /// Marks a model superseded without changing its removed marker.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is absent, stale, or cannot be updated.
    pub fn mark_superseded(
        &mut self,
        model_id: &ModelId,
        expected_version: i64,
        superseded_at: &str,
    ) -> Result<i64, RegistryError> {
        update_lifecycle_marker(
            &mut self.connection,
            model_id,
            expected_version,
            "superseded_at",
            superseded_at,
        )
    }
}

fn validate_new_delete_intent(intent: &NewTaskDeleteIntent) -> Result<(), RegistryError> {
    let digest_valid = intent.plan_digest.len() == 64
        && intent
            .plan_digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'));
    let staging_fields_match = match (
        &intent.storage_root,
        &intent.staging_key,
        &intent.staging_path,
        intent.staging_action,
    ) {
        (None, None, None, StagingAction::NotApplicable) => true,
        (Some(_), Some(key), Some(_), action) => {
            action != StagingAction::NotApplicable
                && !key.is_empty()
                && key != "."
                && key != ".."
                && !key.contains('/')
        }
        _ => false,
    };
    let operation_fields_match = match intent.operation {
        DeleteOperation::TaskDelete => {
            intent.task_id.is_some()
                && matches!(
                    intent.task_state,
                    Some(TaskStatus::Failed | TaskStatus::Canceled)
                )
                && intent
                    .task_state_version
                    .is_some_and(|version| version >= 0)
                && intent.model_registration.is_some()
        }
        DeleteOperation::StagingGc => {
            intent.task_id.is_none()
                && intent.task_state.is_none()
                && intent.task_state_version.is_none()
                && intent.model_registration.is_none()
                && intent.storage_root.is_some()
        }
    };
    if intent.created_at.is_empty()
        || !digest_valid
        || !staging_fields_match
        || !operation_fields_match
    {
        return Err(RegistryError::InvalidData(
            "invalid task deletion intent".to_owned(),
        ));
    }
    Ok(())
}

fn query_task_delete_intent(
    connection: &Connection,
    predicate: &str,
    value: &str,
) -> Result<Option<TaskDeleteIntent>, RegistryError> {
    let sql = format!(
        "SELECT * FROM task_delete_intents WHERE {predicate} \
         ORDER BY created_at DESC, intent_id DESC LIMIT 1"
    );
    connection
        .query_row(&sql, [value], row_to_task_delete_intent)
        .optional()
        .map_err(Into::into)
}

fn delete_intent_by_id(
    connection: &Connection,
    intent_id: &DeleteIntentId,
) -> Result<Option<TaskDeleteIntent>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM task_delete_intents WHERE intent_id = ?1",
            [intent_id.as_str()],
            row_to_task_delete_intent,
        )
        .optional()
        .map_err(Into::into)
}

fn row_to_task_delete_intent(row: &Row<'_>) -> rusqlite::Result<TaskDeleteIntent> {
    Ok(TaskDeleteIntent {
        intent_id: parse_column(row, "intent_id")?,
        operation: parse_column(row, "operation")?,
        task_id: parse_optional_column(row, "task_id")?,
        storage_root: parse_optional_path(row, "storage_root")?,
        staging_key: row.get("staging_key")?,
        staging_path: parse_optional_path(row, "staging_path")?,
        task_state: parse_optional_column(row, "task_state")?,
        task_state_version: row.get("task_state_version")?,
        staging_existed: row.get("staging_existed")?,
        staging_action: parse_column(row, "staging_action")?,
        staging_bytes_deleted: nonnegative_integer(row, "staging_bytes_deleted")?,
        model_registration: parse_optional_column(row, "model_registration")?,
        plan_digest: row.get("plan_digest")?,
        status: parse_column(row, "status")?,
        attempts: nonnegative_integer(row, "attempts")?,
        last_error_code: row.get("last_error_code")?,
        last_error_message: row.get("last_error_message")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        completed_at: row.get("completed_at")?,
    })
}

fn task_delete_model_registration(
    connection: &Connection,
    task: &TaskRecord,
) -> Result<ModelRegistrationAction, RegistryError> {
    let Some(model_id) = &task.model_id else {
        return Ok(ModelRegistrationAction::NotPresent);
    };
    let model = model_by_id(connection, model_id)?
        .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
    if model.latest_task_id.as_ref() != Some(&task.task_id) {
        return Ok(ModelRegistrationAction::Kept);
    }
    let other_tasks: i64 = connection.query_row(
        "SELECT count(*) FROM tasks WHERE model_id = ?1 AND task_id <> ?2",
        params![model_id.as_str(), task.task_id.as_str()],
        |row| row.get(0),
    )?;
    let model_files: i64 = connection.query_row(
        "SELECT count(*) FROM model_files WHERE model_id = ?1",
        [model_id.as_str()],
        |row| row.get(0),
    )?;
    let temporary = other_tasks == 0
        && model_files == 0
        && model.state != ModelState::Ready
        && model.ready_at.is_none()
        && model.removed_at.is_none()
        && model.superseded_at.is_none();
    Ok(if temporary {
        ModelRegistrationAction::Removed
    } else {
        ModelRegistrationAction::Kept
    })
}

fn detach_receive_task_for_delete(
    transaction: &Transaction<'_>,
    task: &TaskRecord,
    changed_at: &str,
) -> Result<(), RegistryError> {
    match receive_task_deletion(transaction, task)? {
        ReceiveTaskDeletion::Unreferenced => {}
        ReceiveTaskDeletion::Protected => {
            return Err(RegistryError::StateConflict(task.task_id.clone()));
        }
        ReceiveTaskDeletion::Precommit(transfer_id) => {
            transaction.execute(
                "DELETE FROM transfer_manifest_pages WHERE transfer_id = ?1",
                [transfer_id.as_str()],
            )?;
            transaction.execute(
                "DELETE FROM transfer_files WHERE transfer_id = ?1",
                [transfer_id.as_str()],
            )?;
            let changed = transaction.execute(
                "UPDATE transfer_sessions SET current_receive_task_id = NULL,
                     manifest_pages_received = 0,
                     lifecycle_state = CASE WHEN lifecycle_state = 'expired' THEN 'expired' ELSE 'canceled' END,
                     error_code = NULL, error_message = NULL, updated_at = ?1
                 WHERE transfer_id = ?2 AND current_receive_task_id = ?3
                   AND commit_decided_at IS NULL AND receipt_task_id IS NULL",
                params![changed_at, transfer_id.as_str(), task.task_id.as_str()],
            )?;
            if changed != 1 {
                return Err(RegistryError::StateConflict(task.task_id.clone()));
            }
        }
    }
    Ok(())
}

fn receive_task_deletion(
    connection: &Connection,
    task: &TaskRecord,
) -> Result<ReceiveTaskDeletion, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT * FROM transfer_sessions WHERE current_receive_task_id = ?1 OR receipt_task_id = ?1",
    )?;
    let mut references = statement.query_map([task.task_id.as_str()], row_to_transfer)?;
    let Some(transfer) = references.next().transpose()? else {
        return Ok(ReceiveTaskDeletion::Unreferenced);
    };
    if references.next().transpose()?.is_some()
        || task.kind != TaskKind::Receive
        || !matches!(task.status, TaskStatus::Failed | TaskStatus::Canceled)
        || transfer.receipt_task_id.is_some()
        || transfer.commit_decided_at.is_some()
        || !matches!(
            transfer.lifecycle_state,
            TransferLifecycleState::Active
                | TransferLifecycleState::Canceled
                | TransferLifecycleState::Expired
        )
    {
        return Ok(ReceiveTaskDeletion::Protected);
    }
    let TaskInput::ModelshipReceive(details) = task_input_by_id(connection, &task.task_id)? else {
        return Ok(ReceiveTaskDeletion::Protected);
    };
    if details.transfer_id != transfer.transfer_id
        || details.operation_id != transfer.operation_id
        || details.remote_peer_id != transfer.owner_node_id
        || details.storage_root != transfer.canonical_storage_root
        || details.content_digest != transfer.content_digest
    {
        return Ok(ReceiveTaskDeletion::Protected);
    }
    Ok(ReceiveTaskDeletion::Precommit(transfer.transfer_id))
}

fn update_model_before_task_delete(
    transaction: &Transaction<'_>,
    task: &TaskRecord,
    registration: ModelRegistrationAction,
    changed_at: &str,
) -> Result<Option<ModelId>, RegistryError> {
    let Some(model_id) = &task.model_id else {
        return Ok(None);
    };
    let model = model_by_id(transaction, model_id)?
        .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
    if model.latest_task_id.as_ref() != Some(&task.task_id) {
        return Ok(None);
    }
    if registration == ModelRegistrationAction::Removed {
        let changed = transaction.execute(
            "UPDATE models SET latest_task_id = NULL, updated_at = ?1,
                 state_version = state_version + 1
             WHERE model_id = ?2 AND latest_task_id = ?3",
            params![changed_at, model_id.as_str(), task.task_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::ModelStateConflict(model_id.clone()));
        }
        return Ok(Some(model_id.clone()));
    }

    let replacement = transaction
        .query_row(
            "SELECT * FROM tasks
             WHERE model_id = ?1 AND task_id <> ?2
               AND status IN ('completed', 'failed', 'canceled')
             ORDER BY CASE status WHEN 'completed' THEN 0 ELSE 1 END,
                      updated_at DESC, task_id DESC LIMIT 1",
            params![model_id.as_str(), task.task_id.as_str()],
            row_to_task,
        )
        .optional()?;
    let (latest_task_id, restore_ready, ready_at) =
        replacement
            .as_ref()
            .map_or((None, false, None), |replacement| {
                (
                    Some(replacement.task_id.as_str()),
                    replacement.status == TaskStatus::Completed,
                    replacement.finished_at.as_deref(),
                )
            });
    let next_state = if restore_ready || model.state == ModelState::Ready {
        ModelState::Ready
    } else {
        ModelState::Failed
    };
    let next_ready_at = if next_state == ModelState::Ready {
        model.ready_at.as_deref().or(ready_at).or(Some(changed_at))
    } else {
        None
    };
    let changed = transaction.execute(
        "UPDATE models
         SET latest_task_id = ?1, state = ?2, ready_at = ?3, updated_at = ?4,
             state_version = state_version + 1
         WHERE model_id = ?5 AND latest_task_id = ?6",
        params![
            latest_task_id,
            next_state.as_str(),
            next_ready_at,
            changed_at,
            model_id.as_str(),
            task.task_id.as_str(),
        ],
    )?;
    if changed != 1 {
        return Err(RegistryError::ModelStateConflict(model_id.clone()));
    }
    Ok(None)
}

fn validate_existing_schema(path: &Path) -> Result<(), RegistryError> {
    let connection = open_read_only(path)?;
    let application_id: i64 = connection
        .query_row("PRAGMA application_id", [], |row| row.get(0))
        .map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
    let user_version: i64 = connection
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
    let metadata = connection
        .query_row(
            "SELECT schema_version, schema_fingerprint
             FROM registry_metadata WHERE singleton = 1",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional();
    let metadata = match metadata {
        Ok(metadata) => metadata,
        Err(rusqlite::Error::SqliteFailure(_, _)) => None,
        Err(source) => {
            return Err(RegistryError::Open {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let quick_check = connection
        .query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0))
        .map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
    let identity_valid = application_id == APPLICATION_ID && user_version == USER_VERSION;
    if !metadata.as_ref().is_some_and(|(version, fingerprint)| {
        version == SCHEMA_VERSION
            && fingerprint == SCHEMA_FINGERPRINT
            && identity_valid
            && quick_check == "ok"
    }) {
        let found = metadata.map(|(version, fingerprint)| {
            format!(
                "version={version}, fingerprint={fingerprint}, application_id={application_id}, user_version={user_version}, quick_check={quick_check}"
            )
        });
        return Err(RegistryError::SchemaMismatch { found });
    }
    Ok(())
}

fn open_read_only(path: &Path) -> Result<Connection, RegistryError> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|source| RegistryError::Open {
        path: path.to_path_buf(),
        source,
    })?;
    connection
        .busy_timeout(BUSY_TIMEOUT)
        .map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
    Ok(connection)
}

fn require_exact_identity(
    connection: &Connection,
    expected_fingerprint: &str,
) -> Result<(), RegistryError> {
    let application_id: i64 =
        connection.query_row("PRAGMA application_id", [], |row| row.get(0))?;
    let user_version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    let metadata: Option<(String, String)> = connection
        .query_row(
            "SELECT schema_version, schema_fingerprint
             FROM registry_metadata WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if application_id != APPLICATION_ID
        || user_version != USER_VERSION
        || metadata != Some((SCHEMA_VERSION.to_owned(), expected_fingerprint.to_owned()))
    {
        return Err(RegistryError::SchemaMismatch {
            found: metadata.map(|(version, fingerprint)| {
                format!(
                    "version={version}, fingerprint={fingerprint}, \
                     application_id={application_id}, user_version={user_version}"
                )
            }),
        });
    }
    Ok(())
}

fn require_database_check(
    connection: &Connection,
    name: &str,
    sql: &str,
) -> Result<(), RegistryError> {
    let mut statement = connection.prepare(sql)?;
    let results = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    if results.as_slice() == ["ok"] {
        Ok(())
    } else {
        Err(RegistryError::ConsistencyCheck(format!(
            "{name} returned {results:?}"
        )))
    }
}

fn require_no_foreign_key_violations(connection: &Connection) -> Result<(), RegistryError> {
    let mut statement = connection.prepare("PRAGMA foreign_key_check")?;
    let mut rows = statement.query([])?;
    if let Some(row) = rows.next()? {
        let table: String = row.get(0)?;
        let row_id: Option<i64> = row.get(1)?;
        return Err(RegistryError::ConsistencyCheck(format!(
            "foreign_key_check found table={table}, rowid={row_id:?}"
        )));
    }
    Ok(())
}

fn digest_frame(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u64).to_be_bytes());
    digest.update(value);
}

fn digest_optional_frame(digest: &mut Sha256, value: Option<&[u8]>) {
    match value {
        Some(value) => {
            digest.update([1]);
            digest_frame(digest, value);
        }
        None => digest.update([0]),
    }
}

fn digest_remote_catalog_model(
    digest: &mut Sha256,
    model: &ModelRecord,
    content_digest: &ContentDigest,
) -> Result<(), RegistryError> {
    digest_frame(digest, model.model_id.as_str().as_bytes());
    digest_frame(digest, remote_catalog_model_name(model)?.as_bytes());
    digest_frame(digest, model.source.as_str().as_bytes());
    digest_frame(digest, model.resolved_revision.as_bytes());
    digest_frame(digest, content_digest.as_str().as_bytes());
    digest_optional_frame(
        digest,
        model
            .latest_task_id
            .as_ref()
            .map(|value| value.as_str().as_bytes()),
    );
    digest_optional_frame(
        digest,
        model
            .source_peer_id
            .as_ref()
            .map(|value| value.as_str().as_bytes()),
    );
    digest_optional_frame(
        digest,
        model.source_ip_at_transfer.as_deref().map(str::as_bytes),
    );
    digest_optional_frame(digest, model.source_endpoint.as_deref().map(str::as_bytes));
    let remote_origin = model
        .remote_origin
        .as_ref()
        .map(serde_json::to_vec)
        .transpose()
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    digest_optional_frame(digest, remote_origin.as_deref());
    let size_bytes = model.size_bytes.map(u64::to_be_bytes);
    let file_count = model.file_count.map(u64::to_be_bytes);
    digest_optional_frame(digest, size_bytes.as_ref().map(|value| &value[..]));
    digest_optional_frame(digest, file_count.as_ref().map(|value| &value[..]));
    digest_frame(digest, model.created_at.as_bytes());
    digest_frame(digest, model.updated_at.as_bytes());
    Ok(())
}

/// Returns the stable public name exported by the remote catalog.
///
/// Hub-backed rows retain their repository-only `display_name` for existing local views, while
/// the remote contract identifies them by the unambiguous `namespace/repository` name.
///
/// # Errors
///
/// Returns an error when a Registry row contains only one Hub identity component.
pub fn remote_catalog_model_name(model: &ModelRecord) -> Result<String, RegistryError> {
    match (model.namespace.as_deref(), model.repository.as_deref()) {
        (Some(namespace), Some(repository)) => Ok(format!("{namespace}/{repository}")),
        (None, None) => Ok(model.display_name.clone()),
        _ => Err(RegistryError::InvalidData(
            "remote catalog model has a partial Hub identity".to_owned(),
        )),
    }
}

fn remote_catalog_content_digest(
    connection: &Connection,
    model: &ModelRecord,
) -> Result<Option<ContentDigest>, RegistryError> {
    let (Some(expected_file_count), Some(expected_size)) = (model.file_count, model.size_bytes)
    else {
        return Ok(None);
    };
    let mut statement = connection.prepare(
        "SELECT relative_path, size_bytes, checksum_kind, checksum_value
         FROM model_files WHERE model_id = ?1 ORDER BY relative_path ASC",
    )?;
    let mut rows = statement.query([model.model_id.as_str()])?;
    let mut builder = ContentDigestBuilder::new();
    let mut file_index = 0_u64;
    while let Some(row) = rows.next()? {
        let checksum_kind: ChecksumKind = parse_column(row, "checksum_kind")?;
        let checksum = row.get::<_, Option<String>>("checksum_value")?;
        if checksum_kind != ChecksumKind::Sha256 {
            return Ok(None);
        }
        let Some(sha256) = checksum else {
            return Ok(None);
        };
        let item = RemoteManifestFile {
            file_index,
            relative_path: row.get("relative_path")?,
            size_bytes: nonnegative_integer(row, "size_bytes")?,
            sha256,
        };
        if builder.push(&item).is_err() {
            return Ok(None);
        }
        file_index = file_index
            .checked_add(1)
            .ok_or_else(|| RegistryError::InvalidData("model file count overflow".to_owned()))?;
    }
    if file_index != expected_file_count {
        return Ok(None);
    }
    Ok(builder
        .finish(
            expected_file_count,
            expected_size,
            model.content_digest.as_ref(),
        )
        .ok())
}

fn configure_connection(connection: &Connection, path: &Path) -> Result<(), RegistryError> {
    connection
        .busy_timeout(BUSY_TIMEOUT)
        .and_then(|()| {
            connection.execute_batch("PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL;")
        })
        .map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
    connection
        .create_scalar_function(
            "modelship_nfkc_casefold",
            1,
            FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
            |context| {
                // Remote pull inputs have no Hub namespace/repository fields.
                // Preserve NULL when mixed-source queries evaluate those fields.
                let value = context.get::<Option<String>>(0)?;
                Ok(value.map(|value| super::request::nfkc_casefold(&value)))
            },
        )
        .map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })
}

fn initialize_fresh_schema(connection: &mut Connection) -> Result<(), RegistryError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(SCHEMA)?;
    require_exact_identity(&transaction, SCHEMA_FINGERPRINT)?;
    require_database_check(&transaction, "fresh quick_check", "PRAGMA quick_check")?;
    require_database_check(
        &transaction,
        "fresh integrity_check",
        "PRAGMA integrity_check",
    )?;
    require_no_foreign_key_violations(&transaction)?;
    transaction.commit()?;
    Ok(())
}

#[cfg(unix)]
fn set_private_registry_permissions(path: &Path) -> Result<(), RegistryError> {
    use std::os::unix::fs::PermissionsExt as _;

    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
        RegistryError::Permissions {
            path: path.to_path_buf(),
            source,
        }
    })
}

#[cfg(not(unix))]
fn set_private_registry_permissions(_path: &Path) -> Result<(), RegistryError> {
    Ok(())
}

fn tls_mode_name(mode: TlsMode) -> &'static str {
    match mode {
        TlsMode::SelfSigned => "self_signed",
        TlsMode::Provided => "provided",
    }
}

fn endpoint_trust_mode_name(mode: EndpointTrustMode) -> &'static str {
    match mode {
        EndpointTrustMode::PublicPki => "public_pki",
        EndpointTrustMode::PrivateCa => "private_ca",
        EndpointTrustMode::PinnedSpki => "pinned_spki",
    }
}

fn client_revocation_state_name(state: ClientRevocationState) -> &'static str {
    match state {
        ClientRevocationState::NotNeeded => "not_needed",
        ClientRevocationState::Pending => "pending",
        ClientRevocationState::Revoked => "revoked",
        ClientRevocationState::Expired => "expired",
    }
}

fn insert_or_verify_remote_identity(
    transaction: &Transaction<'_>,
    identity: &RemoteIdentityRecord,
) -> Result<(), RegistryError> {
    transaction.execute(
        "INSERT INTO remote_identity (
            singleton, node_id, node_public_key, private_key_ref, created_at
         ) VALUES (1, ?1, ?2, ?3, ?4)
         ON CONFLICT(singleton) DO NOTHING",
        params![
            identity.node_id.as_str(),
            identity.node_public_key,
            identity.private_key_ref,
            identity.created_at,
        ],
    )?;
    let persisted = transaction.query_row(
        "SELECT node_id, node_public_key, private_key_ref, created_at
         FROM remote_identity WHERE singleton = 1",
        [],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        },
    )?;
    if persisted
        != (
            identity.node_id.to_string(),
            identity.node_public_key.clone(),
            identity.private_key_ref.clone(),
            identity.created_at.clone(),
        )
    {
        return Err(RegistryError::InvalidData(
            "persisted remote identity differs from the requested identity".to_owned(),
        ));
    }
    Ok(())
}

fn upsert_remote_peer_row(
    transaction: &Transaction<'_>,
    peer: &RemotePeerRecord,
) -> Result<(), RegistryError> {
    let existing_key: Option<String> = transaction
        .query_row(
            "SELECT node_public_key FROM remote_peers WHERE node_id = ?1",
            [peer.node_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing_key
        .as_deref()
        .is_some_and(|key| key != peer.node_public_key)
    {
        return Err(RegistryError::InvalidData(
            "remote node public key changed for an existing identity".to_owned(),
        ));
    }
    transaction.execute(
        "INSERT INTO remote_peers (
            node_id, node_public_key, alias, last_observed_ip, catalog_generation,
            created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(node_id) DO UPDATE SET
            alias = COALESCE(excluded.alias, remote_peers.alias),
            last_observed_ip = COALESCE(excluded.last_observed_ip, remote_peers.last_observed_ip),
            catalog_generation = MAX(remote_peers.catalog_generation, excluded.catalog_generation),
            updated_at = excluded.updated_at",
        params![
            peer.node_id.as_str(),
            peer.node_public_key,
            peer.alias,
            peer.last_observed_ip,
            to_required_i64(peer.catalog_generation)?,
            peer.created_at,
            peer.updated_at,
        ],
    )?;
    Ok(())
}

fn upsert_remote_endpoint_row(
    transaction: &Transaction<'_>,
    endpoint: &RemoteEndpointRecord,
    bump_generation: bool,
) -> Result<bool, RegistryError> {
    let existing_owner: Option<String> = transaction
        .query_row(
            "SELECT peer_node_id FROM remote_endpoints
             WHERE normalized_url = ?1 AND peer_node_id <> ?2 LIMIT 1",
            params![endpoint.normalized_url, endpoint.peer_node_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing_owner.is_some() {
        return Err(RegistryError::InvalidData(
            "remote endpoint is already bound to another peer".to_owned(),
        ));
    }
    let previous: Option<RemoteEndpointSnapshot> = transaction
        .query_row(
            "SELECT preferred, trust_mode, trust_ref, tls_spki_sha256,
                    last_verified_ip, verified_at
             FROM remote_endpoints
             WHERE peer_node_id = ?1 AND normalized_url = ?2",
            params![endpoint.peer_node_id.as_str(), endpoint.normalized_url],
            |row| {
                Ok(RemoteEndpointSnapshot {
                    preferred: row.get(0)?,
                    trust_mode: row.get(1)?,
                    trust_ref: row.get(2)?,
                    tls_spki_sha256: row.get(3)?,
                    last_verified_ip: row.get(4)?,
                    verified_at: row.get(5)?,
                })
            },
        )
        .optional()?;
    if endpoint.preferred {
        transaction.execute(
            "UPDATE remote_endpoints SET preferred = 0
             WHERE peer_node_id = ?1 AND preferred = 1 AND normalized_url <> ?2",
            params![endpoint.peer_node_id.as_str(), endpoint.normalized_url],
        )?;
    }
    transaction.execute(
        "INSERT INTO remote_endpoints (
            endpoint_id, peer_node_id, normalized_url, preferred, trust_mode, trust_ref,
            tls_spki_sha256, last_verified_ip, verified_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(peer_node_id, normalized_url) DO UPDATE SET
            preferred = excluded.preferred,
            trust_mode = excluded.trust_mode,
            trust_ref = excluded.trust_ref,
            tls_spki_sha256 = excluded.tls_spki_sha256,
            last_verified_ip = excluded.last_verified_ip,
            verified_at = excluded.verified_at",
        params![
            endpoint.endpoint_id,
            endpoint.peer_node_id.as_str(),
            endpoint.normalized_url,
            endpoint.preferred,
            endpoint_trust_mode_name(endpoint.trust_mode),
            endpoint.trust_ref,
            endpoint.tls_spki_sha256,
            endpoint.last_verified_ip,
            endpoint.verified_at,
        ],
    )?;
    let current = RemoteEndpointSnapshot {
        preferred: endpoint.preferred,
        trust_mode: endpoint_trust_mode_name(endpoint.trust_mode).to_owned(),
        trust_ref: endpoint.trust_ref.clone(),
        tls_spki_sha256: endpoint.tls_spki_sha256.clone(),
        last_verified_ip: endpoint.last_verified_ip.clone(),
        verified_at: endpoint.verified_at.clone(),
    };
    let changed = previous.as_ref() != Some(&current);
    let display_changed = previous.as_ref().is_none_or(|previous| {
        previous.preferred != current.preferred
            || previous.trust_mode != current.trust_mode
            || previous.trust_ref != current.trust_ref
            || previous.tls_spki_sha256 != current.tls_spki_sha256
            || previous.last_verified_ip != current.last_verified_ip
    });
    if display_changed && bump_generation {
        transaction.execute(
            "UPDATE remote_peers
             SET catalog_generation = catalog_generation + 1, updated_at = ?1
             WHERE node_id = ?2",
            params![endpoint.verified_at, endpoint.peer_node_id.as_str()],
        )?;
    }
    Ok(changed)
}

fn validate_remote_peer(peer: &RemotePeerRecord) -> Result<(), RegistryError> {
    let public_key = decode_lower_hex_32(&peer.node_public_key)
        .ok_or_else(|| RegistryError::InvalidData("invalid remote peer public key".to_owned()))?;
    let expected = format!("node_{}", lower_hex(&Sha256::digest(public_key)));
    if peer.node_id.as_str() != expected {
        return Err(RegistryError::InvalidData(
            "remote peer node ID does not match its public key".to_owned(),
        ));
    }
    validate_alias(peer.alias.as_deref())?;
    if peer
        .last_observed_ip
        .as_deref()
        .is_some_and(|value| value.parse::<IpAddr>().is_err())
        || peer.created_at.is_empty()
        || peer.updated_at.is_empty()
    {
        return Err(RegistryError::InvalidData(
            "invalid remote peer observation or timestamps".to_owned(),
        ));
    }
    Ok(())
}

fn validate_alias(alias: Option<&str>) -> Result<(), RegistryError> {
    let Some(alias) = alias else {
        return Ok(());
    };
    let valid = (1..=32).contains(&alias.len())
        && alias.bytes().enumerate().all(|(index, byte)| match byte {
            b'a'..=b'z' => true,
            b'0'..=b'9' | b'_' | b'-' => index > 0,
            _ => false,
        })
        && !matches!(alias, "local" | "modelscope" | "huggingface" | "modelship")
        && !alias.starts_with("node_");
    if valid {
        Ok(())
    } else {
        Err(RegistryError::InvalidData(
            "invalid remote alias".to_owned(),
        ))
    }
}

fn validate_remote_endpoint(endpoint: &RemoteEndpointRecord) -> Result<(), RegistryError> {
    let authority = endpoint.normalized_url.strip_prefix("https://");
    let valid_url = authority.is_some_and(|authority| {
        !authority.is_empty()
            && !authority.contains(['/', '@', '?', '#'])
            && authority.len() <= 4096
    });
    let trust_valid = match endpoint.trust_mode {
        EndpointTrustMode::PublicPki => endpoint.trust_ref.is_none(),
        EndpointTrustMode::PrivateCa | EndpointTrustMode::PinnedSpki => endpoint
            .trust_ref
            .as_deref()
            .is_some_and(|value| !value.is_empty()),
    };
    if !valid_prefixed_ulid(&endpoint.endpoint_id, "end_")
        || !valid_url
        || !trust_valid
        || !is_lower_hex(&endpoint.tls_spki_sha256, 64)
        || endpoint.verified_at.is_empty()
        || endpoint
            .last_verified_ip
            .as_deref()
            .is_some_and(|value| value.parse::<IpAddr>().is_err())
    {
        return Err(RegistryError::InvalidData(
            "invalid remote endpoint".to_owned(),
        ));
    }
    Ok(())
}

fn validate_server_session(session: &ServerSessionRecord) -> Result<(), RegistryError> {
    if !valid_prefixed_ulid(&session.session_id, "ses_")
        || !is_lower_hex(&session.access_token_digest, 64)
        || !is_lower_hex(&session.revoke_token_digest, 64)
        || session.key_generation == 0
        || session.expires_at.is_empty()
        || session.created_at.is_empty()
    {
        return Err(RegistryError::InvalidData(
            "invalid server session".to_owned(),
        ));
    }
    Ok(())
}

fn validate_client_session(session: &ClientSessionRecord) -> Result<(), RegistryError> {
    let state_valid = match (session.disabled, session.revocation_state) {
        (false, ClientRevocationState::NotNeeded) => {
            session.access_credential_ref.is_some()
                && session.revoke_credential_ref.is_some()
                && session.next_retry_at.is_none()
        }
        (true, ClientRevocationState::Pending) => {
            session.access_credential_ref.is_none()
                && session.revoke_credential_ref.is_some()
                && session.next_retry_at.is_some()
        }
        (true, ClientRevocationState::Revoked | ClientRevocationState::Expired) => {
            session.access_credential_ref.is_none()
                && session.revoke_credential_ref.is_none()
                && session.next_retry_at.is_none()
        }
        _ => false,
    };
    if !valid_prefixed_ulid(&session.session_id, "ses_")
        || session.local_generation == 0
        || session.expires_at.is_empty()
        || session.created_at.is_empty()
        || session.updated_at.is_empty()
        || !state_valid
    {
        return Err(RegistryError::InvalidData(
            "invalid client session".to_owned(),
        ));
    }
    Ok(())
}

fn valid_prefixed_ulid(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|suffix| {
        suffix.len() == 26
            && ulid::Ulid::from_string(suffix)
                .ok()
                .is_some_and(|parsed| parsed.to_string() == suffix)
    })
}

fn lower_hex(bytes: &[u8]) -> String {
    let mut value = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(value, "{byte:02x}");
    }
    value
}

fn is_lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn validate_remote_identity(identity: &RemoteIdentityRecord) -> Result<(), RegistryError> {
    if !is_lower_hex(&identity.node_public_key, 64)
        || identity.private_key_ref.is_empty()
        || identity.created_at.is_empty()
    {
        return Err(RegistryError::InvalidData(
            "invalid persisted remote identity".to_owned(),
        ));
    }
    let public_key = decode_lower_hex_32(&identity.node_public_key).ok_or_else(|| {
        RegistryError::InvalidData("invalid persisted remote identity".to_owned())
    })?;
    let expected_node_id = format!("node_{:x}", Sha256::digest(public_key));
    if identity.node_id.as_str() != expected_node_id {
        return Err(RegistryError::InvalidData(
            "remote node ID does not match its public key".to_owned(),
        ));
    }
    Ok(())
}

fn decode_lower_hex_32(value: &str) -> Option<[u8; 32]> {
    if !is_lower_hex(value, 64) {
        return None;
    }
    let mut decoded = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        decoded[index] = (lower_hex_nibble(pair[0])? << 4) | lower_hex_nibble(pair[1])?;
    }
    Some(decoded)
}

const fn lower_hex_nibble(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

fn validate_server_settings(settings: &ServerSettingsRecord) -> Result<(), RegistryError> {
    if settings.host.is_empty()
        || settings.port == 0
        || settings.key_generation == 0
        || settings.bootstrap_key_ref.is_empty()
        || settings.tls_cert_ref.is_empty()
        || settings.tls_key_ref.is_empty()
        || !is_lower_hex(&settings.tls_spki_sha256, 64)
        || settings.updated_at.is_empty()
        || settings.last_error_code.is_some() != settings.last_error_message.is_some()
        || settings
            .last_error_message
            .as_ref()
            .is_some_and(String::is_empty)
    {
        return Err(RegistryError::InvalidData(
            "invalid persisted server settings".to_owned(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_modelship_model(
    transaction: &Transaction<'_>,
    model_id: &ModelId,
    identity: &ModelIdentity,
    final_path: &CanonicalPath,
    source_ip: &str,
    source_endpoint: Option<&str>,
    remote_origin: Option<&RemoteOrigin>,
    created_at: &str,
) -> Result<(), RegistryError> {
    let ModelIdentity::Modelship {
        source_peer_id,
        name,
        content_digest,
        storage_root,
    } = identity
    else {
        return Err(RegistryError::InvalidData(
            "ModelShip insert requires a ModelShip identity".to_owned(),
        ));
    };
    if source_ip.is_empty() || source_endpoint.is_some_and(str::is_empty) || created_at.is_empty() {
        return Err(RegistryError::InvalidData(
            "ModelShip provenance fields cannot be empty".to_owned(),
        ));
    }
    let expected_path = storage_root
        .as_path()
        .join("local")
        .join(content_digest.as_str());
    if final_path.as_path() != expected_path {
        return Err(RegistryError::InvalidData(
            "ModelShip final path must use the complete content digest".to_owned(),
        ));
    }
    let remote_origin_json = remote_origin
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    if remote_origin_json
        .as_ref()
        .is_some_and(|value| value.len() > 4 * 1024)
    {
        return Err(RegistryError::InvalidData(
            "remote provenance exceeds 4 KiB".to_owned(),
        ));
    }
    transaction.execute(
        "INSERT INTO models (
            model_id, source, ownership, namespace, repository, display_name,
            normalized_name, resolved_revision, content_digest,
            canonical_storage_root, canonical_source_path, final_path, label,
            source_peer_id, source_ip_at_transfer, source_endpoint,
            remote_origin_json, state, created_at, updated_at
         ) VALUES (
            ?1, 'modelship', 'managed', NULL, NULL, ?2, ?3, ?4, ?5,
            ?6, NULL, ?7, NULL, ?8, ?9, ?10, ?11, 'pending', ?12, ?12
         )",
        params![
            model_id.as_str(),
            name.display(),
            name.normalized(),
            content_digest.resolved_revision(),
            content_digest.as_str(),
            storage_root.as_str(),
            final_path.as_str(),
            source_peer_id.as_str(),
            source_ip,
            source_endpoint,
            remote_origin_json,
            created_at,
        ],
    )?;
    Ok(())
}

fn task_file_aggregate(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<(u64, u64, Option<String>), RegistryError> {
    let (count, size, path) = connection.query_row(
        "SELECT count(*), coalesce(sum(size_bytes), 0),
                (SELECT relative_path FROM task_files
                 WHERE task_id = ?1 ORDER BY relative_path DESC LIMIT 1)
         FROM task_files WHERE task_id = ?1",
        [task_id.as_str()],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        },
    )?;
    Ok((
        u64::try_from(count).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        u64::try_from(size).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        path,
    ))
}

fn validate_task_manifest_digest(
    connection: &Connection,
    task_id: &TaskId,
    total_files: u64,
    total_size_bytes: u64,
    expected_digest: &ContentDigest,
) -> Result<(), RegistryError> {
    let mut statement = connection.prepare(
        "SELECT relative_path, size_bytes, checksum_kind, checksum_value
         FROM task_files WHERE task_id = ?1 ORDER BY relative_path ASC",
    )?;
    let mut rows = statement.query([task_id.as_str()])?;
    let mut builder = ContentDigestBuilder::new();
    let mut index = 0_u64;
    while let Some(row) = rows.next()? {
        let checksum_kind: ChecksumKind = parse_column(row, "checksum_kind")?;
        let checksum = row.get::<_, Option<String>>("checksum_value")?;
        if checksum_kind != ChecksumKind::Sha256 {
            return Err(RegistryError::InvalidData(
                "remote task manifest contains a non-SHA-256 checksum".to_owned(),
            ));
        }
        let item = RemoteManifestFile {
            file_index: index,
            relative_path: row.get("relative_path")?,
            size_bytes: nonnegative_integer(row, "size_bytes")?,
            sha256: checksum.ok_or_else(|| {
                RegistryError::InvalidData("remote task file is missing SHA-256".to_owned())
            })?,
        };
        builder
            .push(&item)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        index += 1;
    }
    builder
        .finish(total_files, total_size_bytes, Some(expected_digest))
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    Ok(())
}

fn task_completion_aggregate(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<(u64, u64, u64), RegistryError> {
    let (count, size, incomplete) = connection.query_row(
        "SELECT count(*), coalesce(sum(size_bytes), 0),
                coalesce(sum(CASE
                    WHEN status = 'completed' AND bytes_completed = size_bytes THEN 0
                    ELSE 1 END), 0)
         FROM task_files WHERE task_id = ?1",
        [task_id.as_str()],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        },
    )?;
    Ok((
        u64::try_from(count).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        u64::try_from(size).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        u64::try_from(incomplete).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
    ))
}

fn model_manifests_equal(
    connection: &Connection,
    left: &ModelId,
    right: &ModelId,
) -> Result<bool, RegistryError> {
    connection
        .query_row(
            "SELECT
                NOT EXISTS(
                    SELECT relative_path, size_bytes, checksum_kind, checksum_value
                    FROM model_files WHERE model_id = ?1
                    EXCEPT
                    SELECT relative_path, size_bytes, checksum_kind, checksum_value
                    FROM model_files WHERE model_id = ?2
                )
                AND NOT EXISTS(
                    SELECT relative_path, size_bytes, checksum_kind, checksum_value
                    FROM model_files WHERE model_id = ?2
                    EXCEPT
                    SELECT relative_path, size_bytes, checksum_kind, checksum_value
                    FROM model_files WHERE model_id = ?1
                )",
            params![left.as_str(), right.as_str()],
            |row| row.get(0),
        )
        .map_err(Into::into)
}

fn validate_new_model(model: &NewModel) -> Result<(), RegistryError> {
    if model.created_at.is_empty() {
        return Err(RegistryError::InvalidData(
            "model timestamp cannot be empty".to_owned(),
        ));
    }
    if model
        .label
        .as_ref()
        .is_some_and(|label| label.chars().count() > 256 || label.chars().any(char::is_control))
    {
        return Err(RegistryError::InvalidData("invalid model label".to_owned()));
    }
    match &model.identity {
        ModelIdentity::Remote { storage_root, .. } => {
            if !storage_root.is_strict_ancestor_of(&model.final_path) {
                return Err(RegistryError::InvalidData(
                    "managed model path must be inside its storage root".to_owned(),
                ));
            }
        }
        ModelIdentity::LocalManaged {
            storage_root,
            content_digest,
            ..
        }
        | ModelIdentity::Modelship {
            storage_root,
            content_digest,
            ..
        } => {
            let expected = storage_root
                .as_path()
                .join("local")
                .join(content_digest.as_str());
            if model.final_path.as_path() != expected {
                return Err(RegistryError::InvalidData(
                    "managed local model path must use its full content digest".to_owned(),
                ));
            }
        }
        ModelIdentity::LocalExternal { source_path, .. } => {
            if source_path != &model.final_path {
                return Err(RegistryError::InvalidData(
                    "external model final path must equal its source path".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_import_completion_input(
    input: &TaskInput,
    model: &NewModel,
) -> Result<(), RegistryError> {
    let TaskInput::Import {
        name,
        label,
        ownership,
        source_path,
        storage_root,
        ..
    } = input
    else {
        return Err(RegistryError::InvalidData(
            "import completion requires an import input".to_owned(),
        ));
    };
    if model.label.as_ref() != label.as_ref() || model.identity.ownership() != *ownership {
        return Err(RegistryError::InvalidData(
            "import completion differs from its persisted request".to_owned(),
        ));
    }
    let valid = match &model.identity {
        ModelIdentity::LocalExternal {
            name: identity_name,
            source_path: identity_source,
            ..
        } => identity_name.normalized() == name.normalized() && identity_source == source_path,
        ModelIdentity::LocalManaged {
            name: identity_name,
            content_digest,
            storage_root: identity_root,
        } => {
            let expected = storage_root
                .as_path()
                .join("local")
                .join(content_digest.as_str());
            identity_name.normalized() == name.normalized()
                && identity_root == storage_root
                && model.final_path.as_path() == expected
        }
        ModelIdentity::Remote { .. } | ModelIdentity::Modelship { .. } => false,
    };
    if valid {
        Ok(())
    } else {
        Err(RegistryError::InvalidData(
            "import completion identity differs from its persisted request".to_owned(),
        ))
    }
}

fn ensure_local_managed_object(
    transaction: &Transaction<'_>,
    model: &NewModel,
    model_id: &ModelId,
    manifest: &[ManifestFile],
    created_at: &str,
) -> Result<(), RegistryError> {
    let ModelIdentity::LocalManaged {
        content_digest,
        storage_root,
        ..
    } = &model.identity
    else {
        return Ok(());
    };
    if let Some(existing) = local_managed_object(transaction, storage_root, content_digest)? {
        if existing.final_path != model.final_path {
            return Err(RegistryError::InvalidData(
                "managed object final path disagrees with its registered digest".to_owned(),
            ));
        }
        let persisted = query_model_files(transaction, &existing.manifest_model_id)?;
        if persisted != manifest {
            return Err(RegistryError::InvalidData(
                "managed object manifest disagrees with the importing task".to_owned(),
            ));
        }
        return Ok(());
    }
    transaction.execute(
        "INSERT INTO local_managed_objects (
             canonical_storage_root, content_digest, final_path,
             manifest_model_id, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            storage_root.as_str(),
            content_digest.as_str(),
            model.final_path.as_str(),
            model_id.as_str(),
            created_at,
        ],
    )?;
    Ok(())
}

fn local_identity_digest(identity: &ModelIdentity) -> &ContentDigest {
    match identity {
        ModelIdentity::LocalExternal { content_digest, .. }
        | ModelIdentity::LocalManaged { content_digest, .. } => content_digest,
        ModelIdentity::Remote { .. } | ModelIdentity::Modelship { .. } => {
            unreachable!("validated local identity")
        }
    }
}

fn external_location_conflicts(
    connection: &Connection,
    identity: &ModelIdentity,
) -> Result<Vec<ModelRecord>, RegistryError> {
    let ModelIdentity::LocalExternal {
        name,
        content_digest,
        source_path,
    } = identity
    else {
        return Ok(Vec::new());
    };
    let mut statement = connection.prepare(
        "SELECT * FROM models
         WHERE source = 'local' AND ownership = 'external'
           AND normalized_name = ?1 AND canonical_source_path = ?2
           AND content_digest <> ?3 AND state = 'ready'
           AND removed_at IS NULL AND superseded_at IS NULL
         ORDER BY created_at ASC, model_id ASC",
    )?;
    let rows = statement.query_map(
        params![
            name.normalized(),
            source_path.as_str(),
            content_digest.as_str()
        ],
        row_to_model,
    )?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn validate_new_task(task: &NewTask) -> Result<(), RegistryError> {
    if task.created_at.is_empty() {
        return Err(RegistryError::InvalidData(
            "task timestamp cannot be empty".to_owned(),
        ));
    }
    match task.kind {
        TaskKind::Pull if task.model_id.is_none() || task.import_ownership.is_some() => {
            Err(RegistryError::InvalidData(
                "pull task requires model_id and no import ownership".to_owned(),
            ))
        }
        TaskKind::Import if task.import_ownership.is_none() => Err(RegistryError::InvalidData(
            "import task requires ownership".to_owned(),
        )),
        _ => Ok(()),
    }
}

fn validate_task_progress(
    transaction: &Transaction<'_>,
    task_id: &TaskId,
    update: &TaskProgressUpdate,
    current: &TaskRecord,
) -> Result<(), RegistryError> {
    if current.status != update.expected_status || current.state_version != update.expected_version
    {
        return Err(RegistryError::StateConflict(task_id.clone()));
    }
    if update.bytes_completed < current.bytes_completed
        || update.files_completed < current.files_completed
    {
        return Err(RegistryError::InvalidData(format!(
            "task {task_id} progress cannot move backwards"
        )));
    }
    if update.bytes_total != current.bytes_total
        || update.files_total != current.files_total
        || update
            .bytes_total
            .is_some_and(|total| update.bytes_completed > total)
        || update
            .files_total
            .is_some_and(|total| update.files_completed > total)
    {
        return Err(RegistryError::InvalidData(format!(
            "task {task_id} progress differs from its manifest totals"
        )));
    }
    let mut paths = BTreeSet::new();
    for file in &update.files {
        file.manifest
            .validate()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if !paths.insert(file.manifest.relative_path.as_str()) {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} progress repeats file {}",
                file.manifest.relative_path
            )));
        }
        let stored = query_task_file(transaction, task_id, &file.manifest.relative_path)?
            .ok_or_else(|| {
                RegistryError::InvalidData(format!(
                    "task {task_id} has no manifest file {}",
                    file.manifest.relative_path
                ))
            })?;
        let complete_size = matches!(file.status, FileStatus::Cached | FileStatus::Completed);
        if stored.manifest != file.manifest
            || file
                .manifest
                .size_bytes
                .is_some_and(|size| file.bytes_completed > size)
            || (complete_size && file.manifest.size_bytes != Some(file.bytes_completed))
            || (file.status == FileStatus::Pending && file.bytes_completed != 0)
        {
            return Err(RegistryError::InvalidData(format!(
                "task {task_id} file progress differs from its immutable manifest"
            )));
        }
    }
    Ok(())
}

fn validate_source_attempts(
    input: &TaskInput,
    attempts: &[SourceAttempt],
) -> Result<(), RegistryError> {
    let TaskInput::Pull { source, .. } = input else {
        return Err(RegistryError::InvalidData(
            "source attempts require a pull input".to_owned(),
        ));
    };
    if attempts.is_empty() {
        return Err(RegistryError::InvalidData(
            "pull task requires a selected source attempt".to_owned(),
        ));
    }
    for (index, attempt) in attempts.iter().enumerate() {
        attempt
            .validate()
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let expected = u64::try_from(index + 1)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if attempt.attempt_number != expected {
            return Err(RegistryError::InvalidData(
                "source attempts must be sequential and ordered".to_owned(),
            ));
        }
        let selected = index + 1 == attempts.len();
        if selected {
            if attempt.source != *source
                || attempt.status != SourceAttemptStatus::Pending
                || attempt.fallback != (attempts.len() > 1)
            {
                return Err(RegistryError::InvalidData(
                    "last source attempt must be the selected pending source".to_owned(),
                ));
            }
        } else if attempt.status != SourceAttemptStatus::Failed || !attempt.fallback {
            return Err(RegistryError::InvalidData(
                "source attempts before the selected source must be fallback failures".to_owned(),
            ));
        }
    }
    Ok(())
}

fn insert_model(transaction: &Transaction<'_>, model: &NewModel) -> Result<(), RegistryError> {
    let columns = identity_columns(&model.identity);
    let ready_at = (model.state == ModelState::Ready).then_some(model.created_at.as_str());
    let result = transaction.execute(
        "INSERT INTO models (
            model_id, source, ownership, namespace, repository, display_name, normalized_name,
            resolved_revision, content_digest, canonical_storage_root, canonical_source_path,
            final_path, label, state, created_at, updated_at, ready_at
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?15, ?16
         )",
        params![
            model.model_id.as_str(),
            columns.source,
            columns.ownership,
            columns.namespace,
            columns.repository,
            columns.display_name,
            columns.normalized_name,
            columns.resolved_revision,
            columns.content_digest,
            columns.storage_root,
            columns.source_path,
            model.final_path.as_str(),
            model.label,
            model.state.as_str(),
            model.created_at,
            ready_at,
        ],
    );
    match result {
        Ok(_) => Ok(()),
        Err(error)
            if error.sqlite_error_code() == Some(rusqlite::ffi::ErrorCode::ConstraintViolation) =>
        {
            if let Some(existing) = find_model_by_identity(transaction, &model.identity)? {
                Err(RegistryError::IdentityConflict(existing.model_id))
            } else {
                Err(RegistryError::Sql(error))
            }
        }
        Err(error) => Err(RegistryError::Sql(error)),
    }
}

struct IdentityColumns<'a> {
    source: &'static str,
    ownership: &'static str,
    namespace: Option<&'a str>,
    repository: Option<&'a str>,
    display_name: &'a str,
    normalized_name: Option<&'a str>,
    resolved_revision: &'a str,
    content_digest: Option<&'a str>,
    storage_root: Option<&'a str>,
    source_path: Option<&'a str>,
}

fn identity_columns(identity: &ModelIdentity) -> IdentityColumns<'_> {
    match identity {
        ModelIdentity::Remote {
            source,
            namespace,
            repository,
            resolved_revision,
            storage_root,
        } => IdentityColumns {
            source: source.as_str(),
            ownership: Ownership::Managed.as_str(),
            namespace: Some(namespace),
            repository: Some(repository),
            display_name: repository,
            normalized_name: None,
            resolved_revision,
            content_digest: None,
            storage_root: Some(storage_root.as_str()),
            source_path: None,
        },
        ModelIdentity::Modelship {
            name,
            content_digest,
            storage_root,
            ..
        } => IdentityColumns {
            source: ModelSource::Modelship.as_str(),
            ownership: Ownership::Managed.as_str(),
            namespace: None,
            repository: None,
            display_name: name.display(),
            normalized_name: Some(name.normalized()),
            resolved_revision: content_digest.resolved_revision(),
            content_digest: Some(content_digest.as_str()),
            storage_root: Some(storage_root.as_str()),
            source_path: None,
        },
        ModelIdentity::LocalExternal {
            name,
            content_digest,
            source_path,
        } => IdentityColumns {
            source: ModelSource::Local.as_str(),
            ownership: Ownership::External.as_str(),
            namespace: None,
            repository: None,
            display_name: name.display(),
            normalized_name: Some(name.normalized()),
            resolved_revision: content_digest.resolved_revision(),
            content_digest: Some(content_digest.as_str()),
            storage_root: None,
            source_path: Some(source_path.as_str()),
        },
        ModelIdentity::LocalManaged {
            name,
            content_digest,
            storage_root,
        } => IdentityColumns {
            source: ModelSource::Local.as_str(),
            ownership: Ownership::Managed.as_str(),
            namespace: None,
            repository: None,
            display_name: name.display(),
            normalized_name: Some(name.normalized()),
            resolved_revision: content_digest.resolved_revision(),
            content_digest: Some(content_digest.as_str()),
            storage_root: Some(storage_root.as_str()),
            source_path: None,
        },
    }
}

fn insert_task(transaction: &Transaction<'_>, task: &NewTask) -> Result<(), RegistryError> {
    transaction.execute(
        "INSERT INTO tasks (
            task_id, kind, model_id, parent_task_id, import_ownership,
            status, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, 'queued', ?6, ?6)",
        params![
            task.task_id.as_str(),
            task.kind.as_str(),
            task.model_id.as_ref().map(ModelId::as_str),
            task.parent_task_id.as_ref().map(TaskId::as_str),
            task.import_ownership.map(Ownership::as_str),
            task.created_at,
        ],
    )?;
    Ok(())
}

fn insert_task_input(
    transaction: &Transaction<'_>,
    task: &NewTask,
    input: &TaskInput,
) -> Result<(), RegistryError> {
    let request_json = serde_json::to_string(input).map_err(|error| {
        RegistryError::InvalidData(format!("cannot serialize task input: {error}"))
    })?;
    transaction.execute(
        "INSERT INTO task_requests (task_id, request_json, created_at)
         VALUES (?1, ?2, ?3)",
        params![task.task_id.as_str(), request_json, task.created_at],
    )?;
    Ok(())
}

fn insert_task_files(
    transaction: &Transaction<'_>,
    task_id: &TaskId,
    files: &[ManifestFile],
) -> Result<(), RegistryError> {
    for file in files {
        transaction.execute(
            "INSERT INTO task_files (
                task_id, relative_path, size_bytes, checksum_kind, checksum_value,
                source_etag, status, bytes_completed
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', 0)",
            params![
                task_id.as_str(),
                file.relative_path,
                to_i64(file.size_bytes)?,
                file.checksum_kind.as_str(),
                file.checksum_value,
                file.source_etag,
            ],
        )?;
    }
    Ok(())
}

fn insert_source_attempts(
    transaction: &Transaction<'_>,
    task_id: &TaskId,
    attempts: &[SourceAttempt],
) -> Result<(), RegistryError> {
    for attempt in attempts {
        transaction.execute(
            "INSERT INTO task_source_attempts (
                task_id, attempt_number, source, status, started_at, finished_at,
                error_code, error_message, fallback
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                task_id.as_str(),
                to_required_i64(attempt.attempt_number)?,
                attempt.source.as_str(),
                attempt.status.as_str(),
                attempt.started_at,
                attempt.finished_at,
                attempt.error_code.map(ErrorCode::as_str),
                attempt.error_message,
                attempt.fallback,
            ],
        )?;
    }
    Ok(())
}

fn set_task_totals(
    transaction: &Transaction<'_>,
    task_id: &TaskId,
    files: &[ManifestFile],
) -> Result<(), RegistryError> {
    let bytes =
        validate_manifest(files).map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    transaction.execute(
        "UPDATE tasks SET bytes_total = ?1, files_total = ?2 WHERE task_id = ?3",
        params![
            to_required_i64(bytes)?,
            i64::try_from(files.len())
                .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
            task_id.as_str(),
        ],
    )?;
    Ok(())
}

fn insert_model_file(
    transaction: &Transaction<'_>,
    model_id: &ModelId,
    file: &ManifestFile,
) -> Result<(), RegistryError> {
    transaction.execute(
        "INSERT INTO model_files (
            model_id, relative_path, size_bytes, checksum_kind, checksum_value, source_etag
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            model_id.as_str(),
            file.relative_path,
            to_required_i64(file.size_bytes.ok_or_else(|| RegistryError::InvalidData(
                format!("verified file has unknown size: {}", file.relative_path)
            ))?)?,
            file.checksum_kind.as_str(),
            file.checksum_value,
            file.source_etag,
        ],
    )?;
    Ok(())
}

fn insert_event(
    transaction: &Transaction<'_>,
    task_id: &TaskId,
    state_version: i64,
    event_type: &str,
    payload: &str,
    created_at: &str,
) -> Result<(), RegistryError> {
    transaction.execute(
        "INSERT INTO task_events (
            task_id, state_version, event_type, payload_json, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            task_id.as_str(),
            state_version,
            event_type,
            payload,
            created_at
        ],
    )?;
    Ok(())
}

fn update_model_after_transition(
    transaction: &Transaction<'_>,
    model_id: &ModelId,
    status: TaskStatus,
    kind: TaskKind,
    task_id: &TaskId,
    changed_at: &str,
) -> Result<(), RegistryError> {
    match (kind, status) {
        (TaskKind::Push, _) => {}
        (_, TaskStatus::Completed) => {
            transaction.execute(
                "UPDATE models
                 SET state = 'ready', ready_at = ?1, latest_task_id = ?2,
                     updated_at = ?1, state_version = state_version + 1
                 WHERE model_id = ?3",
                params![changed_at, task_id.as_str(), model_id.as_str()],
            )?;
        }
        (TaskKind::Pull, TaskStatus::Failed | TaskStatus::Canceled) => {
            transaction.execute(
                "UPDATE models
                 SET state = 'failed', ready_at = NULL, latest_task_id = ?1,
                     updated_at = ?2, state_version = state_version + 1
                 WHERE model_id = ?3 AND state = 'pending'",
                params![task_id.as_str(), changed_at, model_id.as_str()],
            )?;
        }
        _ => {
            transaction.execute(
                "UPDATE models
                 SET latest_task_id = ?1, updated_at = ?2,
                     state_version = state_version + CASE WHEN latest_task_id IS NOT ?1 THEN 1 ELSE 0 END
                 WHERE model_id = ?3",
                params![task_id.as_str(), changed_at, model_id.as_str()],
            )?;
        }
    }
    Ok(())
}

fn update_lifecycle_marker(
    connection: &mut Connection,
    model_id: &ModelId,
    expected_version: i64,
    column: &str,
    changed_at: &str,
) -> Result<i64, RegistryError> {
    let sql = match column {
        "removed_at" => {
            "UPDATE models SET removed_at = ?1, updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?2 AND state_version = ?3"
        }
        "superseded_at" => {
            "UPDATE models SET superseded_at = ?1, updated_at = ?1, state_version = state_version + 1
             WHERE model_id = ?2 AND state_version = ?3"
        }
        _ => unreachable!("lifecycle marker is selected by the public API"),
    };
    let changed = connection.execute(
        sql,
        params![changed_at, model_id.as_str(), expected_version],
    )?;
    if changed == 1 {
        Ok(expected_version + 1)
    } else if model_by_id(connection, model_id)?.is_some() {
        Err(RegistryError::ModelStateConflict(model_id.clone()))
    } else {
        Err(RegistryError::ModelNotFound(model_id.clone()))
    }
}

fn find_model_by_identity(
    connection: &Connection,
    identity: &ModelIdentity,
) -> Result<Option<ModelRecord>, RegistryError> {
    let columns = identity_columns(identity);
    let (sql, values): (&str, Vec<&str>) = match identity {
        ModelIdentity::Remote { .. } => (
            "SELECT * FROM models
             WHERE source = ?1 AND namespace = ?2 AND repository = ?3
               AND resolved_revision = ?4 AND canonical_storage_root = ?5",
            vec![
                columns.source,
                columns.namespace.expect("remote namespace"),
                columns.repository.expect("remote repository"),
                columns.resolved_revision,
                columns.storage_root.expect("remote storage root"),
            ],
        ),
        ModelIdentity::LocalExternal { .. } => (
            "SELECT * FROM models
             WHERE source = 'local' AND ownership = 'external'
               AND normalized_name = ?1 AND content_digest = ?2
               AND canonical_source_path = ?3",
            vec![
                columns.normalized_name.expect("local normalized name"),
                columns.content_digest.expect("local digest"),
                columns.source_path.expect("external source path"),
            ],
        ),
        ModelIdentity::LocalManaged { .. } => (
            "SELECT * FROM models
             WHERE source = 'local' AND ownership = 'managed'
               AND normalized_name = ?1 AND content_digest = ?2
               AND canonical_storage_root = ?3",
            vec![
                columns.normalized_name.expect("local normalized name"),
                columns.content_digest.expect("local digest"),
                columns.storage_root.expect("managed storage root"),
            ],
        ),
        ModelIdentity::Modelship { source_peer_id, .. } => (
            "SELECT * FROM models
             WHERE source = 'modelship' AND source_peer_id = ?1
               AND normalized_name = ?2 AND content_digest = ?3
               AND canonical_storage_root = ?4",
            vec![
                source_peer_id.as_str(),
                columns.normalized_name.expect("modelship normalized name"),
                columns.content_digest.expect("modelship digest"),
                columns.storage_root.expect("modelship storage root"),
            ],
        ),
    };
    let mut statement = connection.prepare(sql)?;
    let parameters = rusqlite::params_from_iter(values);
    statement
        .query_row(parameters, row_to_model)
        .optional()
        .map_err(Into::into)
}

fn local_managed_object(
    connection: &Connection,
    storage_root: &CanonicalPath,
    digest: &ContentDigest,
) -> Result<Option<LocalManagedObject>, RegistryError> {
    let row = connection
        .query_row(
            "SELECT canonical_storage_root, content_digest, final_path,
                    manifest_model_id, created_at
             FROM local_managed_objects
             WHERE canonical_storage_root = ?1 AND content_digest = ?2",
            params![storage_root.as_str(), digest.as_str()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?;
    row.map(
        |(root, digest, final_path, manifest_model_id, created_at)| {
            if created_at.is_empty() {
                return Err(RegistryError::InvalidData(
                    "managed object has an empty creation time".to_owned(),
                ));
            }
            Ok(LocalManagedObject {
                canonical_storage_root: CanonicalPath::new(root)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                content_digest: digest
                    .parse()
                    .map_err(|error: super::domain::DomainError| {
                        RegistryError::InvalidData(error.to_string())
                    })?,
                final_path: CanonicalPath::new(final_path)
                    .map_err(|error| RegistryError::InvalidData(error.to_string()))?,
                manifest_model_id: manifest_model_id.parse().map_err(
                    |error: super::domain::DomainError| {
                        RegistryError::InvalidData(error.to_string())
                    },
                )?,
                created_at,
            })
        },
    )
    .transpose()
}

fn model_by_id(
    connection: &Connection,
    model_id: &ModelId,
) -> Result<Option<ModelRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM models WHERE model_id = ?1",
            [model_id.as_str()],
            row_to_model,
        )
        .optional()
        .map_err(Into::into)
}

fn task_by_id(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<Option<TaskRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM tasks WHERE task_id = ?1",
            [task_id.as_str()],
            row_to_task,
        )
        .optional()
        .map_err(Into::into)
}

fn task_input_by_id(connection: &Connection, task_id: &TaskId) -> Result<TaskInput, RegistryError> {
    let json = connection
        .query_row(
            "SELECT request_json FROM task_requests WHERE task_id = ?1",
            [task_id.as_str()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .ok_or_else(|| RegistryError::InvalidData(format!("task {task_id} has no input")))?;
    serde_json::from_str(&json).map_err(|error| {
        RegistryError::InvalidData(format!("task {task_id} input is invalid: {error}"))
    })
}

fn validate_create_transfer(request: &CreateTransfer) -> Result<(), RegistryError> {
    if request.bound_session_id.len() != 30
        || !(1..=128).contains(&request.idempotency_key.len())
        || request.name.display().is_empty()
        || request.name.display().len() > 128
        || request.name.normalized().is_empty()
        || request.name.normalized().len() > 128
        || !(1..=MAX_REMOTE_FILES).contains(&request.total_files)
        || request.reserved_payload_bytes > request.total_size_bytes
        || !(1024 * 1024..=128 * 1024 * 1024).contains(&request.reserved_metadata_bytes)
        || request.expires_at.is_empty()
        || request.created_at.is_empty()
    {
        return Err(RegistryError::InvalidData(
            "invalid persistent transfer parameters".to_owned(),
        ));
    }
    Ok(())
}

fn transfer_by_owner_key(
    connection: &Connection,
    owner: &NodeId,
    idempotency_key: &str,
) -> Result<Option<TransferRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM transfer_sessions
             WHERE owner_node_id = ?1 AND idempotency_key = ?2",
            params![owner.as_str(), idempotency_key],
            row_to_transfer,
        )
        .optional()
        .map_err(Into::into)
}

fn transfer_by_operation(
    connection: &Connection,
    operation_id: &OperationId,
) -> Result<Option<TransferRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM transfer_sessions WHERE operation_id = ?1",
            [operation_id.as_str()],
            row_to_transfer,
        )
        .optional()
        .map_err(Into::into)
}

fn transfer_by_id(
    connection: &Connection,
    transfer_id: &TransferId,
) -> Result<Option<TransferRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM transfer_sessions WHERE transfer_id = ?1",
            [transfer_id.as_str()],
            row_to_transfer,
        )
        .optional()
        .map_err(Into::into)
}

fn row_to_transfer(row: &rusqlite::Row<'_>) -> rusqlite::Result<TransferRecord> {
    Ok(TransferRecord {
        transfer_id: parse_column(row, "transfer_id")?,
        operation_id: parse_column(row, "operation_id")?,
        owner_node_id: parse_column(row, "owner_node_id")?,
        bound_session_id: row.get("bound_session_id")?,
        idempotency_key: row.get("idempotency_key")?,
        display_name: row.get("display_name")?,
        normalized_name: row.get("normalized_name")?,
        content_digest: parse_column(row, "content_digest")?,
        total_files: nonnegative_integer(row, "total_files")?,
        total_size_bytes: nonnegative_integer(row, "total_size_bytes")?,
        canonical_storage_root: parse_path(row, "canonical_storage_root")?,
        lifecycle_state: parse_column(row, "lifecycle_state")?,
        current_receive_task_id: parse_optional_column(row, "current_receive_task_id")?,
        manifest_pages_received: nonnegative_integer(row, "manifest_pages_received")?,
        reserved_payload_bytes: nonnegative_integer(row, "reserved_payload_bytes")?,
        reserved_metadata_bytes: nonnegative_integer(row, "reserved_metadata_bytes")?,
        commit_decided_at: row.get("commit_decided_at")?,
        receipt_model_id: parse_optional_column(row, "receipt_model_id")?,
        receipt_task_id: parse_optional_column(row, "receipt_task_id")?,
        receipt_committed_at: row.get("receipt_committed_at")?,
        error_code: row.get("error_code")?,
        error_message: row.get("error_message")?,
        expires_at: row.get("expires_at")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn row_to_transfer_file(row: &rusqlite::Row<'_>) -> rusqlite::Result<TransferFileRecord> {
    Ok(TransferFileRecord {
        transfer_id: parse_column(row, "transfer_id")?,
        file_index: nonnegative_integer(row, "file_index")?,
        relative_path: row.get("relative_path")?,
        size_bytes: nonnegative_integer(row, "size_bytes")?,
        sha256: row.get("sha256")?,
        durable_offset: nonnegative_integer(row, "durable_offset")?,
        last_chunk_offset: nonnegative_optional_integer(row, "last_chunk_offset")?,
        last_chunk_length: nonnegative_optional_integer(row, "last_chunk_length")?,
        last_chunk_sha256: row.get("last_chunk_sha256")?,
        completed: row.get("completed")?,
    })
}

fn transfer_file_by_index(
    connection: &Connection,
    transfer_id: &TransferId,
    file_index: u64,
) -> Result<Option<TransferFileRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM transfer_files WHERE transfer_id = ?1 AND file_index = ?2",
            params![transfer_id.as_str(), to_required_i64(file_index)?],
            row_to_transfer_file,
        )
        .optional()
        .map_err(Into::into)
}

fn query_transfer_file_batch(
    connection: &Connection,
    transfer_id: &TransferId,
    start_index: u64,
    limit: usize,
) -> Result<Vec<TransferFileRecord>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT * FROM transfer_files
         WHERE transfer_id = ?1 AND file_index >= ?2
         ORDER BY file_index ASC LIMIT ?3",
    )?;
    statement
        .query_map(
            params![
                transfer_id.as_str(),
                to_required_i64(start_index)?,
                to_query_limit(limit)?
            ],
            row_to_transfer_file,
        )?
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

fn validate_transfer_manifest_digest(
    connection: &Connection,
    transfer: &TransferRecord,
) -> Result<(), RegistryError> {
    let mut statement = connection.prepare(
        "SELECT file_index, relative_path, size_bytes, sha256
         FROM transfer_files WHERE transfer_id = ?1 ORDER BY file_index ASC",
    )?;
    let mut rows = statement.query([transfer.transfer_id.as_str()])?;
    let mut builder = ContentDigestBuilder::new();
    while let Some(row) = rows.next()? {
        let file = RemoteManifestFile {
            file_index: nonnegative_integer(row, "file_index")?,
            relative_path: row.get("relative_path")?,
            size_bytes: nonnegative_integer(row, "size_bytes")?,
            sha256: row.get("sha256")?,
        };
        builder
            .push(&file)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    }
    builder
        .finish(
            transfer.total_files,
            transfer.total_size_bytes,
            Some(&transfer.content_digest),
        )
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    Ok(())
}

fn transfer_file_aggregate(
    connection: &Connection,
    transfer_id: &TransferId,
) -> Result<(u64, u64, Option<String>), RegistryError> {
    let (count, size, path): (i64, i64, Option<String>) = connection.query_row(
        "SELECT count(*), coalesce(sum(size_bytes), 0),
                (SELECT relative_path FROM transfer_files
                 WHERE transfer_id = ?1 ORDER BY file_index DESC LIMIT 1)
         FROM transfer_files WHERE transfer_id = ?1",
        [transfer_id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok((
        u64::try_from(count).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        u64::try_from(size).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        path,
    ))
}

fn transfer_progress(
    connection: &Connection,
    transfer_id: &TransferId,
) -> Result<(i64, i64), RegistryError> {
    connection
        .query_row(
            "SELECT coalesce(sum(durable_offset), 0),
                    coalesce(sum(CASE WHEN completed = 1 THEN 1 ELSE 0 END), 0)
             FROM transfer_files WHERE transfer_id = ?1",
            [transfer_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(Into::into)
}

fn transfer_completion_aggregate(
    connection: &Connection,
    transfer_id: &TransferId,
) -> Result<(u64, u64, u64), RegistryError> {
    let (count, size, incomplete): (i64, i64, i64) = connection.query_row(
        "SELECT count(*), coalesce(sum(size_bytes), 0),
                coalesce(sum(CASE
                    WHEN completed = 1 AND durable_offset = size_bytes THEN 0 ELSE 1 END), 0)
         FROM transfer_files WHERE transfer_id = ?1",
        [transfer_id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok((
        u64::try_from(count).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        u64::try_from(size).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
        u64::try_from(incomplete).map_err(|error| RegistryError::InvalidData(error.to_string()))?,
    ))
}

fn transfer_manifest_matches_model(
    connection: &Connection,
    transfer_id: &TransferId,
    model_id: &ModelId,
) -> Result<bool, RegistryError> {
    let mismatch: i64 = connection.query_row(
        "SELECT
            (SELECT count(*) FROM transfer_files WHERE transfer_id = ?1) <>
            (SELECT count(*) FROM model_files WHERE model_id = ?2)
            OR EXISTS (
                SELECT 1 FROM transfer_files transfer
                LEFT JOIN model_files model
                  ON model.model_id = ?2
                 AND model.relative_path = transfer.relative_path
                 AND model.size_bytes = transfer.size_bytes
                 AND model.checksum_kind = 'sha256'
                 AND model.checksum_value = transfer.sha256
                WHERE transfer.transfer_id = ?1 AND model.relative_path IS NULL
            )",
        params![transfer_id.as_str(), model_id.as_str()],
        |row| row.get(0),
    )?;
    Ok(mismatch == 0)
}

fn validate_transfer_owner(
    transfer: &TransferRecord,
    owner: &NodeId,
    bound_session_id: &str,
) -> Result<(), RegistryError> {
    if &transfer.owner_node_id != owner {
        return Err(RegistryError::InvalidData(
            "transfer belongs to another client node".to_owned(),
        ));
    }
    if transfer.bound_session_id != bound_session_id {
        return Err(RegistryError::InvalidData(
            "transfer is bound to another authenticated session".to_owned(),
        ));
    }
    Ok(())
}

fn transfer_receipt_from_record(
    transfer: &TransferRecord,
) -> Result<TransferReceipt, RegistryError> {
    Ok(TransferReceipt {
        operation_id: transfer.operation_id.clone(),
        receive_task_id: transfer.receipt_task_id.clone().ok_or_else(|| {
            RegistryError::InvalidData("completed transfer is missing its task receipt".to_owned())
        })?,
        model_id: transfer.receipt_model_id.clone().ok_or_else(|| {
            RegistryError::InvalidData("completed transfer is missing its model receipt".to_owned())
        })?,
        content_digest: transfer.content_digest.clone(),
        committed_at: transfer.receipt_committed_at.clone().ok_or_else(|| {
            RegistryError::InvalidData(
                "completed transfer is missing its commit timestamp".to_owned(),
            )
        })?,
    })
}

fn staging_reservations(connection: &Connection) -> Result<Vec<StagingReservation>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT export.staging_root AS storage_root, model.size_bytes AS payload_bytes,
                min(export.progress_bytes, model.size_bytes) AS written_bytes, 0 AS metadata_bytes
         FROM export_sessions export JOIN models model ON model.model_id = export.source_model_id
         WHERE export.staging_root IS NOT NULL
         UNION ALL
         SELECT canonical_storage_root, reserved_payload_bytes,
                min(reserved_payload_bytes, coalesce((SELECT sum(durable_offset)
                    FROM transfer_files WHERE transfer_id = transfer_sessions.transfer_id), 0)),
                reserved_metadata_bytes
         FROM transfer_sessions
         WHERE lifecycle_state IN ('awaiting_manifest', 'active', 'commit_decided', 'canceled')",
    )?;
    statement
        .query_map([], |row| {
            Ok(StagingReservation {
                storage_root: parse_path(row, "storage_root")?,
                payload_bytes: nonnegative_integer(row, "payload_bytes")?,
                written_bytes: nonnegative_integer(row, "written_bytes")?,
                metadata_bytes: nonnegative_integer(row, "metadata_bytes")?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

fn validate_staging_budget(reservations: &[StagingReservation]) -> Result<(), RegistryError> {
    let mut total = 0_u64;
    for reservation in reservations {
        if reservation.payload_bytes > REMOTE_STAGING_OPERATION_BYTES {
            return Err(RegistryError::StorageLimit {
                resource: "payload",
                required: reservation.payload_bytes,
                available: REMOTE_STAGING_OPERATION_BYTES,
            });
        }
        total =
            total
                .checked_add(reservation.payload_bytes)
                .ok_or(RegistryError::StorageLimit {
                    resource: "payload",
                    required: u64::MAX,
                    available: REMOTE_STAGING_HOME_BYTES,
                })?;
    }
    if total > REMOTE_STAGING_HOME_BYTES {
        return Err(RegistryError::StorageLimit {
            resource: "payload",
            required: total,
            available: REMOTE_STAGING_HOME_BYTES,
        });
    }
    Ok(())
}

fn export_for_local_task(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<Option<ExportRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM export_sessions WHERE local_task_id = ?1
             ORDER BY preparation_generation DESC, export_id DESC LIMIT 1",
            [task_id.as_str()],
            row_to_export,
        )
        .optional()
        .map_err(Into::into)
}

fn push_reconciliation_context(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<Option<PushReconciliationContext>, RegistryError> {
    let TaskInput::ModelshipPush(expected) = task_input_by_id(connection, task_id)? else {
        return Err(RegistryError::InvalidData(
            "non-push reconciliation input".to_owned(),
        ));
    };
    let mut current_id = task_id.clone();
    let mut previous_generation = None;
    let mut commit_may_have_been_sent = false;
    loop {
        let task = task_by_id(connection, &current_id)?
            .ok_or_else(|| RegistryError::TaskNotFound(current_id.clone()))?;
        let TaskInput::ModelshipPush(details) = task_input_by_id(connection, &current_id)? else {
            return Err(RegistryError::StateConflict(task_id.clone()));
        };
        if task.kind != TaskKind::Push
            || task.model_id.as_ref() != Some(&expected.source_model_id)
            || task.remote_peer_id.as_ref() != Some(&expected.remote_peer_id)
            || task.operation_id.as_ref() != Some(&expected.operation_id)
            || details.operation_id != expected.operation_id
            || details.remote_peer_id != expected.remote_peer_id
            || details.source_model_id != expected.source_model_id
            || details.idempotency_key != expected.idempotency_key
            || details.storage_root != expected.storage_root
            || previous_generation
                .is_some_and(|generation| details.preparation_generation >= generation)
        {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        commit_may_have_been_sent |= matches!(
            task.remote_commit_status.as_deref(),
            Some("pending" | "unknown" | "completed")
        ) || task.status == TaskStatus::Committing;
        if let Some(transfer_id) = push_transfer_id(connection, &current_id)? {
            let export = export_for_local_task(connection, &current_id)?.ok_or_else(|| {
                RegistryError::InvalidData("bound push lost its frozen export".to_owned())
            })?;
            if export.owner_node_id != expected.remote_peer_id
                || export.source_model_id != expected.source_model_id
                || export.preparation_generation != details.preparation_generation
                || !matches!(export.state, ExportState::Ready | ExportState::Released)
            {
                return Err(RegistryError::StateConflict(task_id.clone()));
            }
            let content_digest = export.content_digest.clone().ok_or_else(|| {
                RegistryError::InvalidData("bound push lost its digest".to_owned())
            })?;
            let total_files = export
                .file_count
                .filter(|count| (1..=MAX_REMOTE_FILES).contains(count))
                .ok_or_else(|| {
                    RegistryError::InvalidData("bound push lost its file count".to_owned())
                })?;
            let total_size_bytes = export.size_bytes.ok_or_else(|| {
                RegistryError::InvalidData("bound push lost its byte total".to_owned())
            })?;
            return Ok(Some(PushReconciliationContext {
                export,
                transfer_id,
                content_digest,
                total_files,
                total_size_bytes,
                commit_may_have_been_sent,
            }));
        }
        let Some(parent_id) = task.parent_task_id else {
            return Ok(None);
        };
        previous_generation = Some(details.preparation_generation);
        current_id = parent_id;
    }
}

fn validate_push_receipt_manifest(
    connection: &Connection,
    context: &PushReconciliationContext,
) -> Result<(), RegistryError> {
    let mut builder = ContentDigestBuilder::new();
    let mut statement = connection.prepare(
        "SELECT file_index, relative_path, size_bytes, sha256
         FROM export_files WHERE export_id = ?1 ORDER BY file_index ASC",
    )?;
    let mut rows = statement.query([context.export.export_id.as_str()])?;
    while let Some(row) = rows.next()? {
        builder
            .push(&row_to_export_file(row)?)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    }
    builder
        .finish(
            context.total_files,
            context.total_size_bytes,
            Some(&context.content_digest),
        )
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    Ok(())
}

fn advance_push_receipt_commit(
    transaction: &Transaction<'_>,
    task: &mut TaskRecord,
    changed_at: &str,
) -> Result<(), RegistryError> {
    if task.status == TaskStatus::Uploading {
        let committing_version = task.state_version + 1;
        let changed = transaction.execute(
            "UPDATE tasks
                 SET status = 'committing', state_version = ?1,
                     remote_commit_status = 'pending', progress_phase = 'committing',
                     current_file = NULL, updated_at = ?2, heartbeat_at = ?2
                 WHERE task_id = ?3 AND kind = 'push' AND status = 'uploading'
                   AND state_version = ?4",
            params![
                committing_version,
                changed_at,
                task.task_id.as_str(),
                task.state_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task.task_id.clone()));
        }
        insert_event(
            transaction,
            &task.task_id,
            committing_version,
            "task_transitioned",
            "{\"from\":\"uploading\",\"to\":\"committing\"}",
            changed_at,
        )?;
        task.state_version = committing_version;
        task.status = TaskStatus::Committing;
    }
    Ok(())
}

fn prepare_push_receipt_task(
    transaction: &Transaction<'_>,
    task: &mut TaskRecord,
    context: &PushReconciliationContext,
    changed_at: &str,
) -> Result<(), RegistryError> {
    // Traverse existing legal edges only. No Ready payload or export is manufactured.
    for (from, to) in [
        (TaskStatus::Queued, TaskStatus::Resolving),
        (TaskStatus::Resolving, TaskStatus::Uploading),
    ] {
        if task.status != from {
            continue;
        }
        transaction.execute(
            "UPDATE tasks SET status = ?1, progress_phase = ?1, state_version = state_version + 1,
                 bytes_total = ?2, files_total = ?3, updated_at = ?4, heartbeat_at = ?4
             WHERE task_id = ?5 AND state_version = ?6",
            params![
                to.as_str(),
                to_required_i64(context.total_size_bytes)?,
                to_required_i64(context.total_files)?,
                changed_at,
                task.task_id.as_str(),
                task.state_version
            ],
        )?;
        task.state_version += 1;
        task.status = to;
        insert_event(
            transaction,
            &task.task_id,
            task.state_version,
            "task_transitioned",
            &format!("{{\"from\":\"{from}\",\"to\":\"{to}\"}}"),
            changed_at,
        )?;
    }
    transaction.execute(
        "DELETE FROM task_files WHERE task_id = ?1",
        [task.task_id.as_str()],
    )?;
    transaction.execute(
        "INSERT INTO task_files (task_id, relative_path, size_bytes, checksum_kind,
             checksum_value, source_etag, status, bytes_completed)
         SELECT ?1, relative_path, size_bytes, 'sha256', sha256,
                char(34) || 'sha256:' || sha256 || char(34), 'completed', size_bytes
         FROM export_files WHERE export_id = ?2 ORDER BY file_index ASC",
        params![task.task_id.as_str(), context.export.export_id.as_str()],
    )?;
    Ok(())
}

fn push_transfer_id(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<Option<TransferId>, RegistryError> {
    let payload = connection
        .query_row(
            "SELECT payload_json FROM task_events
             WHERE task_id = ?1 AND event_type = 'remote_transfer_bound'
             ORDER BY event_seq DESC LIMIT 1",
            [task_id.as_str()],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    payload
        .map(|payload| {
            let value: serde_json::Value = serde_json::from_str(&payload)
                .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
            value
                .get("transfer_id")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| {
                    RegistryError::InvalidData(
                        "push transfer binding event is malformed".to_owned(),
                    )
                })?
                .parse()
                .map_err(|error: DomainError| RegistryError::InvalidData(error.to_string()))
        })
        .transpose()
}

fn validate_create_export(request: &CreateExport) -> Result<(), RegistryError> {
    if request.idempotency_key.is_empty()
        || request.idempotency_key.len() > 128
        || request.preparation_generation == 0
        || request.lease_expires_at.is_empty()
        || request.created_at.is_empty()
        || request
            .staging_key
            .as_deref()
            .is_some_and(|key| key.is_empty() || key.contains('/'))
        || request.staging_root.is_some() != request.staging_key.is_some()
    {
        return Err(RegistryError::InvalidData(
            "invalid persistent export parameters".to_owned(),
        ));
    }
    Ok(())
}

fn export_by_owner_key(
    connection: &Connection,
    owner: &NodeId,
    idempotency_key: &str,
) -> Result<Option<ExportRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM export_sessions
             WHERE owner_node_id = ?1 AND idempotency_key = ?2",
            params![owner.as_str(), idempotency_key],
            row_to_export,
        )
        .optional()
        .map_err(Into::into)
}

fn export_by_id(
    connection: &Connection,
    export_id: &ExportId,
) -> Result<Option<ExportRecord>, RegistryError> {
    connection
        .query_row(
            "SELECT * FROM export_sessions WHERE export_id = ?1",
            [export_id.as_str()],
            row_to_export,
        )
        .optional()
        .map_err(Into::into)
}

fn row_to_export(row: &rusqlite::Row<'_>) -> rusqlite::Result<ExportRecord> {
    Ok(ExportRecord {
        export_id: parse_column(row, "export_id")?,
        owner_node_id: parse_column(row, "owner_node_id")?,
        idempotency_key: row.get("idempotency_key")?,
        local_task_id: parse_optional_column(row, "local_task_id")?,
        preparation_generation: nonnegative_integer(row, "preparation_generation")?,
        source_model_id: parse_column(row, "source_model_id")?,
        state: parse_column(row, "state")?,
        content_digest: parse_optional_column(row, "content_digest")?,
        file_count: nonnegative_optional_integer(row, "file_count")?,
        size_bytes: nonnegative_optional_integer(row, "size_bytes")?,
        staging_root: parse_optional_path(row, "staging_root")?,
        staging_key: row.get("staging_key")?,
        progress_bytes: nonnegative_integer(row, "progress_bytes")?,
        progress_files: nonnegative_integer(row, "progress_files")?,
        lease_expires_at: row.get("lease_expires_at")?,
        error_code: row.get("error_code")?,
        error_message: row.get("error_message")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn export_file_tail(
    connection: &Connection,
    export_id: &ExportId,
    next_index: u64,
) -> Result<Option<String>, RegistryError> {
    if next_index == 0 {
        return Ok(None);
    }
    let previous_index = next_index - 1;
    connection
        .query_row(
            "SELECT relative_path FROM export_files
             WHERE export_id = ?1 AND file_index = ?2",
            params![export_id.as_str(), to_required_i64(previous_index)?],
            |row| row.get(0),
        )
        .optional()?
        .map(Some)
        .ok_or_else(|| {
            RegistryError::InvalidData(
                "export progress does not match its persisted file tail".to_owned(),
            )
        })
}

fn query_export_file_batch(
    connection: &Connection,
    export_id: &ExportId,
    start_index: u64,
    limit: usize,
) -> Result<Vec<RemoteManifestFile>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT file_index, relative_path, size_bytes, sha256
         FROM export_files
         WHERE export_id = ?1 AND file_index >= ?2
         ORDER BY file_index ASC LIMIT ?3",
    )?;
    statement
        .query_map(
            params![
                export_id.as_str(),
                to_required_i64(start_index)?,
                to_query_limit(limit)?
            ],
            row_to_export_file,
        )?
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

fn fitting_export_page_prefix(
    export_id: &ExportId,
    page_index: u32,
    total_files: u64,
    total_size: u64,
    content_digest: &ContentDigest,
    candidates: &[RemoteManifestFile],
) -> Result<usize, RegistryError> {
    let mut lower = 1_usize;
    let mut upper = candidates.len();
    let mut fitting = 0_usize;
    while lower <= upper {
        let count = lower + (upper - lower) / 2;
        let final_page = candidates[count - 1].file_index + 1 == total_files;
        let candidate_page = RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: export_id.to_string(),
            page_index,
            final_page,
            total_files,
            total_size_bytes: total_size,
            content_digest: content_digest.clone(),
            page_digest: "0".repeat(64),
            items: candidates[..count].to_vec(),
        };
        let encoded = serde_json::to_vec(&candidate_page)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        if encoded.len() <= MAX_REMOTE_PAGE_BYTES {
            fitting = count;
            lower = count + 1;
        } else {
            upper = count - 1;
        }
    }
    Ok(fitting)
}

fn row_to_export_file(row: &rusqlite::Row<'_>) -> rusqlite::Result<RemoteManifestFile> {
    Ok(RemoteManifestFile {
        file_index: nonnegative_integer(row, "file_index")?,
        relative_path: row.get("relative_path")?,
        size_bytes: nonnegative_integer(row, "size_bytes")?,
        sha256: row.get("sha256")?,
    })
}

fn row_to_manifest_file(row: &rusqlite::Row<'_>) -> rusqlite::Result<ManifestFile> {
    Ok(ManifestFile {
        relative_path: row.get(0)?,
        size_bytes: Some(u64::try_from(row.get::<_, i64>(1)?).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                1,
                rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })?),
        checksum_kind: parse_column(row, "checksum_kind")?,
        checksum_value: row.get(3)?,
        source_etag: row.get(4)?,
    })
}

fn query_model_files(
    connection: &Connection,
    model_id: &ModelId,
) -> Result<Vec<ManifestFile>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT relative_path, size_bytes, checksum_kind, checksum_value, source_etag
         FROM model_files WHERE model_id = ?1 ORDER BY relative_path ASC",
    )?;
    let rows = statement.query_map([model_id.as_str()], row_to_manifest_file)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_task_files(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<Vec<TaskFileProgress>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT relative_path, size_bytes, checksum_kind, checksum_value,
                source_etag, status, bytes_completed
         FROM task_files WHERE task_id = ?1 ORDER BY relative_path ASC",
    )?;
    let rows = statement.query_map([task_id.as_str()], row_to_task_file)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_task_file(
    connection: &Connection,
    task_id: &TaskId,
    relative_path: &str,
) -> Result<Option<TaskFileProgress>, RegistryError> {
    connection
        .query_row(
            "SELECT relative_path, size_bytes, checksum_kind, checksum_value,
                    source_etag, status, bytes_completed
             FROM task_files WHERE task_id = ?1 AND relative_path = ?2",
            params![task_id.as_str(), relative_path],
            row_to_task_file,
        )
        .optional()
        .map_err(Into::into)
}

fn row_to_task_file(row: &Row<'_>) -> rusqlite::Result<TaskFileProgress> {
    Ok(TaskFileProgress {
        manifest: ManifestFile {
            relative_path: row.get(0)?,
            size_bytes: row
                .get::<_, Option<i64>>(1)?
                .map(u64::try_from)
                .transpose()
                .map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        1,
                        rusqlite::types::Type::Integer,
                        Box::new(error),
                    )
                })?,
            checksum_kind: parse_column(row, "checksum_kind")?,
            checksum_value: row.get(3)?,
            source_etag: row.get(4)?,
        },
        status: parse_column(row, "status")?,
        bytes_completed: row.get::<_, i64>(6).and_then(|value| {
            u64::try_from(value).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    6,
                    rusqlite::types::Type::Integer,
                    Box::new(error),
                )
            })
        })?,
    })
}

fn query_source_attempts(
    connection: &Connection,
    task_id: &TaskId,
) -> Result<Vec<SourceAttempt>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT attempt_number, source, status, started_at, finished_at,
                error_code, error_message, fallback
         FROM task_source_attempts WHERE task_id = ?1 ORDER BY attempt_number ASC",
    )?;
    let rows = statement.query_map([task_id.as_str()], |row| {
        let error_code = row
            .get::<_, Option<String>>(5)?
            .map(|value| {
                ErrorCode::ALL
                    .iter()
                    .copied()
                    .find(|code| code.as_str() == value)
                    .ok_or_else(|| {
                        rusqlite::Error::FromSqlConversionFailure(
                            value.len(),
                            rusqlite::types::Type::Text,
                            Box::new(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("invalid source attempt error code: {value}"),
                            )),
                        )
                    })
            })
            .transpose()?;
        Ok(SourceAttempt {
            attempt_number: row.get::<_, i64>(0).and_then(|value| {
                u64::try_from(value).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Integer,
                        Box::new(error),
                    )
                })
            })?,
            source: parse_column(row, "source")?,
            status: parse_column(row, "status")?,
            started_at: row.get(3)?,
            finished_at: row.get(4)?,
            error_code,
            error_message: row.get(6)?,
            fallback: row.get(7)?,
        })
    })?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

// Keep discovery and action SQL on the same persisted TaskInput projection. Pushes inherit
// the local source model's name/source; peer pull names remain available before model binding.
const TASK_INPUT_NAME_SQL: &str = "CASE json_extract(task_requests.request_json, '$.kind')
    WHEN 'pull' THEN
        json_extract(task_requests.request_json, '$.model.namespace') || '/' ||
        json_extract(task_requests.request_json, '$.model.repository')
    WHEN 'import' THEN json_extract(task_requests.request_json, '$.name.display')
    WHEN 'modelship_pull' THEN json_extract(task_requests.request_json, '$.name.display')
    WHEN 'modelship_receive' THEN json_extract(task_requests.request_json, '$.name.display')
    WHEN 'modelship_push' THEN
        (SELECT COALESCE(namespace || '/' || repository, display_name)
         FROM models WHERE model_id = tasks.model_id)
    END";
const TASK_INPUT_SOURCE_SQL: &str = "CASE json_extract(task_requests.request_json, '$.kind')
    WHEN 'pull' THEN json_extract(task_requests.request_json, '$.source')
    WHEN 'import' THEN 'local'
    WHEN 'modelship_pull' THEN 'modelship'
    WHEN 'modelship_receive' THEN 'modelship'
    WHEN 'modelship_push' THEN (SELECT source FROM models WHERE model_id = tasks.model_id)
    END";

const ACTIVE_TASK_SQL: &str = "(
    'queued', 'resolving', 'downloading', 'copying',
    'uploading', 'receiving', 'committing', 'verifying'
)";
const MODEL_GROUP_SQL: &str = "CASE
    WHEN models.state = 'ready' AND models.removed_at IS NULL THEN 2
    WHEN tasks.status IN (
        'queued', 'resolving', 'downloading', 'copying',
        'uploading', 'receiving', 'committing', 'verifying'
    ) THEN 0
    ELSE 1 END";
const MODEL_UPDATED_SQL: &str = "CASE
    WHEN tasks.status IN (
        'queued', 'resolving', 'downloading', 'copying',
        'uploading', 'receiving', 'committing', 'verifying'
    )
    THEN tasks.updated_at ELSE models.updated_at END";
const PREFIXED_TASK_COLUMNS: &str = "
    tasks.task_id AS task_task_id,
    tasks.kind AS task_kind,
    tasks.model_id AS task_model_id,
    tasks.parent_task_id AS task_parent_task_id,
    tasks.import_ownership AS task_import_ownership,
    tasks.remote_peer_id AS task_remote_peer_id,
    tasks.remote_model_id AS task_remote_model_id,
    tasks.remote_task_id AS task_remote_task_id,
    tasks.operation_id AS task_operation_id,
    tasks.remote_commit_status AS task_remote_commit_status,
    tasks.remote_cancel_pending AS task_remote_cancel_pending,
    tasks.progress_phase AS task_progress_phase,
    tasks.status AS task_status,
    tasks.state_version AS task_state_version,
    tasks.bytes_total AS task_bytes_total,
    tasks.bytes_completed AS task_bytes_completed,
    tasks.files_total AS task_files_total,
    tasks.files_completed AS task_files_completed,
    tasks.current_file AS task_current_file,
    tasks.speed_bytes_per_second AS task_speed_bytes_per_second,
    tasks.eta_seconds AS task_eta_seconds,
    tasks.error_code AS task_error_code,
    tasks.error_message AS task_error_message,
    tasks.error_retryable AS task_error_retryable,
    tasks.error_action AS task_error_action,
    tasks.created_at AS task_created_at,
    tasks.updated_at AS task_updated_at,
    tasks.started_at AS task_started_at,
    tasks.heartbeat_at AS task_heartbeat_at,
    tasks.finished_at AS task_finished_at";

fn validate_discovery_query(query: &TargetQuery) -> Result<(), RegistryError> {
    query
        .validate()
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    if !matches!(
        query.mode,
        TargetQueryMode::Universal | TargetQueryMode::NameFilter
    ) {
        return Err(RegistryError::InvalidData(
            "discovery only accepts universal or name-filter queries".to_owned(),
        ));
    }
    Ok(())
}

fn append_model_query(
    sql: &mut String,
    values: &mut Vec<SqlValue>,
    query: &TargetQuery,
) -> Result<(), RegistryError> {
    validate_discovery_query(query)?;
    if let Some(source) = query.source_filter {
        sql.push_str(" AND models.source = ?");
        values.push(SqlValue::Text(source.as_str().to_owned()));
    }
    let raw = query.raw.as_deref().unwrap_or_default();
    let normalized = query
        .normalized_name
        .clone()
        .unwrap_or_else(|| nfkc_casefold(raw));
    let mut clauses = if query.mode == TargetQueryMode::Universal {
        values.push(SqlValue::Text(normalized.clone()));
        values.push(SqlValue::Text(normalized));
        vec![
            "(models.source IN ('local', 'modelship')
              AND instr(models.normalized_name, ?) > 0)"
                .to_owned(),
            "(models.source IN ('modelscope', 'huggingface')\
              AND instr(modelship_nfkc_casefold(\
                  models.namespace || '/' || models.repository), ?) > 0)"
                .to_owned(),
        ]
    } else {
        values.push(SqlValue::Text(normalized));
        values.push(SqlValue::Text(raw.to_owned()));
        vec![
            "(models.source IN ('local', 'modelship') AND models.normalized_name = ?)".to_owned(),
            "(models.source IN ('modelscope', 'huggingface')\
              AND models.namespace || '/' || models.repository = ?)"
                .to_owned(),
        ]
    };
    if query.mode == TargetQueryMode::Universal {
        if let Ok(selector) = raw.parse::<ModelIdSelector>() {
            clauses.push("substr(models.model_id, 1, length(?)) = ?".to_owned());
            values.push(SqlValue::Text(selector.as_str().to_owned()));
            values.push(SqlValue::Text(selector.as_str().to_owned()));
        }
        if let Ok(selector) = raw.parse::<TaskIdSelector>() {
            clauses.push("substr(tasks.task_id, 1, length(?)) = ?".to_owned());
            values.push(SqlValue::Text(selector.as_str().to_owned()));
            values.push(SqlValue::Text(selector.as_str().to_owned()));
        }
        if let Ok(reference) = raw.parse::<RemoteModelRef>() {
            let mut clause = String::from("(models.namespace = ? AND models.repository = ?");
            values.push(SqlValue::Text(reference.namespace));
            values.push(SqlValue::Text(reference.repository));
            if let Some(source) = reference.source {
                clause.push_str(" AND models.source = ?");
                values.push(SqlValue::Text(
                    ModelSource::from(source).as_str().to_owned(),
                ));
            }
            if let Some(revision) = reference.revision {
                clause.push_str(
                    " AND (models.resolved_revision = ?\
                     OR (tasks.kind = 'pull'\
                         AND json_extract(task_requests.request_json, '$.model.revision') = ?))",
                );
                values.push(SqlValue::Text(revision.clone()));
                values.push(SqlValue::Text(revision));
            }
            clause.push(')');
            clauses.push(clause);
        }
    }
    write!(sql, " AND ({})", clauses.join(" OR ")).expect("writing to a String cannot fail");
    Ok(())
}

fn append_unbound_import_query(
    sql: &mut String,
    values: &mut Vec<SqlValue>,
    query: &TargetQuery,
) -> Result<(), RegistryError> {
    validate_discovery_query(query)?;
    if query
        .source_filter
        .is_some_and(|source| source != ModelSource::Local)
    {
        sql.push_str(" AND 0");
        return Ok(());
    }
    let raw = query.raw.as_deref().unwrap_or_default();
    let normalized = query
        .normalized_name
        .clone()
        .unwrap_or_else(|| nfkc_casefold(raw));
    let mut clauses = vec![if query.mode == TargetQueryMode::Universal {
        "instr(json_extract(task_requests.request_json, '$.name.normalized'), ?) > 0".to_owned()
    } else {
        "json_extract(task_requests.request_json, '$.name.normalized') = ?".to_owned()
    }];
    values.push(SqlValue::Text(normalized));
    if query.mode == TargetQueryMode::Universal
        && let Ok(selector) = raw.parse::<TaskIdSelector>()
    {
        clauses.push("substr(tasks.task_id, 1, length(?)) = ?".to_owned());
        values.push(SqlValue::Text(selector.as_str().to_owned()));
        values.push(SqlValue::Text(selector.as_str().to_owned()));
    }
    write!(sql, " AND ({})", clauses.join(" OR ")).expect("writing to a String cannot fail");
    Ok(())
}

fn append_task_model_query(
    sql: &mut String,
    values: &mut Vec<SqlValue>,
    query: &TargetQuery,
) -> Result<(), RegistryError> {
    let queries = target_query_resolution_queries(query)?;
    write!(sql, " AND ({})", queries.task_filter).expect("writing to a String cannot fail");
    values.extend(queries.task_values);
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn query_model_list_rows(
    connection: &Connection,
    request: &ListRequest,
    position: Option<&RegistryListPosition>,
    limit: usize,
) -> Result<Vec<(ModelRecord, TaskRecord, Option<String>)>, RegistryError> {
    let mut sql = format!(
        "SELECT models.*, {PREFIXED_TASK_COLUMNS},
                CASE json_extract(task_requests.request_json, '$.kind')
                  WHEN 'pull' THEN json_extract(task_requests.request_json, '$.model.revision')
                  WHEN 'modelship_pull' THEN
                    json_extract(task_requests.request_json, '$.expected_content_digest')
                  ELSE NULL
                END AS requested_revision
         FROM models
         JOIN tasks ON tasks.task_id = models.latest_task_id
         JOIN task_requests ON task_requests.task_id = tasks.task_id
         WHERE models.superseded_at IS NULL
           AND (models.removed_at IS NULL OR tasks.status IN {ACTIVE_TASK_SQL})"
    );
    let mut values = Vec::new();
    match request.state {
        ModelListState::Ready => {
            sql.push_str(" AND models.state = 'ready' AND models.removed_at IS NULL");
        }
        ModelListState::Pending => write!(
            sql,
            " AND tasks.status IN {ACTIVE_TASK_SQL}
              AND NOT (models.state = 'ready' AND models.removed_at IS NULL)"
        )
        .expect("writing to a String cannot fail"),
        ModelListState::Missing => sql.push_str(
            " AND models.state = 'failed' AND models.removed_at IS NULL
              AND tasks.status NOT IN (
                  'queued','resolving','downloading','copying',
                  'uploading','receiving','committing','verifying'
              )",
        ),
        ModelListState::All => {}
    }
    if let Some(source) = request.source {
        sql.push_str(" AND models.source = ?");
        values.push(SqlValue::Text(source.as_str().to_owned()));
    }
    if let Some(query) = &request.query {
        append_model_query(&mut sql, &mut values, query)?;
    }
    let known_group = match request.state {
        ModelListState::Pending => Some(0),
        ModelListState::Missing => Some(1),
        ModelListState::Ready => Some(2),
        ModelListState::All => None,
    };
    if let (Some(position), Some(group)) = (position, known_group)
        && position.group != group
    {
        return Err(RegistryError::InvalidData(
            "cursor group does not match requested model state".to_owned(),
        ));
    }
    if let (Some(position), Some(group)) = (position, known_group) {
        if group < position.group {
            return Ok(Vec::new());
        }
        if group == position.group {
            let (updated, identifier) = match request.state {
                ModelListState::Pending => ("tasks.updated_at", "tasks.task_id"),
                // Missing rows have no active task, so the effective timestamp
                // is always the model timestamp. Keep the indexed keyset path.
                ModelListState::Missing => ("models.updated_at", "models.latest_task_id"),
                ModelListState::Ready | ModelListState::All => {
                    (MODEL_UPDATED_SQL, "models.latest_task_id")
                }
            };
            write!(
                sql,
                " AND ({updated} < ? OR ({updated} = ? AND {identifier} < ?))"
            )
            .expect("writing to a String cannot fail");
            values.push(SqlValue::Text(position.updated_at.clone()));
            values.push(SqlValue::Text(position.updated_at.clone()));
            values.push(SqlValue::Text(position.identifier.clone()));
        }
    } else if let Some(position) = position {
        write!(
            sql,
            " AND ({MODEL_GROUP_SQL} > ? OR ({MODEL_GROUP_SQL} = ?
                    AND ({MODEL_UPDATED_SQL} < ? OR ({MODEL_UPDATED_SQL} = ?
                         AND tasks.task_id < ?))))"
        )
        .expect("writing to a String cannot fail");
        values.push(SqlValue::Integer(i64::from(position.group)));
        values.push(SqlValue::Integer(i64::from(position.group)));
        values.push(SqlValue::Text(position.updated_at.clone()));
        values.push(SqlValue::Text(position.updated_at.clone()));
        values.push(SqlValue::Text(position.identifier.clone()));
    }
    match request.state {
        ModelListState::Pending => {
            sql.push_str(" ORDER BY tasks.updated_at DESC, tasks.task_id DESC LIMIT ?");
        }
        ModelListState::Ready => {
            sql.push_str(" ORDER BY ");
            sql.push_str(MODEL_UPDATED_SQL);
            sql.push_str(" DESC, models.latest_task_id DESC LIMIT ?");
        }
        ModelListState::Missing => {
            sql.push_str(" ORDER BY models.updated_at DESC, models.latest_task_id DESC LIMIT ?");
        }
        ModelListState::All => write!(
            sql,
            " ORDER BY {MODEL_GROUP_SQL} ASC, {MODEL_UPDATED_SQL} DESC, tasks.task_id DESC LIMIT ?"
        )
        .expect("writing to a String cannot fail"),
    }
    values.push(SqlValue::Integer(to_query_limit(limit)?));
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(values), |row| {
        Ok((
            row_to_model(row)?,
            row_to_prefixed_task(row)?,
            row.get("requested_revision")?,
        ))
    })?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_unbound_import_rows(
    connection: &Connection,
    request: &ListRequest,
    position: Option<&RegistryListPosition>,
    limit: usize,
) -> Result<Vec<(TaskRecord, UnboundImportListInput)>, RegistryError> {
    if !matches!(request.state, ModelListState::Pending | ModelListState::All)
        || request
            .source
            .is_some_and(|source| source != ModelSource::Local)
        || position.is_some_and(|position| position.group > 0)
        || request.query.as_ref().is_some_and(|query| {
            !matches!(
                query.mode,
                TargetQueryMode::Universal | TargetQueryMode::NameFilter
            )
        })
    {
        return Ok(Vec::new());
    }
    let mut sql = format!(
        "SELECT tasks.*,
                json_extract(task_requests.request_json, '$.name.display') AS input_name,
                json_extract(task_requests.request_json, '$.label') AS input_label,
                json_extract(task_requests.request_json, '$.ownership') AS input_ownership,
                json_extract(task_requests.request_json, '$.storage_root') AS input_storage_root
         FROM tasks JOIN task_requests USING (task_id)
         WHERE tasks.kind = 'import' AND tasks.model_id IS NULL
           AND tasks.status IN {ACTIVE_TASK_SQL}"
    );
    let mut values = Vec::new();
    if let Some(query) = &request.query {
        append_unbound_import_query(&mut sql, &mut values, query)?;
    }
    if let Some(position) = position {
        sql.push_str(" AND (tasks.updated_at < ? OR (tasks.updated_at = ? AND tasks.task_id < ?))");
        values.push(SqlValue::Text(position.updated_at.clone()));
        values.push(SqlValue::Text(position.updated_at.clone()));
        values.push(SqlValue::Text(position.identifier.clone()));
    }
    sql.push_str(" ORDER BY tasks.updated_at DESC, tasks.task_id DESC LIMIT ?");
    values.push(SqlValue::Integer(to_query_limit(limit)?));
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(values), |row| {
        Ok((
            row_to_task(row)?,
            UnboundImportListInput {
                name: row.get("input_name")?,
                label: row.get("input_label")?,
                ownership: parse_column(row, "input_ownership")?,
                storage_root: parse_path(row, "input_storage_root")?,
            },
        ))
    })?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_task_list_rows(
    connection: &Connection,
    request: &TaskListRequest,
    active: bool,
    position: Option<&RegistryListPosition>,
    limit: Option<usize>,
) -> Result<Vec<(TaskRecord, String)>, RegistryError> {
    let mut sql = format!(
        "SELECT tasks.*, {TASK_INPUT_NAME_SQL} AS input_name
         FROM tasks JOIN task_requests USING (task_id) WHERE "
    );
    if active {
        write!(sql, "tasks.status IN {ACTIVE_TASK_SQL}").expect("writing to a String cannot fail");
    } else {
        match request.state {
            TaskListState::Default | TaskListState::Failed => {
                sql.push_str("tasks.status = 'failed'");
            }
            TaskListState::Completed => sql.push_str("tasks.status = 'completed'"),
            TaskListState::Canceled => sql.push_str("tasks.status = 'canceled'"),
            TaskListState::All => {
                sql.push_str("tasks.status IN ('completed', 'failed', 'canceled')");
            }
            TaskListState::Active => return Ok(Vec::new()),
        }
    }
    let mut values = Vec::new();
    if let Some(kind) = request.kind {
        sql.push_str(" AND tasks.kind = ?");
        values.push(SqlValue::Text(kind.as_str().to_owned()));
    }
    if let Some(query) = &request.query {
        append_task_model_query(&mut sql, &mut values, query)?;
    }
    if let Some(position) = position {
        sql.push_str(" AND (tasks.updated_at < ? OR (tasks.updated_at = ? AND tasks.task_id < ?))");
        values.push(SqlValue::Text(position.updated_at.clone()));
        values.push(SqlValue::Text(position.updated_at.clone()));
        values.push(SqlValue::Text(position.identifier.clone()));
    }
    sql.push_str(" ORDER BY tasks.updated_at DESC, tasks.task_id DESC");
    if let Some(limit) = limit {
        sql.push_str(" LIMIT ?");
        values.push(SqlValue::Integer(to_query_limit(limit)?));
    }
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(values), |row| {
        Ok((row_to_task(row)?, row.get::<_, String>("input_name")?))
    })?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_tasks_with_inputs(
    connection: &Connection,
    sql: &str,
    values: Vec<SqlValue>,
) -> Result<Vec<(TaskRecord, TaskInput)>, RegistryError> {
    let mut statement = connection.prepare(sql)?;
    let rows = statement.query_map(params_from_iter(values), |row| {
        let task = row_to_task(row)?;
        let json = row.get::<_, String>("request_json")?;
        let input = serde_json::from_str(&json).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                json.len(),
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
        Ok((task, input))
    })?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

struct TargetResolutionQueries {
    model_filter: String,
    model_values: Vec<SqlValue>,
    task_filter: String,
    task_values: Vec<SqlValue>,
}

#[allow(clippy::too_many_lines)]
fn target_query_resolution_queries(
    query: &TargetQuery,
) -> Result<TargetResolutionQueries, RegistryError> {
    query
        .validate()
        .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
    match query.mode {
        TargetQueryMode::ModelIdFilter => {
            let selector = query.model_id.as_ref().expect("validated model ID query");
            let (model_filter, model_values) =
                id_selector_filter("models.model_id", selector.as_str(), selector.is_exact());
            let (task_filter, task_values) =
                id_selector_filter("tasks.model_id", selector.as_str(), selector.is_exact());
            return Ok(TargetResolutionQueries {
                model_filter,
                model_values,
                task_filter,
                task_values,
            });
        }
        TargetQueryMode::TaskIdFilter => {
            let selector = query.task_id.as_ref().expect("validated task ID query");
            let (task_filter, task_values) =
                id_selector_filter("tasks.task_id", selector.as_str(), selector.is_exact());
            return Ok(TargetResolutionQueries {
                model_filter: "0".to_owned(),
                model_values: Vec::new(),
                task_filter,
                task_values,
            });
        }
        TargetQueryMode::Universal | TargetQueryMode::NameFilter => {}
    }

    let raw = query.raw.as_deref().unwrap_or_default();
    let normalized = query
        .normalized_name
        .clone()
        .unwrap_or_else(|| nfkc_casefold(raw));
    let (name_model_filter, name_model_values) = if query.mode == TargetQueryMode::Universal {
        (
            "((models.source IN ('local', 'modelship')
                AND instr(models.normalized_name, ?) > 0) OR
               (models.source IN ('modelscope', 'huggingface') AND
                instr(modelship_nfkc_casefold(
                    models.namespace || '/' || models.repository), ?) > 0))"
                .to_owned(),
            vec![
                SqlValue::Text(normalized.clone()),
                SqlValue::Text(normalized.clone()),
            ],
        )
    } else {
        (
            "((models.source IN ('local', 'modelship') AND models.normalized_name = ?) OR
               (models.source IN ('modelscope', 'huggingface') AND
                models.namespace || '/' || models.repository = ?))"
                .to_owned(),
            vec![
                SqlValue::Text(normalized.clone()),
                SqlValue::Text(raw.to_owned()),
            ],
        )
    };
    let (name_task_filter, name_task_values) = if query.mode == TargetQueryMode::Universal {
        (
            format!("instr(modelship_nfkc_casefold({TASK_INPUT_NAME_SQL}), ?) > 0"),
            vec![SqlValue::Text(normalized)],
        )
    } else {
        (
            format!(
                "(({TASK_INPUT_SOURCE_SQL} IN ('local', 'modelship')
                    AND modelship_nfkc_casefold({TASK_INPUT_NAME_SQL}) = ?) OR
                  ({TASK_INPUT_SOURCE_SQL} IN ('modelscope', 'huggingface')
                    AND {TASK_INPUT_NAME_SQL} = ?))"
            ),
            vec![SqlValue::Text(normalized), SqlValue::Text(raw.to_owned())],
        )
    };

    let mut model_clauses = vec![name_model_filter.clone()];
    let mut model_values = name_model_values.clone();
    let mut task_clauses = vec![format!(
        "({name_task_filter}) OR tasks.model_id IN (
             SELECT models.model_id FROM models WHERE {name_model_filter}
         )"
    )];
    let mut task_values = name_task_values;
    task_values.extend(name_model_values);

    if query.mode == TargetQueryMode::Universal {
        if let Ok(selector) = raw.parse::<ModelIdSelector>() {
            model_clauses.push("substr(models.model_id, 1, length(?)) = ?".to_owned());
            model_values.push(SqlValue::Text(selector.as_str().to_owned()));
            model_values.push(SqlValue::Text(selector.as_str().to_owned()));
            task_clauses.push("substr(tasks.model_id, 1, length(?)) = ?".to_owned());
            task_values.push(SqlValue::Text(selector.as_str().to_owned()));
            task_values.push(SqlValue::Text(selector.as_str().to_owned()));
        }
        if let Ok(selector) = raw.parse::<TaskIdSelector>() {
            task_clauses.push("substr(tasks.task_id, 1, length(?)) = ?".to_owned());
            task_values.push(SqlValue::Text(selector.as_str().to_owned()));
            task_values.push(SqlValue::Text(selector.as_str().to_owned()));
        }
        if let Ok(reference) = raw.parse::<RemoteModelRef>() {
            let (remote_model_clause, remote_model_values) = remote_model_filter(&reference);
            model_clauses.push(remote_model_clause.clone());
            model_values.extend(remote_model_values.iter().cloned());

            let (remote_task_clause, remote_task_values) =
                remote_task_input_filter("tasks", "task_requests", &reference);
            task_clauses.push(format!(
                "({remote_task_clause}) OR tasks.model_id IN (
                     SELECT models.model_id FROM models WHERE {remote_model_clause}
                 )"
            ));
            task_values.extend(remote_task_values);
            task_values.extend(remote_model_values);
        }
    }

    let mut model_filter = format!("({})", model_clauses.join(" OR "));
    let mut task_filter = format!("({})", task_clauses.join(" OR "));
    if let Some(source) = query.source_filter {
        model_filter.push_str(" AND models.source = ?");
        model_values.push(SqlValue::Text(source.as_str().to_owned()));
        write!(task_filter, " AND {TASK_INPUT_SOURCE_SQL} = ?")
            .expect("writing to a String cannot fail");
        task_values.push(SqlValue::Text(source.as_str().to_owned()));
    }
    Ok(TargetResolutionQueries {
        model_filter,
        model_values,
        task_filter,
        task_values,
    })
}

fn id_selector_filter(column: &str, selector: &str, exact: bool) -> (String, Vec<SqlValue>) {
    let value = SqlValue::Text(selector.to_owned());
    if exact {
        (format!("{column} = ?"), vec![value])
    } else {
        (
            format!("substr({column}, 1, length(?)) = ?"),
            vec![value.clone(), value],
        )
    }
}

fn target_resolution_queries(target: &TargetSelector) -> TargetResolutionQueries {
    match target {
        TargetSelector::ModelId(selector) => {
            let value = SqlValue::Text(selector.as_str().to_owned());
            TargetResolutionQueries {
                model_filter: "substr(models.model_id, 1, length(?)) = ?".to_owned(),
                model_values: vec![value.clone(), value.clone()],
                task_filter: "tasks.model_id IN (
                         SELECT models.model_id FROM models
                         WHERE substr(models.model_id, 1, length(?)) = ?
                     )"
                .to_owned(),
                task_values: vec![value.clone(), value],
            }
        }
        TargetSelector::TaskId(selector) => {
            let value = SqlValue::Text(selector.as_str().to_owned());
            TargetResolutionQueries {
                model_filter: "models.model_id IN (
                         SELECT tasks.model_id FROM tasks
                         WHERE substr(tasks.task_id, 1, length(?)) = ?
                     )"
                .to_owned(),
                model_values: vec![value.clone(), value.clone()],
                task_filter: "substr(tasks.task_id, 1, length(?)) = ?".to_owned(),
                task_values: vec![value.clone(), value],
            }
        }
        TargetSelector::RemoteModel(reference) => {
            let (model_filter, model_values) = remote_model_filter(reference);
            let (direct_task_filter, mut task_values) =
                remote_task_input_filter("tasks", "task_requests", reference);
            task_values.extend(model_values.iter().cloned());
            TargetResolutionQueries {
                model_filter: model_filter.clone(),
                model_values,
                task_filter: format!(
                    "({direct_task_filter}) OR tasks.model_id IN (
                         SELECT models.model_id FROM models WHERE {model_filter}
                     )"
                ),
                task_values,
            }
        }
        TargetSelector::LocalName(name) => {
            let value = SqlValue::Text(name.normalized().to_owned());
            TargetResolutionQueries {
                model_filter: "models.normalized_name = ?".to_owned(),
                model_values: vec![value.clone()],
                task_filter: "(tasks.kind = 'import'
                       AND json_extract(task_requests.request_json, '$.name.normalized') = ?)
                     OR tasks.model_id IN (
                         SELECT models.model_id FROM models WHERE models.normalized_name = ?
                     )"
                .to_owned(),
                task_values: vec![value.clone(), value],
            }
        }
    }
}

fn remote_model_filter(reference: &RemoteModelRef) -> (String, Vec<SqlValue>) {
    let mut direct = String::from("models.namespace = ? AND models.repository = ?");
    let mut direct_values = vec![
        SqlValue::Text(reference.namespace.clone()),
        SqlValue::Text(reference.repository.clone()),
    ];
    if let Some(source) = reference.source {
        direct.push_str(" AND models.source = ?");
        direct_values.push(SqlValue::Text(source.as_str().to_owned()));
    }
    if let Some(revision) = &reference.revision {
        direct.push_str(" AND models.resolved_revision = ?");
        direct_values.push(SqlValue::Text(revision.clone()));
    }
    let (task_filter, task_values) =
        remote_task_input_filter("alias_tasks", "alias_requests", reference);
    let mut values = direct_values;
    values.extend(task_values);
    (
        format!(
            "({direct}) OR EXISTS (
                 SELECT 1 FROM tasks AS alias_tasks
                 JOIN task_requests AS alias_requests USING (task_id)
                 WHERE alias_tasks.model_id = models.model_id AND ({task_filter})
             )"
        ),
        values,
    )
}

fn remote_task_input_filter(
    task_alias: &str,
    request_alias: &str,
    reference: &RemoteModelRef,
) -> (String, Vec<SqlValue>) {
    let mut filter = format!(
        "{task_alias}.kind = 'pull'
         AND json_extract({request_alias}.request_json, '$.model.namespace') = ?
         AND json_extract({request_alias}.request_json, '$.model.repository') = ?"
    );
    let mut values = vec![
        SqlValue::Text(reference.namespace.clone()),
        SqlValue::Text(reference.repository.clone()),
    ];
    if let Some(source) = reference.source {
        write!(
            filter,
            " AND json_extract({request_alias}.request_json, '$.model.source') = ?"
        )
        .expect("writing to a String cannot fail");
        values.push(SqlValue::Text(source.as_str().to_owned()));
    }
    if let Some(revision) = &reference.revision {
        write!(
            filter,
            " AND (
                 json_extract({request_alias}.request_json, '$.model.revision') = ?
                 OR json_extract({request_alias}.request_json, '$.resolved_revision') = ?
             )"
        )
        .expect("writing to a String cannot fail");
        values.push(SqlValue::Text(revision.clone()));
        values.push(SqlValue::Text(revision.clone()));
    }
    (filter, values)
}

fn to_query_limit(limit: usize) -> Result<i64, RegistryError> {
    i64::try_from(limit).map_err(|error| RegistryError::InvalidData(error.to_string()))
}

fn query_models_with_values(
    connection: &Connection,
    sql: &str,
    values: Vec<SqlValue>,
) -> Result<Vec<ModelRecord>, RegistryError> {
    let mut statement = connection.prepare(sql)?;
    let rows = statement.query_map(params_from_iter(values), row_to_model)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_models(connection: &Connection, sql: &str) -> Result<Vec<ModelRecord>, RegistryError> {
    let mut statement = connection.prepare(sql)?;
    let rows = statement.query_map([], row_to_model)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_tasks(connection: &Connection, sql: &str) -> Result<Vec<TaskRecord>, RegistryError> {
    let mut statement = connection.prepare(sql)?;
    let rows = statement.query_map([], row_to_task)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn query_active_tasks_with_inputs(
    connection: &Connection,
) -> Result<Vec<(TaskRecord, TaskInput)>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT tasks.*, task_requests.request_json AS request_json
         FROM tasks JOIN task_requests USING (task_id)
         WHERE tasks.status IN (
             'queued', 'resolving', 'downloading', 'copying',
             'uploading', 'receiving', 'committing', 'verifying'
         )
         ORDER BY tasks.created_at ASC, tasks.task_id ASC",
    )?;
    let rows = statement.query_map([], |row| {
        let task = row_to_task(row)?;
        let json = row.get::<_, String>("request_json")?;
        let input = serde_json::from_str(&json).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                json.len(),
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
        Ok((task, input))
    })?;
    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

fn active_task_conflicts_model(task: &TaskRecord, input: &TaskInput, model: &ModelRecord) -> bool {
    if task.model_id.as_ref() == Some(&model.model_id) {
        return true;
    }
    let TaskInput::Import {
        name,
        ownership,
        source_path,
        storage_root,
        ..
    } = input
    else {
        return false;
    };
    if model.source != ModelSource::Local
        || model.ownership != *ownership
        || model.normalized_name.as_deref() != Some(name.normalized())
    {
        return false;
    }
    match ownership {
        Ownership::External => model.canonical_source_path.as_ref() == Some(source_path),
        Ownership::Managed => model.canonical_storage_root.as_ref() == Some(storage_root),
    }
}

fn row_to_remote_peer(row: &rusqlite::Row<'_>) -> rusqlite::Result<RemotePeerRecord> {
    Ok(RemotePeerRecord {
        node_id: parse_column(row, "node_id")?,
        node_public_key: row.get("node_public_key")?,
        alias: row.get("alias")?,
        last_observed_ip: row.get("last_observed_ip")?,
        catalog_generation: nonnegative_integer(row, "catalog_generation")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn row_to_remote_endpoint(row: &rusqlite::Row<'_>) -> rusqlite::Result<RemoteEndpointRecord> {
    let trust_mode = match row.get::<_, String>("trust_mode")?.as_str() {
        "public_pki" => EndpointTrustMode::PublicPki,
        "private_ca" => EndpointTrustMode::PrivateCa,
        "pinned_spki" => EndpointTrustMode::PinnedSpki,
        other => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid endpoint trust mode: {other}"),
                )
                .into(),
            ));
        }
    };
    Ok(RemoteEndpointRecord {
        endpoint_id: row.get("endpoint_id")?,
        peer_node_id: parse_column(row, "peer_node_id")?,
        normalized_url: row.get("normalized_url")?,
        preferred: row.get("preferred")?,
        trust_mode,
        trust_ref: row.get("trust_ref")?,
        tls_spki_sha256: row.get("tls_spki_sha256")?,
        last_verified_ip: row.get("last_verified_ip")?,
        verified_at: row.get("verified_at")?,
    })
}

fn remote_endpoints_for_peer(
    connection: &Connection,
    node_id: &NodeId,
) -> Result<Vec<RemoteEndpointRecord>, RegistryError> {
    let mut statement = connection.prepare(
        "SELECT * FROM remote_endpoints WHERE peer_node_id = ?1
         ORDER BY preferred DESC, normalized_url ASC, endpoint_id ASC",
    )?;
    statement
        .query_map([node_id.as_str()], row_to_remote_endpoint)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

fn row_to_server_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<ServerSessionRecord> {
    Ok(ServerSessionRecord {
        session_id: row.get("session_id")?,
        client_node_id: parse_column(row, "client_node_id")?,
        access_token_digest: row.get("access_token_digest")?,
        revoke_token_digest: row.get("revoke_token_digest")?,
        key_generation: nonnegative_integer(row, "key_generation")?,
        expires_at: row.get("expires_at")?,
        revoked_at: row.get("revoked_at")?,
        created_at: row.get("created_at")?,
    })
}

fn row_to_client_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<ClientSessionRecord> {
    let revocation_state = match row.get::<_, String>("revocation_state")?.as_str() {
        "not_needed" => ClientRevocationState::NotNeeded,
        "pending" => ClientRevocationState::Pending,
        "revoked" => ClientRevocationState::Revoked,
        "expired" => ClientRevocationState::Expired,
        other => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid client revocation state: {other}"),
                )
                .into(),
            ));
        }
    };
    Ok(ClientSessionRecord {
        peer_node_id: parse_column(row, "peer_node_id")?,
        session_id: row.get("session_id")?,
        access_credential_ref: row.get("access_credential_ref")?,
        revoke_credential_ref: row.get("revoke_credential_ref")?,
        expires_at: row.get("expires_at")?,
        local_generation: nonnegative_integer(row, "local_generation")?,
        disabled: row.get("disabled")?,
        revocation_state,
        next_retry_at: row.get("next_retry_at")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn row_to_model(row: &rusqlite::Row<'_>) -> rusqlite::Result<ModelRecord> {
    Ok(ModelRecord {
        model_id: parse_column(row, "model_id")?,
        source: parse_column(row, "source")?,
        ownership: parse_column(row, "ownership")?,
        namespace: row.get("namespace")?,
        repository: row.get("repository")?,
        display_name: row.get("display_name")?,
        normalized_name: row.get("normalized_name")?,
        resolved_revision: row.get("resolved_revision")?,
        content_digest: parse_optional_column(row, "content_digest")?,
        canonical_storage_root: parse_optional_path(row, "canonical_storage_root")?,
        canonical_source_path: parse_optional_path(row, "canonical_source_path")?,
        final_path: parse_path(row, "final_path")?,
        label: row.get("label")?,
        source_peer_id: parse_optional_column(row, "source_peer_id")?,
        source_ip_at_transfer: row.get("source_ip_at_transfer")?,
        source_endpoint: row.get("source_endpoint")?,
        remote_origin: parse_optional_json(row, "remote_origin_json")?,
        state: parse_column(row, "state")?,
        state_version: row.get("state_version")?,
        latest_task_id: parse_optional_column(row, "latest_task_id")?,
        file_count: row
            .get::<_, Option<i64>>("file_count")?
            .map(u64::try_from)
            .transpose()
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Integer,
                    Box::new(error),
                )
            })?,
        size_bytes: row
            .get::<_, Option<i64>>("size_bytes")?
            .map(u64::try_from)
            .transpose()
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Integer,
                    Box::new(error),
                )
            })?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        ready_at: row.get("ready_at")?,
        removed_at: row.get("removed_at")?,
        superseded_at: row.get("superseded_at")?,
    })
}

fn parse_optional_json<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: &str,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(column)?
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
}

fn row_to_task(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        task_id: parse_column(row, "task_id")?,
        kind: parse_column(row, "kind")?,
        model_id: parse_optional_column(row, "model_id")?,
        parent_task_id: parse_optional_column(row, "parent_task_id")?,
        import_ownership: parse_optional_column(row, "import_ownership")?,
        remote_peer_id: parse_optional_column(row, "remote_peer_id")?,
        remote_model_id: parse_optional_column(row, "remote_model_id")?,
        remote_task_id: parse_optional_column(row, "remote_task_id")?,
        operation_id: parse_optional_column(row, "operation_id")?,
        remote_commit_status: row.get("remote_commit_status")?,
        remote_cancel_pending: row.get("remote_cancel_pending")?,
        progress_phase: row.get("progress_phase")?,
        status: parse_column(row, "status")?,
        state_version: row.get("state_version")?,
        bytes_total: nonnegative_optional_integer(row, "bytes_total")?,
        bytes_completed: nonnegative_integer(row, "bytes_completed")?,
        files_total: nonnegative_optional_integer(row, "files_total")?,
        files_completed: nonnegative_integer(row, "files_completed")?,
        current_file: row.get("current_file")?,
        speed_bytes_per_second: nonnegative_optional_integer(row, "speed_bytes_per_second")?,
        eta_seconds: nonnegative_optional_integer(row, "eta_seconds")?,
        error_code: row.get("error_code")?,
        error_message: row.get("error_message")?,
        error_retryable: row.get("error_retryable")?,
        error_action: row.get("error_action")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        started_at: row.get("started_at")?,
        heartbeat_at: row.get("heartbeat_at")?,
        finished_at: row.get("finished_at")?,
    })
}

fn row_to_prefixed_task(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        task_id: parse_column(row, "task_task_id")?,
        kind: parse_column(row, "task_kind")?,
        model_id: parse_optional_column(row, "task_model_id")?,
        parent_task_id: parse_optional_column(row, "task_parent_task_id")?,
        import_ownership: parse_optional_column(row, "task_import_ownership")?,
        remote_peer_id: parse_optional_column(row, "task_remote_peer_id")?,
        remote_model_id: parse_optional_column(row, "task_remote_model_id")?,
        remote_task_id: parse_optional_column(row, "task_remote_task_id")?,
        operation_id: parse_optional_column(row, "task_operation_id")?,
        remote_commit_status: row.get("task_remote_commit_status")?,
        remote_cancel_pending: row.get("task_remote_cancel_pending")?,
        progress_phase: row.get("task_progress_phase")?,
        status: parse_column(row, "task_status")?,
        state_version: row.get("task_state_version")?,
        bytes_total: nonnegative_optional_integer(row, "task_bytes_total")?,
        bytes_completed: nonnegative_integer(row, "task_bytes_completed")?,
        files_total: nonnegative_optional_integer(row, "task_files_total")?,
        files_completed: nonnegative_integer(row, "task_files_completed")?,
        current_file: row.get("task_current_file")?,
        speed_bytes_per_second: nonnegative_optional_integer(row, "task_speed_bytes_per_second")?,
        eta_seconds: nonnegative_optional_integer(row, "task_eta_seconds")?,
        error_code: row.get("task_error_code")?,
        error_message: row.get("task_error_message")?,
        error_retryable: row.get("task_error_retryable")?,
        error_action: row.get("task_error_action")?,
        created_at: row.get("task_created_at")?,
        updated_at: row.get("task_updated_at")?,
        started_at: row.get("task_started_at")?,
        heartbeat_at: row.get("task_heartbeat_at")?,
        finished_at: row.get("task_finished_at")?,
    })
}

fn nonnegative_integer(row: &rusqlite::Row<'_>, column: &str) -> rusqlite::Result<u64> {
    let value: i64 = row.get(column)?;
    u64::try_from(value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Integer,
            Box::new(error),
        )
    })
}

fn nonnegative_optional_integer(
    row: &rusqlite::Row<'_>,
    column: &str,
) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(column)?
        .map(u64::try_from)
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })
}

fn to_required_i64(value: u64) -> Result<i64, RegistryError> {
    i64::try_from(value).map_err(|error| RegistryError::InvalidData(error.to_string()))
}

fn to_i64(value: Option<u64>) -> Result<Option<i64>, RegistryError> {
    value.map(to_required_i64).transpose()
}

fn parse_column<T>(row: &rusqlite::Row<'_>, column: &str) -> rusqlite::Result<T>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    let value: String = row.get(column)?;
    value.parse().map_err(|error: T::Err| {
        rusqlite::Error::FromSqlConversionFailure(
            value.len(),
            rusqlite::types::Type::Text,
            Box::new(io::Error::new(
                io::ErrorKind::InvalidData,
                error.to_string(),
            )),
        )
    })
}

fn parse_optional_column<T>(row: &rusqlite::Row<'_>, column: &str) -> rusqlite::Result<Option<T>>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    row.get::<_, Option<String>>(column)?
        .map(|value| {
            value.parse().map_err(|error: T::Err| {
                rusqlite::Error::FromSqlConversionFailure(
                    value.len(),
                    rusqlite::types::Type::Text,
                    Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        error.to_string(),
                    )),
                )
            })
        })
        .transpose()
}

fn parse_path(row: &rusqlite::Row<'_>, column: &str) -> rusqlite::Result<CanonicalPath> {
    let value: String = row.get(column)?;
    CanonicalPath::new(&value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            value.len(),
            rusqlite::types::Type::Text,
            Box::new(io::Error::new(
                io::ErrorKind::InvalidData,
                error.to_string(),
            )),
        )
    })
}

fn parse_optional_path(
    row: &rusqlite::Row<'_>,
    column: &str,
) -> rusqlite::Result<Option<CanonicalPath>> {
    row.get::<_, Option<String>>(column)?
        .map(|value| {
            CanonicalPath::new(&value).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    value.len(),
                    rusqlite::types::Type::Text,
                    Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        error.to_string(),
                    )),
                )
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::v1::domain::{LocalModelName, RemoteSource};
    use crate::v1::pull::ChecksumKind;
    use tempfile::TempDir;

    const NOW: &str = "2026-08-20T10:00:00.000Z";

    fn canonical(value: &str) -> CanonicalPath {
        CanonicalPath::new(value).unwrap()
    }

    fn name(value: &str) -> LocalModelName {
        LocalModelName::from_normalized_parts(value, value.to_lowercase()).unwrap()
    }

    fn digest(character: char) -> ContentDigest {
        character.to_string().repeat(64).parse().unwrap()
    }

    fn remote_model(model_id: &str, root: &str) -> NewModel {
        NewModel {
            model_id: model_id.parse().unwrap(),
            identity: ModelIdentity::remote(
                RemoteSource::Huggingface,
                "Qwen",
                "Qwen3",
                "abc123",
                canonical(root),
            )
            .unwrap(),
            final_path: canonical(&format!("{root}/huggingface/Qwen/Qwen3/abc123")),
            label: None,
            state: ModelState::Pending,
            created_at: NOW.to_owned(),
        }
    }

    fn local_model(model_id: &str, identity: ModelIdentity, final_path: &str) -> NewModel {
        NewModel {
            model_id: model_id.parse().unwrap(),
            identity,
            final_path: canonical(final_path),
            label: Some("local label".to_owned()),
            state: ModelState::Ready,
            created_at: NOW.to_owned(),
        }
    }

    fn import_task(task_id: &str, ownership: Ownership) -> NewTask {
        NewTask {
            task_id: task_id.parse().unwrap(),
            kind: TaskKind::Import,
            model_id: None,
            parent_task_id: None,
            import_ownership: Some(ownership),
            created_at: NOW.to_owned(),
        }
    }

    fn import_input(ownership: Ownership, replace: bool) -> TaskInput {
        TaskInput::Import {
            source_path: canonical("/imports/qwen"),
            name: name("Qwen-Local"),
            label: Some("local label".to_owned()),
            ownership,
            storage_root: match ownership {
                Ownership::External => canonical("/imports/qwen"),
                Ownership::Managed => canonical("/models"),
            },
            replace,
        }
    }

    fn pull_task(model_id: &ModelId) -> NewTask {
        NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        }
    }

    fn pull_input(source: RemoteSource) -> TaskInput {
        TaskInput::Pull {
            model: format!("{}:Qwen/Qwen3@main", source.as_str())
                .parse()
                .unwrap(),
            source,
            resolved_revision: "abc123".to_owned(),
            storage_root: canonical("/models"),
            staging_key: "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            replace: false,
        }
    }

    fn manifest_file() -> ManifestFile {
        ManifestFile {
            relative_path: "weights.bin".to_owned(),
            size_bytes: Some(3),
            checksum_kind: super::super::pull::ChecksumKind::Sha256,
            checksum_value: Some("a".repeat(64)),
            source_etag: Some("fixture-etag".to_owned()),
        }
    }

    fn modelship_task(task_id: &str, parent_task_id: Option<TaskId>) -> NewTask {
        NewTask {
            task_id: task_id.parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: None,
            parent_task_id,
            import_ownership: None,
            created_at: NOW.to_owned(),
        }
    }

    fn test_peer_node_id(seed: char) -> NodeId {
        let public_key = seed.to_string().repeat(64);
        let public_key = decode_lower_hex_32(&public_key).unwrap();
        format!("node_{:x}", Sha256::digest(public_key))
            .parse()
            .unwrap()
    }

    fn register_remote_peer(registry: &mut Registry, seed: char) -> NodeId {
        let node_id = test_peer_node_id(seed);
        let endpoint_id = match seed {
            'b' => "end_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            'c' => "end_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            'd' => "end_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            _ => panic!("unsupported test peer seed"),
        };
        let normalized_url = match seed {
            'b' => "https://10.0.0.8:42137",
            'c' => "https://10.0.0.8:42138",
            'd' => "https://10.0.0.8:42139",
            _ => panic!("unsupported test peer seed"),
        };
        let peer = RemotePeerRecord {
            node_id: node_id.clone(),
            node_public_key: seed.to_string().repeat(64),
            alias: Some(format!("peer-{seed}")),
            last_observed_ip: Some("10.0.0.8".to_owned()),
            catalog_generation: 0,
            created_at: NOW.to_owned(),
            updated_at: NOW.to_owned(),
        };
        let endpoint = RemoteEndpointRecord {
            endpoint_id: endpoint_id.to_owned(),
            peer_node_id: node_id.clone(),
            normalized_url: normalized_url.to_owned(),
            preferred: true,
            trust_mode: EndpointTrustMode::PinnedSpki,
            trust_ref: Some(seed.to_string().repeat(64)),
            tls_spki_sha256: seed.to_string().repeat(64),
            last_verified_ip: Some("10.0.0.8".to_owned()),
            verified_at: NOW.to_owned(),
        };
        registry
            .upsert_remote_peer_endpoint(&peer, &endpoint)
            .unwrap();
        node_id
    }

    fn modelship_input(
        peer: char,
        display_name: &str,
        expected_content_digest: ContentDigest,
        staging_key: &str,
    ) -> TaskInput {
        TaskInput::ModelshipPull(Box::new(ModelshipPullInput {
            remote_peer_id: test_peer_node_id(peer),
            remote_model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            name: name(display_name),
            expected_content_digest: Some(expected_content_digest),
            storage_root: canonical("/models"),
            staging_key: staging_key.to_owned(),
            operation_id: OperationId::new(),
            source_endpoint: "https://10.0.0.8:42137".to_owned(),
            source_ip: "10.0.0.8".to_owned(),
            remote_origin: None,
            replace: false,
            preparation_generation: 1,
        }))
    }

    fn push_input(peer: char, source_model_id: &ModelId, staging_key: &str) -> TaskInput {
        TaskInput::ModelshipPush(Box::new(ModelshipPushInput {
            remote_peer_id: test_peer_node_id(peer),
            source_model_id: source_model_id.clone(),
            storage_root: canonical("/models"),
            staging_key: staging_key.to_owned(),
            operation_id: OperationId::new(),
            idempotency_key: format!("push-{source_model_id}"),
            preparation_generation: 1,
        }))
    }

    fn remote_file(
        index: u64,
        relative_path: &str,
        size_bytes: u64,
        hash: char,
    ) -> RemoteManifestFile {
        RemoteManifestFile {
            file_index: index,
            relative_path: relative_path.to_owned(),
            size_bytes,
            sha256: hash.to_string().repeat(64),
        }
    }

    fn remote_content_digest(files: &[RemoteManifestFile]) -> ContentDigest {
        let mut builder = ContentDigestBuilder::new();
        let mut total_size = 0_u64;
        for file in files {
            builder.push(file).unwrap();
            total_size = total_size.checked_add(file.size_bytes).unwrap();
        }
        builder
            .finish(u64::try_from(files.len()).unwrap(), total_size, None)
            .unwrap()
    }

    fn remote_page(
        export_id: &ExportId,
        page_index: u32,
        final_page: bool,
        all_files: &[RemoteManifestFile],
        items: &[RemoteManifestFile],
    ) -> RemoteManifestPage {
        let total_size_bytes = all_files.iter().map(|file| file.size_bytes).sum();
        let content_digest = remote_content_digest(all_files);
        let page_digest = page_digest(
            export_id.as_str(),
            page_index,
            final_page,
            u64::try_from(all_files.len()).unwrap(),
            total_size_bytes,
            &content_digest,
            items,
        )
        .unwrap();
        RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: export_id.to_string(),
            page_index,
            final_page,
            total_files: u64::try_from(all_files.len()).unwrap(),
            total_size_bytes,
            content_digest,
            page_digest,
            items: items.to_vec(),
        }
    }

    fn transfer_page(
        transfer_id: &TransferId,
        page_index: u32,
        final_page: bool,
        all_files: &[RemoteManifestFile],
        items: &[RemoteManifestFile],
    ) -> RemoteManifestPage {
        let total_size_bytes = all_files.iter().map(|file| file.size_bytes).sum();
        let content_digest = remote_content_digest(all_files);
        let page_digest = page_digest(
            transfer_id.as_str(),
            page_index,
            final_page,
            u64::try_from(all_files.len()).unwrap(),
            total_size_bytes,
            &content_digest,
            items,
        )
        .unwrap();
        RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: transfer_id.to_string(),
            page_index,
            final_page,
            total_files: u64::try_from(all_files.len()).unwrap(),
            total_size_bytes,
            content_digest,
            page_digest,
            items: items.to_vec(),
        }
    }

    fn transfer_fixture(
        registry: &mut Registry,
        owner_seed: char,
        files: &[RemoteManifestFile],
    ) -> (
        NodeId,
        CreateTransfer,
        ModelshipReceiveInput,
        RemoteManifestPage,
    ) {
        let owner = register_remote_peer(registry, owner_seed);
        let transfer_id = TransferId::new();
        let operation_id = OperationId::new();
        let content_digest = remote_content_digest(files);
        let total_size_bytes = files.iter().map(|file| file.size_bytes).sum();
        let request = CreateTransfer {
            transfer_id: transfer_id.clone(),
            operation_id: operation_id.clone(),
            owner_node_id: owner.clone(),
            bound_session_id: "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            idempotency_key: format!("fixture-{operation_id}"),
            name: name("Received-Model"),
            content_digest: content_digest.clone(),
            total_files: u64::try_from(files.len()).unwrap(),
            total_size_bytes,
            canonical_storage_root: canonical("/models"),
            reserved_payload_bytes: total_size_bytes,
            reserved_metadata_bytes: 1024 * 1024,
            expires_at: "2026-11-04T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let receive = ModelshipReceiveInput {
            remote_peer_id: owner.clone(),
            name: request.name.clone(),
            content_digest,
            storage_root: request.canonical_storage_root.clone(),
            staging_key: format!("receive-{transfer_id}"),
            operation_id: operation_id.clone(),
            transfer_id,
            source_endpoint: None,
            source_ip: "10.0.0.8".to_owned(),
            remote_origin: None,
        };
        let page = transfer_page(&request.transfer_id, 0, true, files, files);
        (owner, request, receive, page)
    }

    fn assert_fresh_reclaim_keeps_transfer(registry: &mut Registry, expected: &TransferRecord) {
        let reclaimed = registry
            .reclaim_transfer(
                &expected.transfer_id,
                &expected.owner_node_id,
                &expected.bound_session_id,
                true,
                NOW,
            )
            .unwrap();
        assert!(!reclaimed.reset_staging);
        assert_eq!(&reclaimed.transfer, expected);
    }

    fn generated_transfer_file(index: u64, size_bytes: u64) -> RemoteManifestFile {
        remote_file(index, &format!("files/{index:06}.bin"), size_bytes, 'a')
    }

    fn generated_transfer_fixture(
        owner: &NodeId,
        file_count: u64,
        size_bytes: u64,
        display_name: &str,
    ) -> (CreateTransfer, ModelshipReceiveInput) {
        let mut builder = ContentDigestBuilder::new();
        for index in 0..file_count {
            builder
                .push(&generated_transfer_file(index, size_bytes))
                .unwrap();
        }
        let total_size_bytes = file_count.checked_mul(size_bytes).unwrap();
        let content_digest = builder.finish(file_count, total_size_bytes, None).unwrap();
        let transfer_id = TransferId::new();
        let operation_id = OperationId::new();
        let request = CreateTransfer {
            transfer_id: transfer_id.clone(),
            operation_id: operation_id.clone(),
            owner_node_id: owner.clone(),
            bound_session_id: "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            idempotency_key: format!("generated-{operation_id}"),
            name: name(display_name),
            content_digest: content_digest.clone(),
            total_files: file_count,
            total_size_bytes,
            canonical_storage_root: canonical("/models"),
            reserved_payload_bytes: total_size_bytes,
            reserved_metadata_bytes: 128 * 1024 * 1024,
            expires_at: "2026-11-04T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let receive = ModelshipReceiveInput {
            remote_peer_id: owner.clone(),
            name: request.name.clone(),
            content_digest,
            storage_root: request.canonical_storage_root.clone(),
            staging_key: format!("receive-{transfer_id}"),
            operation_id,
            transfer_id,
            source_endpoint: None,
            source_ip: "10.0.0.8".to_owned(),
            remote_origin: None,
        };
        (request, receive)
    }

    fn append_generated_transfer_manifest(
        registry: &mut Registry,
        owner: &NodeId,
        request: &CreateTransfer,
        receive: &ModelshipReceiveInput,
        size_bytes: u64,
    ) -> u32 {
        let page_count = request.total_files.div_ceil(MAX_REMOTE_PAGE_ITEMS as u64);
        for page_index in 0..page_count {
            let first = page_index * MAX_REMOTE_PAGE_ITEMS as u64;
            let end = (first + MAX_REMOTE_PAGE_ITEMS as u64).min(request.total_files);
            let items = (first..end)
                .map(|index| generated_transfer_file(index, size_bytes))
                .collect::<Vec<_>>();
            let page_index = u32::try_from(page_index).unwrap();
            let final_page = end == request.total_files;
            let page = RemoteManifestPage {
                schema_version: "1".to_owned(),
                operation_id: request.transfer_id.to_string(),
                page_index,
                final_page,
                total_files: request.total_files,
                total_size_bytes: request.total_size_bytes,
                content_digest: request.content_digest.clone(),
                page_digest: page_digest(
                    request.transfer_id.as_str(),
                    page_index,
                    final_page,
                    request.total_files,
                    request.total_size_bytes,
                    &request.content_digest,
                    &items,
                )
                .unwrap(),
                items,
            };
            registry
                .append_transfer_manifest_page(
                    &request.transfer_id,
                    owner,
                    &request.bound_session_id,
                    &page,
                    receive,
                    NOW,
                )
                .unwrap();
        }
        u32::try_from(page_count).unwrap()
    }

    #[cfg(target_os = "linux")]
    fn process_rss_kib() -> Option<u64> {
        fs::read_to_string("/proc/self/status")
            .ok()?
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    }

    #[cfg(not(target_os = "linux"))]
    fn process_rss_kib() -> Option<u64> {
        None
    }

    fn import_plan_file(file: &ManifestFile) -> ManifestFile {
        ManifestFile {
            relative_path: file.relative_path.clone(),
            size_bytes: file.size_bytes,
            checksum_kind: super::super::pull::ChecksumKind::None,
            checksum_value: None,
            source_etag: None,
        }
    }

    fn verify_import_file(registry: &mut Registry, task: &TaskRecord) -> TaskRecord {
        let file = manifest_file();
        registry
            .seal_import_manifest(&task.task_id, task.state_version, &[file], NOW)
            .unwrap()
    }

    fn complete_external_import(
        registry: &mut Registry,
        task_id: &str,
        model_id: &str,
        checksum: char,
        replace: bool,
    ) -> Result<ModelId, RegistryError> {
        let task = import_task(task_id, Ownership::External);
        let input = import_input(Ownership::External, replace);
        registry.create_task_with_input(&task, &input)?;
        let resolving = transition(
            registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let mut file = manifest_file();
        file.checksum_value = Some(checksum.to_string().repeat(64));
        let resolved = registry.prepare_import_plan(
            &task.task_id,
            resolving.state_version,
            &[import_plan_file(&file)],
            NOW,
        )?;
        let verifying = transition(
            registry,
            &task.task_id,
            resolved.status,
            resolved.state_version,
            TaskStatus::Verifying,
        );
        let verified = registry.seal_import_manifest(
            &task.task_id,
            verifying.state_version,
            &[file.clone()],
            NOW,
        )?;
        let model = local_model(
            model_id,
            ModelIdentity::LocalExternal {
                name: name("Qwen-Local"),
                content_digest: content_digest(&[file]).unwrap(),
                source_path: canonical("/imports/qwen"),
            },
            "/imports/qwen",
        );
        registry.complete_import_snapshot(&task.task_id, verified.state_version, &model, NOW)
    }

    fn complete_managed_import(
        registry: &mut Registry,
        task_id: &str,
        model_id: &str,
        display_name: &str,
        checksum: char,
    ) -> Result<ModelId, RegistryError> {
        let task = import_task(task_id, Ownership::Managed);
        let input = TaskInput::Import {
            source_path: canonical("/imports/qwen"),
            name: name(display_name),
            label: Some("local label".to_owned()),
            ownership: Ownership::Managed,
            storage_root: canonical("/models"),
            replace: false,
        };
        registry.create_task_with_input(&task, &input)?;
        let resolving = transition(
            registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let mut file = manifest_file();
        file.checksum_value = Some(checksum.to_string().repeat(64));
        let planned = registry.prepare_import_plan(
            &task.task_id,
            resolving.state_version,
            &[import_plan_file(&file)],
            NOW,
        )?;
        let copying = transition(
            registry,
            &task.task_id,
            planned.status,
            planned.state_version,
            TaskStatus::Copying,
        );
        let verifying = transition(
            registry,
            &task.task_id,
            copying.status,
            copying.state_version,
            TaskStatus::Verifying,
        );
        let verified = registry.seal_import_manifest(
            &task.task_id,
            verifying.state_version,
            &[file.clone()],
            NOW,
        )?;
        let digest = content_digest(&[file]).unwrap();
        let final_path = format!("/models/local/{}", digest.as_str());
        let model = local_model(
            model_id,
            ModelIdentity::LocalManaged {
                name: name(display_name),
                content_digest: digest,
                storage_root: canonical("/models"),
            },
            &final_path,
        );
        registry.complete_import_snapshot(&task.task_id, verified.state_version, &model, NOW)
    }

    fn transition(
        registry: &mut Registry,
        task_id: &TaskId,
        status: TaskStatus,
        version: i64,
        next: TaskStatus,
    ) -> TaskRecord {
        let (error_code, error_message, error_retryable) = if next == TaskStatus::Failed {
            (
                Some(ErrorCode::NetworkError),
                Some("fixture failure".to_owned()),
                Some(true),
            )
        } else {
            (None, None, None)
        };
        registry
            .transition_task(
                task_id,
                &TaskTransition {
                    expected_status: status,
                    expected_version: version,
                    next_status: next,
                    changed_at: NOW.to_owned(),
                    error_code,
                    error_message,
                    error_retryable,
                    error_action: None,
                },
            )
            .unwrap()
    }

    fn complete_pull_snapshot(registry: &mut Registry, file: &ManifestFile) -> NewModel {
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        registry
            .create_remote_pull_with_manifest(
                &model,
                &task,
                &pull_input(RemoteSource::Huggingface),
                std::slice::from_ref(file),
                &[SourceAttempt::pending(1, RemoteSource::Huggingface, false)],
            )
            .unwrap();
        let downloading = transition(
            registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Downloading,
        );
        registry
            .update_current_source_attempt(&task.task_id, SourceAttemptStatus::Running, NOW, None)
            .unwrap();
        let verifying = transition(
            registry,
            &task.task_id,
            downloading.status,
            downloading.state_version,
            TaskStatus::Verifying,
        );
        let verified = registry
            .seal_pull_verification(&task.task_id, verifying.state_version, NOW)
            .unwrap();
        registry
            .complete_pull(&task.task_id, verified.state_version, NOW)
            .unwrap();
        model
    }

    #[test]
    fn fresh_database_has_exact_p24_identity_remote_tables_and_reopens() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let registry = Registry::open(&path).unwrap();
        let metadata: (String, String) = registry
            .connection
            .query_row(
                "SELECT schema_version, schema_fingerprint FROM registry_metadata",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            metadata,
            (SCHEMA_VERSION.to_owned(), SCHEMA_FINGERPRINT.to_owned())
        );
        let application_id: i64 = registry
            .connection
            .query_row("PRAGMA application_id", [], |row| row.get(0))
            .unwrap();
        let user_version: i64 = registry
            .connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        let object_table_count: i64 = registry
            .connection
            .query_row(
                "SELECT count(*) FROM sqlite_schema
                 WHERE type = 'table' AND name = 'local_managed_objects'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let delete_intent_table_count: i64 = registry
            .connection
            .query_row(
                "SELECT count(*) FROM sqlite_schema
                 WHERE type = 'table' AND name = 'task_delete_intents'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let remote_table_count: i64 = registry
            .connection
            .query_row(
                "SELECT count(*) FROM sqlite_schema
                 WHERE type = 'table' AND name IN (
                    'remote_identity', 'remote_peers', 'remote_endpoints', 'server_settings'
                 )",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(application_id, APPLICATION_ID);
        assert_eq!(user_version, USER_VERSION);
        assert_eq!(object_table_count, 1);
        assert_eq!(delete_intent_table_count, 1);
        assert_eq!(remote_table_count, 4);
        drop(registry);
        Registry::open(&path).unwrap();
    }

    #[test]
    fn remote_identity_and_server_settings_are_published_atomically_and_remain_stable() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let identity = RemoteIdentityRecord {
            node_id: "node_21fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b9"
                .parse()
                .unwrap(),
            node_public_key: "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
                .to_owned(),
            private_key_ref: "remote/identity.key".to_owned(),
            created_at: NOW.to_owned(),
        };
        let settings = ServerSettingsRecord {
            desired_running: true,
            host: "127.0.0.1".to_owned(),
            port: 42_137,
            foreground: false,
            key_generation: 1,
            bootstrap_key_ref: "remote/server-key".to_owned(),
            tls_mode: TlsMode::SelfSigned,
            tls_cert_ref: "remote/tls/server-cert.pem".to_owned(),
            tls_key_ref: "remote/tls/server-key.pem".to_owned(),
            tls_spki_sha256: "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf"
                .to_owned(),
            last_error_code: None,
            last_error_message: None,
            updated_at: NOW.to_owned(),
        };

        assert!(registry.remote_identity().unwrap().is_none());
        assert!(registry.server_settings().unwrap().is_none());
        registry
            .publish_server_settings(&identity, &settings)
            .unwrap();
        assert_eq!(registry.remote_identity().unwrap(), Some(identity.clone()));
        assert_eq!(registry.server_settings().unwrap(), Some(settings.clone()));

        let conflicting_identity = RemoteIdentityRecord {
            node_id: "node_39f713d0a644253f04529421b9f51b9b08979d08295959c4f3990ee617f5139f"
                .parse()
                .unwrap(),
            node_public_key: "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c"
                .to_owned(),
            private_key_ref: "remote/replacement.key".to_owned(),
            created_at: "2026-08-20T10:01:00.000Z".to_owned(),
        };
        let mut replacement_settings = settings.clone();
        replacement_settings.port = 42_138;
        assert!(matches!(
            registry.publish_server_settings(&conflicting_identity, &replacement_settings),
            Err(RegistryError::InvalidData(_))
        ));
        assert_eq!(registry.remote_identity().unwrap(), Some(identity));
        assert_eq!(registry.server_settings().unwrap(), Some(settings));
    }

    #[test]
    fn server_runtime_state_and_key_generation_updates_are_bounded() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let identity = RemoteIdentityRecord {
            node_id: "node_21fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b9"
                .parse()
                .unwrap(),
            node_public_key: "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
                .to_owned(),
            private_key_ref: "remote/identity.key".to_owned(),
            created_at: NOW.to_owned(),
        };
        let settings = ServerSettingsRecord {
            desired_running: true,
            host: "0.0.0.0".to_owned(),
            port: 42_137,
            foreground: false,
            key_generation: 1,
            bootstrap_key_ref: "remote/server-key".to_owned(),
            tls_mode: TlsMode::Provided,
            tls_cert_ref: "remote/tls/server-cert.pem".to_owned(),
            tls_key_ref: "remote/tls/server-key.pem".to_owned(),
            tls_spki_sha256: "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf"
                .to_owned(),
            last_error_code: None,
            last_error_message: None,
            updated_at: NOW.to_owned(),
        };
        registry
            .publish_server_settings(&identity, &settings)
            .unwrap();

        registry
            .record_server_error(
                ErrorCode::TlsVerificationFailed,
                "certificate and private key do not match",
                "2026-08-20T10:01:00.000Z",
            )
            .unwrap();
        let failed = registry.server_settings().unwrap().unwrap();
        assert_eq!(
            failed.last_error_code.as_deref(),
            Some(ErrorCode::TlsVerificationFailed.as_str())
        );
        assert_eq!(
            failed.last_error_message.as_deref(),
            Some("certificate and private key do not match")
        );

        registry
            .set_server_desired_running(false, false, "2026-08-20T10:02:00.000Z")
            .unwrap();
        let stopped = registry.server_settings().unwrap().unwrap();
        assert!(!stopped.desired_running);
        assert!(stopped.last_error_code.is_none());
        assert!(stopped.last_error_message.is_none());

        registry
            .rotate_server_key_generation(1, 2, "2026-08-20T10:03:00.000Z")
            .unwrap();
        assert_eq!(
            registry.server_settings().unwrap().unwrap().key_generation,
            2
        );
        assert!(matches!(
            registry.rotate_server_key_generation(1, 2, "2026-08-20T10:04:00.000Z"),
            Err(RegistryError::InvalidData(_))
        ));
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p29_client_session_replacement_and_logout_survive_restart() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let node = register_remote_peer(&mut registry, 'b');
        let (peer, endpoints) = registry
            .remote_peer_by_selector(node.as_str())
            .unwrap()
            .unwrap();
        let first = ClientSessionRecord {
            peer_node_id: node.clone(),
            session_id: "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            access_credential_ref: Some("credentials/first-access".to_owned()),
            revoke_credential_ref: Some("credentials/first-revoke".to_owned()),
            expires_at: "2026-08-20T11:00:00.000Z".to_owned(),
            local_generation: 1,
            disabled: false,
            revocation_state: ClientRevocationState::NotNeeded,
            next_retry_at: None,
            created_at: NOW.to_owned(),
            updated_at: NOW.to_owned(),
        };
        assert!(
            registry
                .replace_client_session(&peer, &endpoints[0], &first, NOW, NOW)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            registry.active_client_session(&node, NOW).unwrap(),
            Some(first.clone())
        );
        assert!(
            registry
                .active_client_session(&node, &first.expires_at)
                .unwrap()
                .is_none()
        );

        let retry_at = "2026-08-20T10:02:00.000Z";
        let second = ClientSessionRecord {
            session_id: "ses_01ARZ3NDEKTSV4RRFFQ69G5FAW".to_owned(),
            access_credential_ref: Some("credentials/second-access".to_owned()),
            revoke_credential_ref: Some("credentials/second-revoke".to_owned()),
            local_generation: 2,
            created_at: "2026-08-20T10:01:00.000Z".to_owned(),
            ..first.clone()
        };
        assert_eq!(
            registry
                .replace_client_session(&peer, &endpoints[0], &second, retry_at, &second.created_at)
                .unwrap(),
            vec![first]
        );
        assert_eq!(
            registry.active_client_session(&node, NOW).unwrap(),
            Some(second.clone())
        );
        assert!(registry.due_client_revocations(NOW, 10).unwrap().is_empty());
        let pending_first = registry.due_client_revocations(retry_at, 10).unwrap();
        assert_eq!(pending_first.len(), 1);
        assert!(pending_first[0].disabled);
        assert!(pending_first[0].access_credential_ref.is_none());
        assert_eq!(
            pending_first[0].revoke_credential_ref.as_deref(),
            Some("credentials/first-revoke")
        );

        let before = registry.client_sessions_for_peer(&node).unwrap();
        assert!(
            registry
                .replace_client_session(&peer, &endpoints[0], &second, retry_at, NOW)
                .is_err()
        );
        for (state, retry) in [
            (ClientRevocationState::NotNeeded, None),
            (ClientRevocationState::Pending, None),
            (ClientRevocationState::Revoked, Some(retry_at)),
        ] {
            assert!(
                registry
                    .disable_client_session(&node, &second.session_id, state, retry, NOW)
                    .is_err()
            );
        }
        assert!(
            registry
                .disable_client_session(
                    &test_peer_node_id('c'),
                    &second.session_id,
                    ClientRevocationState::Revoked,
                    None,
                    NOW
                )
                .is_err()
        );
        assert_eq!(registry.client_sessions_for_peer(&node).unwrap(), before);

        let logout_retry = "2026-08-20T10:03:00.000Z";
        registry
            .disable_client_session(
                &node,
                &second.session_id,
                ClientRevocationState::Pending,
                Some(logout_retry),
                retry_at,
            )
            .unwrap();
        let pending = registry.client_sessions_for_peer(&node).unwrap();
        drop(registry);
        let mut registry = Registry::open(&path).unwrap();
        assert_eq!(registry.client_sessions_for_peer(&node).unwrap(), pending);
        assert!(
            registry
                .active_client_session(&node, NOW)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            registry.client_credential_refs().unwrap(),
            BTreeSet::from([
                "credentials/first-revoke".to_owned(),
                "credentials/second-revoke".to_owned(),
            ])
        );
        assert!(
            registry
                .due_client_revocations(logout_retry, 0)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            registry.due_client_revocations(logout_retry, 1).unwrap(),
            pending_first
        );
        assert_eq!(
            registry.due_client_revocations(logout_retry, 10).unwrap(),
            pending
        );
        for (session, state) in pending.iter().zip([
            ClientRevocationState::Revoked,
            ClientRevocationState::Expired,
        ]) {
            registry
                .disable_client_session(&node, &session.session_id, state, None, logout_retry)
                .unwrap();
        }
        drop(registry);
        let registry = Registry::open(&path).unwrap();
        assert!(registry.client_credential_refs().unwrap().is_empty());
        assert!(
            registry
                .due_client_revocations(&second.expires_at, 10)
                .unwrap()
                .is_empty()
        );
        assert!(
            registry
                .client_sessions_for_peer(&node)
                .unwrap()
                .iter()
                .all(|session| session.disabled
                    && session.access_credential_ref.is_none()
                    && session.revoke_credential_ref.is_none()
                    && session.next_retry_at.is_none())
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p25_peer_sessions_alias_and_auth_generation_are_transactional() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let identity = RemoteIdentityRecord {
            node_id: "node_21fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b9"
                .parse()
                .unwrap(),
            node_public_key: "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
                .to_owned(),
            private_key_ref: "remote/identity.key".to_owned(),
            created_at: NOW.to_owned(),
        };
        let settings = ServerSettingsRecord {
            desired_running: true,
            host: "127.0.0.1".to_owned(),
            port: 42_137,
            foreground: false,
            key_generation: 1,
            bootstrap_key_ref: "remote/server-key".to_owned(),
            tls_mode: TlsMode::SelfSigned,
            tls_cert_ref: "remote/tls/server-cert.pem".to_owned(),
            tls_key_ref: "remote/tls/server-key.pem".to_owned(),
            tls_spki_sha256: "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf"
                .to_owned(),
            last_error_code: None,
            last_error_message: None,
            updated_at: NOW.to_owned(),
        };
        registry
            .publish_server_settings(&identity, &settings)
            .unwrap();

        let peer = RemotePeerRecord {
            node_id: "node_39f713d0a644253f04529421b9f51b9b08979d08295959c4f3990ee617f5139f"
                .parse()
                .unwrap(),
            node_public_key: "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c"
                .to_owned(),
            alias: Some("gpu-b".to_owned()),
            last_observed_ip: Some("10.0.0.8".to_owned()),
            catalog_generation: 0,
            created_at: NOW.to_owned(),
            updated_at: NOW.to_owned(),
        };
        let endpoint = RemoteEndpointRecord {
            endpoint_id: "end_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            peer_node_id: peer.node_id.clone(),
            normalized_url: "https://models.example.com:42137".to_owned(),
            preferred: true,
            trust_mode: EndpointTrustMode::PinnedSpki,
            trust_ref: Some(settings.tls_spki_sha256.clone()),
            tls_spki_sha256: settings.tls_spki_sha256.clone(),
            last_verified_ip: Some("10.0.0.8".to_owned()),
            verified_at: NOW.to_owned(),
        };
        registry
            .upsert_remote_peer_endpoint(&peer, &endpoint)
            .unwrap();
        let mut persisted_peer = peer.clone();
        persisted_peer.catalog_generation = 1;
        assert_eq!(
            registry
                .remote_peer_by_selector("gpu-b")
                .unwrap()
                .unwrap()
                .0,
            persisted_peer
        );

        let session = ServerSessionRecord {
            session_id: "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            client_node_id: endpoint.peer_node_id.clone(),
            access_token_digest: "a".repeat(64),
            revoke_token_digest: "b".repeat(64),
            key_generation: 1,
            expires_at: "2026-11-19T10:00:00.000Z".to_owned(),
            revoked_at: None,
            created_at: NOW.to_owned(),
        };
        registry.create_server_session(&peer, &session, 1).unwrap();
        assert_eq!(
            registry
                .authorize_server_session(&session.access_token_digest, NOW)
                .unwrap(),
            ServerSessionAuthorization::Authorized(session.clone())
        );
        assert!(registry.create_server_session(&peer, &session, 2).is_err());

        registry
            .rotate_server_key_generation(1, 2, "2026-08-20T10:01:00.000Z")
            .unwrap();
        assert_eq!(
            registry
                .authorize_server_session(&session.access_token_digest, "2026-08-20T10:01:00.000Z")
                .unwrap(),
            ServerSessionAuthorization::Revoked
        );
        assert_eq!(
            registry
                .revoke_server_session(
                    &session.session_id,
                    &session.revoke_token_digest,
                    "2026-08-20T10:02:00.000Z"
                )
                .unwrap(),
            ServerSessionRevokeResult::Revoked
        );

        let changed = registry
            .set_remote_alias(&endpoint.peer_node_id, Some("archive-b"), NOW)
            .unwrap();
        assert!(changed);
        let renamed = registry
            .remote_peer_by_selector("archive-b")
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(renamed.catalog_generation, 2);
        assert_eq!(renamed.alias.as_deref(), Some("archive-b"));
        assert!(registry.remote_peer_by_selector("gpu-b").unwrap().is_none());
    }

    #[test]
    fn remote_identity_rejects_a_node_id_for_another_public_key() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let identity = RemoteIdentityRecord {
            node_id: format!("node_{}", "0".repeat(64)).parse().unwrap(),
            node_public_key: "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
                .to_owned(),
            private_key_ref: "remote/identity.key".to_owned(),
            created_at: NOW.to_owned(),
        };
        let settings = ServerSettingsRecord {
            desired_running: true,
            host: "127.0.0.1".to_owned(),
            port: 42_137,
            foreground: false,
            key_generation: 1,
            bootstrap_key_ref: "remote/server-key".to_owned(),
            tls_mode: TlsMode::SelfSigned,
            tls_cert_ref: "remote/tls/server-cert.pem".to_owned(),
            tls_key_ref: "remote/tls/server-key.pem".to_owned(),
            tls_spki_sha256: "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf"
                .to_owned(),
            last_error_code: None,
            last_error_message: None,
            updated_at: NOW.to_owned(),
        };

        let error = registry
            .publish_server_settings(&identity, &settings)
            .unwrap_err();
        assert!(
            matches!(error, RegistryError::InvalidData(message) if message.contains("does not match"))
        );
        assert!(registry.remote_identity().unwrap().is_none());
        assert!(registry.server_settings().unwrap().is_none());
    }

    #[test]
    fn non_v2_database_is_rejected_without_any_database_write() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.db");
        let legacy = Connection::open(&path).unwrap();
        legacy
            .execute_batch(
                "CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY);
                 INSERT INTO schema_migrations VALUES (7);",
            )
            .unwrap();
        drop(legacy);
        let before = fs::read(&path).unwrap();

        let error = Registry::open(&path).unwrap_err();

        assert!(matches!(
            error,
            RegistryError::SchemaMismatch { found: None }
        ));
        assert_eq!(error.code(), ErrorCode::RegistrySchemaMismatch);
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(!path.with_extension("db-wal").exists());
        assert!(!path.with_extension("db-shm").exists());
    }

    #[test]
    fn zero_byte_database_is_rejected_without_initialization_or_sidecars() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("zero.db");
        fs::write(&path, []).unwrap();
        let before = fs::read(&path).unwrap();

        let error = Registry::open(&path).unwrap_err();

        assert!(matches!(error, RegistryError::SchemaMismatch { .. }));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(!path.with_extension("db-wal").exists());
        assert!(!path.with_extension("db-shm").exists());
    }

    #[test]
    fn exact_v1_database_is_rejected_without_any_database_write() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry-v1.db");
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "PRAGMA application_id = 0x4d534831; PRAGMA user_version = 1;
                 CREATE TABLE registry_metadata (singleton INTEGER, schema_version TEXT, schema_fingerprint TEXT);
                 INSERT INTO registry_metadata VALUES (1, '1', 'modelship-registry-v1-p5-20260820');",
            )
            .unwrap();
        drop(connection);
        let before = fs::read(&path).unwrap();

        let error = Registry::open(&path).unwrap_err();

        assert!(matches!(
            error,
            RegistryError::SchemaMismatch { found: Some(found) }
                if found.contains("version=1") && found.contains("user_version=1")
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(!path.with_extension("db-wal").exists());
        assert!(!path.with_extension("db-shm").exists());
    }

    #[test]
    fn wrong_v2_fingerprint_is_rejected_without_repair() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("wrong-v2.db");
        drop(Registry::open(&path).unwrap());
        let connection = Connection::open(&path).unwrap();
        connection
            .execute(
                "UPDATE registry_metadata
                 SET schema_fingerprint = 'modelship-registry-v2-wrong'",
                [],
            )
            .unwrap();
        drop(connection);
        let before = fs::read(&path).unwrap();

        let error = Registry::open(&path).unwrap_err();

        assert!(matches!(
            error,
            RegistryError::SchemaMismatch { found: Some(_) }
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn previous_identity_is_rejected_without_changes_or_backups() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(
            "PRAGMA application_id = 0x4d534831; PRAGMA user_version = 2;
             CREATE TABLE registry_metadata (singleton INTEGER, schema_version TEXT, schema_fingerprint TEXT);
             INSERT INTO registry_metadata VALUES (1, '2', 'modelship-registry-v2-p18-20260902');",
        ).unwrap();
        drop(connection);
        let before = fs::read(&path).unwrap();
        let permissions = fs::metadata(&path).unwrap().permissions();

        assert!(matches!(
            Registry::open(&path),
            Err(RegistryError::SchemaMismatch { .. })
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(fs::metadata(&path).unwrap().permissions(), permissions);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn mismatched_wal_registry_preserves_durable_data_and_permissions() {
        for invalid in [
            "PRAGMA application_id = 1;",
            "PRAGMA user_version = 99;",
            "UPDATE registry_metadata SET schema_fingerprint = 'unknown';",
        ] {
            let directory = TempDir::new().unwrap();
            let path = directory.path().join("registry.db");
            let registry = Registry::open(&path).unwrap();
            registry
                .connection
                .execute_batch("PRAGMA wal_autocheckpoint = 0;")
                .unwrap();
            registry.connection.execute_batch(invalid).unwrap();
            let payload = directory.path().join("model.bin");
            fs::write(&payload, b"retained model bytes").unwrap();
            let files = [
                path.clone(),
                path.with_extension("db-wal"),
                path.with_extension("db-shm"),
                payload,
            ];
            let before: Vec<_> = files
                .iter()
                .map(|file| {
                    (
                        fs::read(file).unwrap(),
                        fs::metadata(file).unwrap().permissions(),
                    )
                })
                .collect();

            assert_eq!(
                Registry::open(&path).unwrap_err().code(),
                ErrorCode::RegistrySchemaMismatch
            );
            for (file, (bytes, permissions)) in files.iter().zip(before) {
                let after = fs::read(file).unwrap();
                if file
                    .extension()
                    .is_some_and(|extension| extension == "db-shm")
                {
                    // SQLite read-only readers may update the five transient WAL read marks
                    // at bytes 100..120; the WAL index and all durable data must stay intact.
                    assert_eq!(after.len(), bytes.len());
                    assert!(after[..100] == bytes[..100], "SHM header changed");
                    assert!(after[120..] == bytes[120..], "SHM index changed");
                } else {
                    assert!(after == bytes, "{} changed", file.display());
                }
                assert_eq!(fs::metadata(file).unwrap().permissions(), permissions);
            }
            assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 4);
        }
    }

    #[test]
    fn corrupt_registry_is_rejected_without_changes_or_sidecars() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        fs::write(&path, b"invalid SQLite database").unwrap();
        let before = fs::read(&path).unwrap();
        let permissions = fs::metadata(&path).unwrap().permissions();

        assert_eq!(
            Registry::open(&path).unwrap_err().code(),
            ErrorCode::RegistryOpenFailed
        );
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(fs::metadata(&path).unwrap().permissions(), permissions);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn fresh_schema_failure_rolls_back_all_new_objects_and_identity() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE transfer_files (existing INTEGER);")
            .unwrap();

        assert!(initialize_fresh_schema(&mut connection).is_err());
        let tables: Vec<String> = connection
            .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(tables, ["transfer_files"]);
        assert_eq!(
            connection
                .query_row("PRAGMA application_id", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            connection
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn current_registry_reopens_committed_wal_data_without_reinitializing() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let registry = Registry::open(&path).unwrap();
        registry
            .connection
            .execute_batch(
                "PRAGMA wal_autocheckpoint = 0; UPDATE registry_runtime SET recovery_mode = 1;",
            )
            .unwrap();
        assert!(path.with_extension("db-wal").exists());

        let reopened = Registry::open(&path).unwrap();
        let recovery: i64 = reopened
            .connection
            .query_row(
                "SELECT recovery_mode FROM registry_runtime WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recovery, 1);
        require_exact_identity(&reopened.connection, SCHEMA_FINGERPRINT).unwrap();
        assert!(!directory.path().join("migration-backups").exists());
    }

    #[test]
    fn task_delete_intent_commits_task_and_retains_audit() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let task = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", Ownership::External);
        registry
            .create_task_with_input(&task, &import_input(Ownership::External, false))
            .unwrap();
        let failed = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Failed,
        );
        let intent = registry
            .prepare_delete_intent(&NewTaskDeleteIntent {
                intent_id: "del_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
                operation: DeleteOperation::TaskDelete,
                task_id: Some(task.task_id.clone()),
                storage_root: None,
                staging_key: None,
                staging_path: None,
                task_state: Some(TaskStatus::Failed),
                task_state_version: Some(failed.state_version),
                staging_existed: false,
                staging_action: StagingAction::NotApplicable,
                model_registration: Some(ModelRegistrationAction::NotPresent),
                plan_digest: "a".repeat(64),
                created_at: NOW.to_owned(),
            })
            .unwrap();
        registry
            .mark_delete_intent_deleting(&intent.intent_id, NOW)
            .unwrap();
        registry
            .mark_delete_intent_files_deleted(
                &intent.intent_id,
                StagingAction::NotApplicable,
                false,
                0,
                NOW,
            )
            .unwrap();

        let committed = registry
            .commit_task_delete(&intent.intent_id, &"a".repeat(64), None, NOW)
            .unwrap();

        assert_eq!(committed.status, DeleteIntentStatus::Committed);
        assert_eq!(committed.completed_at.as_deref(), Some(NOW));
        assert!(matches!(
            registry.task(&task.task_id),
            Err(RegistryError::TaskNotFound(_))
        ));
        assert_eq!(
            registry
                .committed_task_delete_intent(&task.task_id)
                .unwrap()
                .unwrap()
                .intent_id,
            intent.intent_id
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn task_delete_commit_rechecks_model_latest_task_guard() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let mut model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        model.state = ModelState::Ready;
        registry.create_model(&model).unwrap();
        let task = pull_task(&model.model_id);
        registry
            .create_task_with_input(&task, &pull_input(RemoteSource::Huggingface))
            .unwrap();
        let failed = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Failed,
        );
        let intent = registry
            .prepare_delete_intent(&NewTaskDeleteIntent {
                intent_id: "del_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
                operation: DeleteOperation::TaskDelete,
                task_id: Some(task.task_id.clone()),
                storage_root: None,
                staging_key: None,
                staging_path: None,
                task_state: Some(TaskStatus::Failed),
                task_state_version: Some(failed.state_version),
                staging_existed: false,
                staging_action: StagingAction::NotApplicable,
                model_registration: Some(ModelRegistrationAction::Kept),
                plan_digest: "b".repeat(64),
                created_at: NOW.to_owned(),
            })
            .unwrap();
        registry
            .mark_delete_intent_deleting(&intent.intent_id, NOW)
            .unwrap();
        registry
            .mark_delete_intent_files_deleted(
                &intent.intent_id,
                StagingAction::NotApplicable,
                false,
                0,
                NOW,
            )
            .unwrap();

        let replacement = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            created_at: "2026-01-02T00:00:00.000Z".to_owned(),
            ..task.clone()
        };
        registry
            .create_task_with_input(&replacement, &pull_input(RemoteSource::Huggingface))
            .unwrap();
        transition(
            &mut registry,
            &replacement.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Failed,
        );
        let model_before = registry.model(&model.model_id).unwrap();
        let intent_before = registry.delete_intent(&intent.intent_id).unwrap();
        let events_before = registry.task_events(&task.task_id, None).unwrap();
        assert_eq!(
            registry
                .task_delete_model_registration(&task.task_id)
                .unwrap(),
            ModelRegistrationAction::Kept
        );
        let error = registry
            .commit_task_delete(
                &intent.intent_id,
                &intent.plan_digest,
                Some(&task.task_id),
                NOW,
            )
            .unwrap_err();
        assert!(matches!(error, RegistryError::StateConflict(id) if id == task.task_id));
        assert_eq!(registry.task(&task.task_id).unwrap(), failed);
        assert_eq!(
            registry.delete_intent(&intent.intent_id).unwrap(),
            intent_before
        );
        assert_eq!(registry.model(&model.model_id).unwrap(), model_before);

        registry
            .connection
            .execute_batch(
                "CREATE TRIGGER reject_delete_commit BEFORE UPDATE OF status ON task_delete_intents
             WHEN NEW.status = 'committed'
             BEGIN SELECT RAISE(ABORT, 'injected commit failure'); END;",
            )
            .unwrap();
        assert!(
            registry
                .commit_task_delete(
                    &intent.intent_id,
                    &intent.plan_digest,
                    Some(&replacement.task_id),
                    NOW,
                )
                .is_err()
        );
        assert_eq!(registry.task(&task.task_id).unwrap(), failed);
        assert_eq!(
            registry.task_events(&task.task_id, None).unwrap(),
            events_before
        );
        assert!(registry.task_input(&task.task_id).is_ok());
        assert_eq!(
            registry.delete_intent(&intent.intent_id).unwrap(),
            intent_before
        );
        assert_eq!(registry.model(&model.model_id).unwrap(), model_before);
        registry
            .connection
            .execute_batch("DROP TRIGGER reject_delete_commit;")
            .unwrap();
        let committed = registry
            .commit_task_delete(
                &intent.intent_id,
                &intent.plan_digest,
                Some(&replacement.task_id),
                NOW,
            )
            .unwrap();
        assert_eq!(committed.status, DeleteIntentStatus::Committed);
        assert!(matches!(
            registry.task(&task.task_id),
            Err(RegistryError::TaskNotFound(_))
        ));
        assert_eq!(registry.model(&model.model_id).unwrap(), model_before);
    }

    #[test]
    fn binding_a_new_task_invalidates_model_state_version() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let mut model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        model.state = ModelState::Ready;
        registry.create_model(&model).unwrap();
        let before = registry.model(&model.model_id).unwrap().state_version;

        let task = pull_task(&model.model_id);
        registry
            .create_task_with_input(&task, &pull_input(RemoteSource::Huggingface))
            .unwrap();

        let after = registry.model(&model.model_id).unwrap();
        assert_eq!(after.latest_task_id.as_ref(), Some(&task.task_id));
        assert_eq!(after.state_version, before + 1);
        transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        assert_eq!(
            registry.model(&model.model_id).unwrap().state_version,
            after.state_version
        );
    }

    #[test]
    fn managed_models_with_distinct_names_share_one_registered_object() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let first = complete_managed_import(
            &mut registry,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "First-Name",
            'a',
        )
        .unwrap();
        let second = complete_managed_import(
            &mut registry,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "Second-Name",
            'a',
        )
        .unwrap();
        let first_model = registry.model(&first).unwrap();
        let second_model = registry.model(&second).unwrap();

        assert_ne!(first, second);
        assert_eq!(first_model.final_path, second_model.final_path);
        let digest = first_model.content_digest.as_ref().unwrap();
        let object = registry
            .local_managed_object(&canonical("/models"), digest)
            .unwrap()
            .unwrap();
        assert_eq!(object.final_path, first_model.final_path);
        assert_eq!(object.manifest_model_id, first);
        assert!(
            registry
                .has_local_managed_objects(&canonical("/models"))
                .unwrap()
        );
        let object_count: i64 = registry
            .connection
            .query_row("SELECT count(*) FROM local_managed_objects", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(object_count, 1);
    }

    #[test]
    fn scheduler_order_skips_pulls_only_when_pull_capacity_is_full() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let pull = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: "2026-08-20T09:00:00.000Z".to_owned(),
        };
        registry
            .create_remote_pull_with_input(&model, &pull, &pull_input(RemoteSource::Huggingface))
            .unwrap();
        let import = NewTask {
            created_at: "2026-08-20T10:00:00.000Z".to_owned(),
            ..import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", Ownership::External)
        };
        registry
            .create_task_with_input(&import, &import_input(Ownership::External, false))
            .unwrap();

        assert_eq!(
            registry
                .next_schedulable_queued_task(true)
                .unwrap()
                .unwrap()
                .task_id,
            pull.task_id
        );
        assert_eq!(
            registry
                .next_schedulable_queued_task(false)
                .unwrap()
                .unwrap()
                .task_id,
            import.task_id
        );
    }

    #[test]
    fn all_three_snapshot_identity_keys_are_unique() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();

        let first = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models-a");
        registry.create_model(&first).unwrap();
        let duplicate = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            ..first.clone()
        };
        assert!(matches!(
            registry.create_model(&duplicate),
            Err(RegistryError::IdentityConflict(id)) if id == first.model_id
        ));
        registry
            .create_model(&remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX", "/models-b"))
            .unwrap();

        let external_identity = ModelIdentity::LocalExternal {
            name: name("Qwen-Local"),
            content_digest: digest('a'),
            source_path: canonical("/imports/qwen"),
        };
        let external = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAY",
            external_identity,
            "/imports/qwen",
        );
        registry.create_model(&external).unwrap();
        let duplicate = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAZ".parse().unwrap(),
            ..external.clone()
        };
        assert!(matches!(
            registry.create_model(&duplicate),
            Err(RegistryError::IdentityConflict(id)) if id == external.model_id
        ));

        let managed_identity = ModelIdentity::LocalManaged {
            name: name("Qwen-Local"),
            content_digest: digest('a'),
            storage_root: canonical("/models-a"),
        };
        let managed = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FB0",
            managed_identity,
            &format!("/models-a/local/{}", "a".repeat(64)),
        );
        registry.create_model(&managed).unwrap();
        let duplicate = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FB1".parse().unwrap(),
            ..managed.clone()
        };
        assert!(matches!(
            registry.create_model(&duplicate),
            Err(RegistryError::IdentityConflict(id)) if id == managed.model_id
        ));
    }

    #[test]
    fn pull_is_bound_at_creation_while_import_may_start_unbound() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let invalid_pull = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: None,
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        assert!(matches!(
            registry.create_task(&invalid_pull),
            Err(RegistryError::InvalidData(_))
        ));

        let import = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", Ownership::External);
        registry.create_task(&import).unwrap();
        let task = transition(
            &mut registry,
            &import.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        assert_eq!(task.model_id, None);
        let task = transition(
            &mut registry,
            &import.task_id,
            TaskStatus::Resolving,
            1,
            TaskStatus::Failed,
        );
        assert_eq!(task.status, TaskStatus::Failed);
        assert_eq!(task.model_id, None);

        let unbound = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX", Ownership::External);
        registry.create_task(&unbound).unwrap();
        transition(
            &mut registry,
            &unbound.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        transition(
            &mut registry,
            &unbound.task_id,
            TaskStatus::Resolving,
            1,
            TaskStatus::Verifying,
        );
        assert!(
            registry
                .connection
                .execute(
                    "UPDATE tasks
                     SET status = 'completed', finished_at = ?1
                     WHERE task_id = ?2",
                    params![NOW, unbound.task_id.as_str()]
                )
                .is_err()
        );
    }

    #[test]
    fn completed_import_binds_a_valid_model_in_the_same_transaction() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let task = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", Ownership::External);
        registry
            .create_task_with_input(&task, &import_input(Ownership::External, false))
            .unwrap();
        transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let file = manifest_file();
        let resolving = registry
            .prepare_import_plan(&task.task_id, 1, &[import_plan_file(&file)], NOW)
            .unwrap();
        let verifying = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Resolving,
            resolving.state_version,
            TaskStatus::Verifying,
        );
        let verified = verify_import_file(&mut registry, &verifying);
        let snapshot_digest = content_digest(&[manifest_file()]).unwrap();
        let model = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            ModelIdentity::LocalExternal {
                name: name("Qwen-Local"),
                content_digest: snapshot_digest,
                source_path: canonical("/imports/qwen"),
            },
            "/imports/qwen",
        );

        let bound = registry
            .complete_import_snapshot(&task.task_id, verified.state_version, &model, NOW)
            .unwrap();

        assert_eq!(bound, model.model_id);
        let completed = registry.task(&task.task_id).unwrap();
        assert_eq!(completed.status, TaskStatus::Completed);
        assert_eq!(completed.model_id, Some(model.model_id.clone()));
        assert_eq!(
            registry.model(&model.model_id).unwrap().state,
            ModelState::Ready
        );
    }

    #[test]
    fn import_plan_phase_reset_and_manifest_seal_are_one_consistent_history() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let task = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", Ownership::External);
        registry
            .create_task_with_input(&task, &import_input(Ownership::External, false))
            .unwrap();
        let resolving = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        assert!(
            registry
                .prepare_import_plan(
                    &task.task_id,
                    resolving.state_version,
                    &[manifest_file()],
                    NOW,
                )
                .is_err()
        );
        let file = manifest_file();
        let planned = registry
            .prepare_import_plan(
                &task.task_id,
                resolving.state_version,
                &[import_plan_file(&file)],
                NOW,
            )
            .unwrap();
        let progressed = registry
            .record_task_progress(
                &task.task_id,
                &TaskProgressUpdate {
                    expected_status: TaskStatus::Resolving,
                    expected_version: planned.state_version,
                    bytes_total: Some(3),
                    bytes_completed: 1,
                    files_total: Some(1),
                    files_completed: 0,
                    current_file: Some(file.relative_path.clone()),
                    speed_bytes_per_second: Some(1),
                    eta_seconds: Some(2),
                    files: Vec::new(),
                    changed_at: NOW.to_owned(),
                },
            )
            .unwrap();
        let verifying = registry
            .transition_task_reset_progress(
                &task.task_id,
                &TaskTransition {
                    expected_status: progressed.status,
                    expected_version: progressed.state_version,
                    next_status: TaskStatus::Verifying,
                    changed_at: NOW.to_owned(),
                    error_code: None,
                    error_message: None,
                    error_retryable: None,
                    error_action: None,
                },
            )
            .unwrap();
        assert_eq!(verifying.bytes_completed, 0);
        assert_eq!(verifying.files_completed, 0);
        assert_eq!(verifying.current_file, None);
        assert_eq!(verifying.speed_bytes_per_second, None);
        assert_eq!(verifying.eta_seconds, None);
        let provisional = registry.task_files(&task.task_id).unwrap();
        assert_eq!(provisional[0].status, FileStatus::Pending);
        assert_eq!(provisional[0].manifest.checksum_kind, ChecksumKind::None);

        let mut wrong = file.clone();
        wrong.size_bytes = Some(4);
        assert!(
            registry
                .seal_import_manifest(&task.task_id, verifying.state_version, &[wrong], NOW)
                .is_err()
        );
        let sealed = registry
            .seal_import_manifest(&task.task_id, verifying.state_version, &[file], NOW)
            .unwrap();
        assert_eq!(sealed.bytes_completed, 3);
        assert_eq!(sealed.files_completed, 1);
        let verified = registry.task_files(&task.task_id).unwrap();
        assert_eq!(verified[0].status, FileStatus::Completed);
        assert_eq!(verified[0].manifest.checksum_kind, ChecksumKind::Sha256);
    }

    #[test]
    fn guarded_import_completion_rejects_a_stale_existing_model() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let file = manifest_file();
        let identity = ModelIdentity::LocalExternal {
            name: name("Qwen-Local"),
            content_digest: content_digest(std::slice::from_ref(&file)).unwrap(),
            source_path: canonical("/imports/qwen"),
        };
        let model = local_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", identity, "/imports/qwen");
        registry.create_model(&model).unwrap();
        let observed = registry.model(&model.model_id).unwrap();
        let guard = ExistingModelGuard::from(&observed);

        let task = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", Ownership::External);
        registry
            .create_task_with_input(&task, &import_input(Ownership::External, false))
            .unwrap();
        let resolving = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let planned = registry
            .prepare_import_plan(
                &task.task_id,
                resolving.state_version,
                &[import_plan_file(&file)],
                NOW,
            )
            .unwrap();
        let verifying = transition(
            &mut registry,
            &task.task_id,
            planned.status,
            planned.state_version,
            TaskStatus::Verifying,
        );
        let sealed = registry
            .seal_import_manifest(
                &task.task_id,
                verifying.state_version,
                std::slice::from_ref(&file),
                NOW,
            )
            .unwrap();
        registry
            .mark_removed(&model.model_id, observed.state_version, NOW)
            .unwrap();
        assert!(matches!(
            registry.complete_import_snapshot_guarded(
                &task.task_id,
                sealed.state_version,
                &model,
                Some(&guard),
                NOW,
            ),
            Err(RegistryError::ModelStateConflict(id)) if id == model.model_id
        ));
        assert_eq!(
            registry.task(&task.task_id).unwrap().status,
            TaskStatus::Verifying
        );
    }

    #[test]
    fn removed_and_superseded_are_orthogonal_visibility_markers() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            ModelIdentity::LocalExternal {
                name: name("Qwen-Local"),
                content_digest: digest('a'),
                source_path: canonical("/imports/qwen"),
            },
            "/imports/qwen",
        );
        registry.create_model(&model).unwrap();
        assert_eq!(registry.visible_models().unwrap().len(), 1);

        let version = registry.mark_removed(&model.model_id, 0, NOW).unwrap();
        assert!(registry.visible_models().unwrap().is_empty());
        registry
            .mark_superseded(&model.model_id, version, NOW)
            .unwrap();
        let historical = registry.model(&model.model_id).unwrap();
        assert_eq!(historical.removed_at.as_deref(), Some(NOW));
        assert_eq!(historical.superseded_at.as_deref(), Some(NOW));
        assert!(registry.listable_models().unwrap().is_empty());
    }

    #[test]
    fn removed_recovery_is_listable_but_superseded_history_never_is() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            ModelIdentity::LocalExternal {
                name: name("Qwen-Local"),
                content_digest: digest('a'),
                source_path: canonical("/imports/qwen"),
            },
            "/imports/qwen",
        );
        registry.create_model(&model).unwrap();
        let version = registry.mark_removed(&model.model_id, 0, NOW).unwrap();
        let recovery = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Import,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: Some(Ownership::External),
            created_at: NOW.to_owned(),
        };
        registry.create_task(&recovery).unwrap();

        assert!(registry.visible_models().unwrap().is_empty());
        assert_eq!(registry.listable_models().unwrap().len(), 1);

        assert!(matches!(
            registry.mark_superseded(&model.model_id, version, NOW),
            Err(RegistryError::ModelStateConflict(_))
        ));
        let current_version = registry.model(&model.model_id).unwrap().state_version;
        registry
            .mark_superseded(&model.model_id, current_version, NOW)
            .unwrap();
        assert!(registry.listable_models().unwrap().is_empty());
        assert_eq!(
            registry.model(&model.model_id).unwrap().model_id,
            model.model_id
        );
        assert_eq!(
            registry.task(&recovery.task_id).unwrap().task_id,
            recovery.task_id
        );
    }

    #[test]
    fn sqlite_triggers_reject_identity_changes_and_illegal_transitions() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry.create_remote_pull(&model, &task).unwrap();

        assert!(
            registry
                .connection
                .execute(
                    "UPDATE models SET resolved_revision = 'changed' WHERE model_id = ?1",
                    [model.model_id.as_str()]
                )
                .is_err()
        );
        assert!(
            registry
                .connection
                .execute(
                    "UPDATE tasks SET status = 'completed', finished_at = ?1 WHERE task_id = ?2",
                    params![NOW, task.task_id.as_str()]
                )
                .is_err()
        );
    }

    #[test]
    fn p3_task_input_is_durable_and_immutable() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        let input = TaskInput::Pull {
            model: "huggingface:Qwen/Qwen3@main".parse().unwrap(),
            source: RemoteSource::Huggingface,
            resolved_revision: "fixture-revision".to_owned(),
            storage_root: canonical("/models"),
            staging_key: "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            replace: false,
        };
        registry
            .create_remote_pull_with_input(&model, &task, &input)
            .unwrap();
        assert_eq!(registry.task_input(&task.task_id).unwrap(), input);
        let task_rows = registry.tasks_with_inputs().unwrap();
        assert_eq!(task_rows.len(), 1);
        assert_eq!(task_rows[0].0.task_id, task.task_id);
        assert_eq!(task_rows[0].1, input);
        assert!(
            registry
                .connection
                .execute(
                    "UPDATE task_requests SET request_json = '{}' WHERE task_id = ?1",
                    [task.task_id.as_str()]
                )
                .is_err()
        );
    }

    #[test]
    fn recovery_requeues_only_active_tasks_and_records_an_event() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(model.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry.create_remote_pull(&model, &task).unwrap();
        transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );

        let recovered = registry
            .recover_active_tasks("2026-08-20T00:00:01.000Z")
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].task_id, task.task_id);
        assert_eq!(recovered[0].status, TaskStatus::Queued);
        assert_eq!(recovered[0].state_version, 2);
        let events = registry.task_events(&task.task_id, Some(1)).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "task_recovered");

        transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            2,
            TaskStatus::Canceled,
        );
        assert!(registry.recover_active_tasks(NOW).unwrap().is_empty());
        assert_eq!(
            registry.task(&task.task_id).unwrap().status,
            TaskStatus::Canceled
        );
    }

    #[test]
    fn p4_pull_creation_atomically_persists_manifest_totals_and_source_attempts() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        let input = pull_input(RemoteSource::Huggingface);
        let files = [manifest_file()];
        let attempts = [SourceAttempt::pending(1, RemoteSource::Huggingface, false)];

        registry
            .create_remote_pull_with_manifest(&model, &task, &input, &files, &attempts)
            .unwrap();

        let stored = registry.task(&task.task_id).unwrap();
        assert_eq!(stored.bytes_total, Some(3));
        assert_eq!(stored.files_total, Some(1));
        assert_eq!(
            registry.task_files(&task.task_id).unwrap()[0].manifest,
            files[0]
        );
        assert_eq!(registry.source_attempts(&task.task_id).unwrap(), attempts);

        let other_directory = TempDir::new().unwrap();
        let mut empty_registry =
            Registry::open(&other_directory.path().join("registry.db")).unwrap();
        assert!(
            empty_registry
                .create_remote_pull_with_manifest(&model, &task, &input, &[], &attempts)
                .is_err()
        );
        assert!(empty_registry.models().unwrap().is_empty());
        assert!(empty_registry.tasks().unwrap().is_empty());
    }

    #[test]
    fn pull_progress_batches_files_into_one_version_and_rolls_back_atomically() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        let input = pull_input(RemoteSource::Huggingface);
        let first = manifest_file();
        let mut second = manifest_file();
        second.relative_path = "config.json".to_owned();
        second.checksum_value = Some("b".repeat(64));
        let files = [second.clone(), first.clone()];
        let attempts = [SourceAttempt::pending(1, RemoteSource::Huggingface, false)];
        registry
            .create_remote_pull_with_manifest(&model, &task, &input, &files, &attempts)
            .unwrap();
        let downloading = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Downloading,
        );

        let progressed = registry
            .record_task_progress(
                &task.task_id,
                &TaskProgressUpdate {
                    expected_status: downloading.status,
                    expected_version: downloading.state_version,
                    bytes_total: Some(6),
                    bytes_completed: 6,
                    files_total: Some(2),
                    files_completed: 2,
                    current_file: Some(second.relative_path.clone()),
                    speed_bytes_per_second: Some(6),
                    eta_seconds: Some(0),
                    files: files
                        .iter()
                        .cloned()
                        .map(|manifest| TaskFileProgress {
                            manifest,
                            status: FileStatus::Completed,
                            bytes_completed: 3,
                        })
                        .collect(),
                    changed_at: NOW.to_owned(),
                },
            )
            .unwrap();

        assert_eq!(progressed.state_version, downloading.state_version + 1);
        assert!(
            registry
                .task_files(&task.task_id)
                .unwrap()
                .iter()
                .all(|file| file.status == FileStatus::Completed)
        );
        let events = registry
            .task_events(&task.task_id, Some(downloading.state_version))
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "task_progress");

        let mut unknown = first.clone();
        unknown.relative_path = "unknown.bin".to_owned();
        let before = registry.task_files(&task.task_id).unwrap();
        let result = registry.record_task_progress(
            &task.task_id,
            &TaskProgressUpdate {
                expected_status: progressed.status,
                expected_version: progressed.state_version,
                bytes_total: Some(6),
                bytes_completed: 6,
                files_total: Some(2),
                files_completed: 2,
                current_file: None,
                speed_bytes_per_second: None,
                eta_seconds: None,
                files: vec![TaskFileProgress {
                    manifest: unknown,
                    status: FileStatus::Completed,
                    bytes_completed: 3,
                }],
                changed_at: NOW.to_owned(),
            },
        );
        assert!(result.is_err());
        assert_eq!(
            registry.task(&task.task_id).unwrap().state_version,
            progressed.state_version
        );
        assert_eq!(registry.task_files(&task.task_id).unwrap(), before);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p4_progress_and_verified_completion_are_one_consistent_registry_history() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        let input = pull_input(RemoteSource::Huggingface);
        let file = manifest_file();
        let attempts = [SourceAttempt::pending(1, RemoteSource::Huggingface, false)];
        registry
            .create_remote_pull_with_manifest(
                &model,
                &task,
                &input,
                std::slice::from_ref(&file),
                &attempts,
            )
            .unwrap();
        let downloading = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Downloading,
        );
        registry
            .update_current_source_attempt(&task.task_id, SourceAttemptStatus::Running, NOW, None)
            .unwrap();
        let downloaded = registry
            .record_task_progress(
                &task.task_id,
                &TaskProgressUpdate {
                    expected_status: downloading.status,
                    expected_version: downloading.state_version,
                    bytes_total: Some(3),
                    bytes_completed: 3,
                    files_total: Some(1),
                    files_completed: 1,
                    current_file: Some(file.relative_path.clone()),
                    speed_bytes_per_second: Some(3),
                    eta_seconds: Some(0),
                    files: vec![TaskFileProgress {
                        manifest: file.clone(),
                        status: FileStatus::Completed,
                        bytes_completed: 3,
                    }],
                    changed_at: NOW.to_owned(),
                },
            )
            .unwrap();
        let verifying = transition(
            &mut registry,
            &task.task_id,
            downloaded.status,
            downloaded.state_version,
            TaskStatus::Verifying,
        );
        let verified = registry
            .record_task_progress(
                &task.task_id,
                &TaskProgressUpdate {
                    expected_status: verifying.status,
                    expected_version: verifying.state_version,
                    bytes_total: Some(3),
                    bytes_completed: 3,
                    files_total: Some(1),
                    files_completed: 1,
                    current_file: Some(file.relative_path.clone()),
                    speed_bytes_per_second: None,
                    eta_seconds: None,
                    files: vec![TaskFileProgress {
                        manifest: file,
                        status: FileStatus::Completed,
                        bytes_completed: 3,
                    }],
                    changed_at: NOW.to_owned(),
                },
            )
            .unwrap();

        assert_eq!(
            registry
                .complete_pull(&task.task_id, verified.state_version, NOW)
                .unwrap(),
            model.model_id
        );
        let completed = registry.task(&task.task_id).unwrap();
        let ready = registry.model(&model.model_id).unwrap();
        assert_eq!(completed.status, TaskStatus::Completed);
        assert_eq!(ready.state, ModelState::Ready);
        assert_eq!(ready.file_count, Some(1));
        assert_eq!(ready.size_bytes, Some(3));
        assert_eq!(
            registry.source_attempts(&task.task_id).unwrap()[0].status,
            SourceAttemptStatus::Succeeded
        );

        let removed_version = registry
            .mark_removed(&model.model_id, ready.state_version, NOW)
            .unwrap();
        registry
            .restore_removed(&model.model_id, removed_version, NOW)
            .unwrap();
        assert_eq!(
            registry.visible_models().unwrap()[0].model_id,
            model.model_id
        );
    }

    #[test]
    fn p4_incomplete_manifest_cannot_publish_ready_state() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        let input = pull_input(RemoteSource::Huggingface);
        let attempts = [SourceAttempt::pending(1, RemoteSource::Huggingface, false)];
        registry
            .create_remote_pull_with_manifest(&model, &task, &input, &[manifest_file()], &attempts)
            .unwrap();
        let downloading = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Downloading,
        );
        registry
            .update_current_source_attempt(&task.task_id, SourceAttemptStatus::Running, NOW, None)
            .unwrap();
        let verifying = transition(
            &mut registry,
            &task.task_id,
            downloading.status,
            downloading.state_version,
            TaskStatus::Verifying,
        );

        assert!(
            registry
                .complete_pull(&task.task_id, verifying.state_version, NOW)
                .is_err()
        );
        assert_eq!(
            registry.task(&task.task_id).unwrap().status,
            TaskStatus::Verifying
        );
        assert_eq!(
            registry.model(&model.model_id).unwrap().state,
            ModelState::Pending
        );
        assert!(registry.visible_models().unwrap().is_empty());
    }

    #[test]
    fn p25_remote_catalog_derives_hub_digest_and_excludes_unhashable_snapshots() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let file = manifest_file();
        let expected_digest = content_digest(std::slice::from_ref(&file)).unwrap();
        let model = complete_pull_snapshot(&mut registry, &file);

        let page = registry
            .remote_catalog_page(&RemoteCatalogFilter::All, None, 1)
            .unwrap();
        assert_eq!(page.models.len(), 1);
        assert_eq!(page.models[0].model.model_id, model.model_id);
        assert_eq!(page.models[0].content_digest, expected_digest);
        assert_eq!(
            remote_catalog_model_name(&page.models[0].model).unwrap(),
            "Qwen/Qwen3"
        );
        assert!(
            registry
                .model(&model.model_id)
                .unwrap()
                .content_digest
                .is_none()
        );

        let named = registry
            .remote_catalog_page(
                &RemoteCatalogFilter::Query("Qwen/Qwen3".to_owned()),
                None,
                1,
            )
            .unwrap();
        assert_eq!(named.models.len(), 1);
        assert_eq!(named.models[0].model.model_id, model.model_id);

        let matching = registry
            .remote_catalog_page(
                &RemoteCatalogFilter::ContentDigest(expected_digest),
                None,
                1,
            )
            .unwrap();
        assert_eq!(matching.models.len(), 1);
        let missing = registry
            .remote_catalog_page(&RemoteCatalogFilter::ContentDigest(digest('f')), None, 1)
            .unwrap();
        assert!(missing.models.is_empty());

        let unhashable_directory = TempDir::new().unwrap();
        let mut unhashable =
            Registry::open(&unhashable_directory.path().join("registry.db")).unwrap();
        let mut file_without_sha256 = manifest_file();
        file_without_sha256.checksum_kind = ChecksumKind::None;
        file_without_sha256.checksum_value = None;
        complete_pull_snapshot(&mut unhashable, &file_without_sha256);
        assert!(
            unhashable
                .remote_catalog_page(&RemoteCatalogFilter::All, None, 1)
                .unwrap()
                .models
                .is_empty()
        );
    }

    #[test]
    fn import_batch_creation_rolls_back_every_task_on_one_conflict() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let task = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", Ownership::External);
        let items = [
            NewImportTask {
                task: task.clone(),
                input: import_input(Ownership::External, false),
            },
            NewImportTask {
                task,
                input: import_input(Ownership::External, false),
            },
        ];

        assert!(registry.create_import_batch(&items).is_err());
        assert!(registry.tasks().unwrap().is_empty());
    }

    #[test]
    fn external_change_requires_replace_and_supersedes_atomically() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let first = complete_external_import(
            &mut registry,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            'a',
            false,
        )
        .unwrap();

        assert!(matches!(
            complete_external_import(
                &mut registry,
                "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
                'b',
                false,
            ),
            Err(RegistryError::LocalContentChanged(model_id)) if model_id == first
        ));
        assert_eq!(registry.visible_models().unwrap().len(), 1);

        let replacement = complete_external_import(
            &mut registry,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            'b',
            true,
        )
        .unwrap();
        assert_ne!(replacement, first);
        assert!(registry.model(&first).unwrap().superseded_at.is_some());
        assert_eq!(registry.visible_models().unwrap()[0].model_id, replacement);
    }

    #[test]
    fn remove_batch_rolls_back_when_one_model_has_an_active_import() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let first = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            ModelIdentity::LocalExternal {
                name: name("Model-A"),
                content_digest: digest('a'),
                source_path: canonical("/imports/a"),
            },
            "/imports/a",
        );
        let second = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            ModelIdentity::LocalExternal {
                name: name("Model-B"),
                content_digest: digest('b'),
                source_path: canonical("/imports/b"),
            },
            "/imports/b",
        );
        registry.create_model(&first).unwrap();
        registry.create_model(&second).unwrap();
        let task = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", Ownership::External);
        let input = TaskInput::Import {
            source_path: canonical("/imports/b"),
            name: name("Model-B"),
            label: None,
            ownership: Ownership::External,
            storage_root: canonical("/imports/b"),
            replace: false,
        };
        registry.create_task_with_input(&task, &input).unwrap();

        let candidates = [
            RemovalCandidate {
                model_id: first.model_id.clone(),
                expected_version: 0,
            },
            RemovalCandidate {
                model_id: second.model_id.clone(),
                expected_version: 0,
            },
        ];
        assert!(matches!(
            registry.remove_models_atomically(&candidates, NOW),
            Err(RegistryError::RemovalTaskConflict { model_id, task_id })
                if model_id == second.model_id && task_id == task.task_id
        ));
        assert!(matches!(
            registry.validate_removal_candidates(&candidates),
            Err(RegistryError::RemovalTaskConflict { model_id, task_id })
                if model_id == second.model_id && task_id == task.task_id
        ));
        assert!(
            registry
                .model(&first.model_id)
                .unwrap()
                .removed_at
                .is_none()
        );
        assert!(
            registry
                .model(&second.model_id)
                .unwrap()
                .removed_at
                .is_none()
        );
    }

    #[test]
    fn remove_batch_rolls_back_when_one_version_is_stale() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let first = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            ModelIdentity::LocalManaged {
                name: name("Shared-Model"),
                content_digest: digest('a'),
                storage_root: canonical("/models"),
            },
            &format!("/models/local/{}", "a".repeat(64)),
        );
        let second = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            ModelIdentity::LocalManaged {
                name: name("Shared-Model"),
                content_digest: digest('b'),
                storage_root: canonical("/models"),
            },
            &format!("/models/local/{}", "b".repeat(64)),
        );
        registry.create_model(&first).unwrap();
        registry.create_model(&second).unwrap();

        let candidates = [
            RemovalCandidate {
                model_id: first.model_id.clone(),
                expected_version: 0,
            },
            RemovalCandidate {
                model_id: second.model_id.clone(),
                expected_version: 1,
            },
        ];
        assert!(matches!(
            registry.remove_models_atomically(&candidates, NOW),
            Err(RegistryError::ModelStateConflict(model_id)) if model_id == second.model_id
        ));
        assert!(
            [&first.model_id, &second.model_id]
                .into_iter()
                .all(|model_id| registry.model(model_id).unwrap().removed_at.is_none())
        );
    }

    #[test]
    fn target_resolution_queries_load_only_matching_joined_rows() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        registry
            .create_remote_pull_with_input(&model, &task, &pull_input(RemoteSource::Huggingface))
            .unwrap();
        let unrelated = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", Ownership::External);
        registry
            .create_task_with_input(&unrelated, &import_input(Ownership::External, false))
            .unwrap();

        let remote = TargetSelector::RemoteModel("huggingface:Qwen/Qwen3@main".parse().unwrap());
        let rows = registry.target_resolution_rows(&remote).unwrap();
        assert_eq!(rows.models.len(), 1);
        assert_eq!(rows.models[0].model_id, model.model_id);
        assert_eq!(rows.tasks.len(), 1);
        assert_eq!(rows.tasks[0].0.task_id, task.task_id);
        assert!(matches!(
            &rows.tasks[0].1,
            TaskInput::Pull { model, resolved_revision, .. }
                if model.revision.as_deref() == Some("main") && resolved_revision == "abc123"
        ));

        let by_task = TargetSelector::TaskId(task.task_id.to_string().parse().unwrap());
        let rows = registry.target_resolution_rows(&by_task).unwrap();
        assert_eq!(rows.models.len(), 1);
        assert_eq!(rows.tasks.len(), 1);

        let local = TargetSelector::LocalName(name("Qwen-Local"));
        let rows = registry.target_resolution_rows(&local).unwrap();
        assert!(rows.models.is_empty());
        assert_eq!(rows.tasks.len(), 1);
        assert_eq!(rows.tasks[0].0.task_id, unrelated.task_id);
    }

    #[test]
    fn target_resolution_rows_return_the_complete_matching_superset() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        for (model_id, digest_character, source_path) in [
            ("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", 'a', "/imports/a"),
            ("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW", 'b', "/imports/b"),
            ("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX", 'c', "/imports/c"),
        ] {
            registry
                .create_model(&local_model(
                    model_id,
                    ModelIdentity::LocalExternal {
                        name: name("Shared-Name"),
                        content_digest: digest(digest_character),
                        source_path: canonical(source_path),
                    },
                    source_path,
                ))
                .unwrap();
        }

        let target = TargetSelector::LocalName(name("Shared-Name"));
        let rows = registry.target_resolution_rows(&target).unwrap();

        assert_eq!(rows.models.len(), 3);
    }

    #[test]
    fn task_lists_include_push_and_receive_names_after_reopen() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let source = complete_pull_snapshot(&mut registry, &manifest_file());
        register_remote_peer(&mut registry, 'b');
        let push = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Push,
            model_id: Some(source.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_modelship_push_task(&push, &push_input('b', &source.model_id, "push-staging"))
            .unwrap();
        let files = vec![remote_file(0, "weights.bin", 3, 'a')];
        let (owner, transfer, receive, page) = transfer_fixture(&mut registry, 'c', &files);
        registry.create_or_get_transfer(&transfer).unwrap();
        let appended = registry
            .append_transfer_manifest_page(
                &transfer.transfer_id,
                &owner,
                &transfer.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();
        let receive_task_id = appended.transfer.current_receive_task_id.unwrap();
        drop(registry);
        let registry = Registry::open(&path).unwrap();

        for (kind, task_id, expected_name) in [
            (TaskKind::Push, push.task_id, "Qwen/Qwen3"),
            (TaskKind::Receive, receive_task_id, "Received-Model"),
        ] {
            let rows = registry
                .task_list_rows(
                    &TaskListRequest {
                        query: None,
                        state: TaskListState::All,
                        kind: Some(kind),
                        limit: None,
                        cursor: None,
                    },
                    None,
                    10,
                )
                .unwrap();
            assert_eq!(rows.active.len(), 1);
            assert_eq!(rows.active[0].0.task_id, task_id);
            assert_eq!(rows.active[0].1, expected_name);
            assert!(rows.terminal.is_empty());
        }
    }

    #[allow(clippy::too_many_lines)]
    fn p36_query_dataset(registry: &mut Registry) -> BTreeSet<TaskId> {
        register_remote_peer(registry, 'b');
        let peer_name = LocalModelName::from_normalized_parts(
            "Peer-Straße-模型",
            nfkc_casefold("Peer-Straße-模型"),
        )
        .unwrap();
        let mut peer_tasks = BTreeSet::new();
        for (index, status) in [
            TaskStatus::Queued,
            TaskStatus::Resolving,
            TaskStatus::Failed,
            TaskStatus::Canceled,
        ]
        .into_iter()
        .enumerate()
        {
            let task = NewTask {
                task_id: TaskId::new(),
                ..modelship_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", None)
            };
            let mut input = modelship_input('b', "unused", digest('b'), &format!("query-{index}"));
            let TaskInput::ModelshipPull(details) = &mut input else {
                unreachable!()
            };
            details.name = peer_name.clone();
            details.remote_model_id = ModelId::new();
            registry.create_modelship_pull_task(&task, &input).unwrap();
            if status != TaskStatus::Queued {
                let resolving = transition(
                    registry,
                    &task.task_id,
                    TaskStatus::Queued,
                    0,
                    TaskStatus::Resolving,
                );
                if status != TaskStatus::Resolving {
                    registry
                        .transition_task(
                            &task.task_id,
                            &TaskTransition {
                                expected_status: resolving.status,
                                expected_version: resolving.state_version,
                                next_status: status,
                                changed_at: NOW.to_owned(),
                                error_code: (status == TaskStatus::Failed)
                                    .then_some(ErrorCode::NetworkError),
                                error_message: (status == TaskStatus::Failed)
                                    .then(|| "query fixture".to_owned()),
                                error_retryable: (status == TaskStatus::Failed).then_some(true),
                                error_action: None,
                            },
                        )
                        .unwrap();
                }
            }
            peer_tasks.insert(task.task_id);
        }
        let files = vec![remote_file(0, "weights.bin", 3, 'a')];
        let content_digest = remote_content_digest(&files);
        let bound = NewTask {
            task_id: TaskId::new(),
            ..modelship_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", None)
        };
        let mut input = modelship_input('b', "unused", content_digest.clone(), "query-bound");
        let TaskInput::ModelshipPull(details) = &mut input else {
            unreachable!()
        };
        details.name = peer_name.clone();
        details.remote_model_id = ModelId::new();
        registry.create_modelship_pull_task(&bound, &input).unwrap();
        let resolving = transition(
            registry,
            &bound.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        registry
            .append_modelship_manifest_page(
                &bound.task_id,
                resolving.state_version,
                &remote_page(&ExportId::new(), 0, true, &files, &files),
                NOW,
            )
            .unwrap();
        registry
            .bind_modelship_pull_manifest(
                &bound.task_id,
                resolving.state_version,
                &content_digest,
                1,
                3,
                NOW,
            )
            .unwrap();
        peer_tasks.insert(bound.task_id);
        let receive_files = vec![remote_file(0, "weights.bin", 3, 'c')];
        let (owner, mut transfer, mut receive, page) =
            transfer_fixture(registry, 'c', &receive_files);
        transfer.name = peer_name.clone();
        receive.name = peer_name;
        registry.create_or_get_transfer(&transfer).unwrap();
        let receive = registry
            .append_transfer_manifest_page(
                &transfer.transfer_id,
                &owner,
                &transfer.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();
        peer_tasks.insert(receive.transfer.current_receive_task_id.unwrap());

        let source = complete_pull_snapshot(registry, &manifest_file());
        let push = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Push,
            model_id: Some(source.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_modelship_push_task(&push, &push_input('b', &source.model_id, "query-hub-push"))
            .unwrap();
        let import = NewTask {
            task_id: TaskId::new(),
            ..import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX", Ownership::External)
        };
        registry
            .create_task_with_input(&import, &import_input(Ownership::External, false))
            .unwrap();
        let ms = NewModel {
            model_id: ModelId::new(),
            identity: ModelIdentity::remote(
                RemoteSource::Modelscope,
                "Qwen",
                "Qwen3",
                "abc123",
                canonical("/models"),
            )
            .unwrap(),
            final_path: canonical("/models/modelscope/Qwen/Qwen3/abc123"),
            label: None,
            state: ModelState::Pending,
            created_at: NOW.to_owned(),
        };
        let ms_task = NewTask {
            task_id: TaskId::new(),
            ..pull_task(&ms.model_id)
        };
        registry
            .create_remote_pull_with_input(&ms, &ms_task, &pull_input(RemoteSource::Modelscope))
            .unwrap();
        let local_id = ModelId::new();
        complete_external_import(
            registry,
            TaskId::new().as_str(),
            local_id.as_str(),
            'd',
            false,
        )
        .unwrap();
        let local_push = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Push,
            model_id: Some(local_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_modelship_push_task(
                &local_push,
                &push_input('b', &local_id, "query-local-push"),
            )
            .unwrap();
        peer_tasks
    }

    #[test]
    fn p36_commit_recovery_roots_keep_unbound_managed_and_peer_inputs_without_full_histories() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        p36_query_dataset(&mut registry);
        let task = NewTask {
            task_id: TaskId::new(),
            ..import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX", Ownership::Managed)
        };
        let mut input = import_input(Ownership::Managed, false);
        let TaskInput::Import { storage_root, .. } = &mut input else {
            unreachable!()
        };
        *storage_root = canonical("/unbound-managed-recovery");
        registry.create_task_with_input(&task, &input).unwrap();
        let mut expected = registry
            .models()
            .unwrap()
            .into_iter()
            .filter_map(|model| model.canonical_storage_root)
            .map(|root| root.as_str().to_owned())
            .collect::<BTreeSet<_>>();
        for (_, input) in registry.tasks_with_inputs().unwrap() {
            let root = match input {
                TaskInput::Import {
                    ownership: Ownership::Managed,
                    storage_root,
                    ..
                } => storage_root,
                TaskInput::ModelshipPull(details) => details.storage_root,
                TaskInput::ModelshipPush(details) => details.storage_root,
                TaskInput::ModelshipReceive(details) => details.storage_root,
                TaskInput::Pull { .. }
                | TaskInput::Import {
                    ownership: Ownership::External,
                    ..
                } => continue,
            };
            expected.insert(root.as_str().to_owned());
        }
        let actual = registry
            .commit_recovery_roots()
            .unwrap()
            .into_iter()
            .map(|root| root.as_str().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
        assert!(actual.contains(&"/unbound-managed-recovery".to_owned()));
        registry
            .connection
            .execute(
                "DELETE FROM task_requests WHERE task_id = ?1",
                [task.task_id.as_str()],
            )
            .unwrap();
        assert!(registry.commit_recovery_roots().is_err());
    }

    fn p36_query_resolver(rows: TargetResolutionRows) -> crate::v1::control::TargetResolver {
        let (tasks, inputs): (Vec<_>, BTreeMap<_, _>) = rows
            .tasks
            .into_iter()
            .map(|(task, input)| {
                let task_id = task.task_id.clone();
                (task, (task_id, input))
            })
            .unzip();
        crate::v1::control::TargetResolver::new(rows.models, tasks, inputs)
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p36_query_sql_and_full_core_keep_all_peer_task_candidates_and_pages() {
        use crate::v1::ipc::ResolveAction;
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let peer_tasks = p36_query_dataset(&mut registry);
        drop(registry);
        let registry = Registry::open(&path).unwrap();
        let all_rows = TargetResolutionRows {
            models: registry.models().unwrap(),
            tasks: registry.tasks_with_inputs().unwrap(),
        };
        let full = p36_query_resolver(all_rows.clone());
        let mut queries = Vec::new();
        for raw in [
            "peer",
            "ＳＴＲＡＳＳＥ",
            "模型",
            "Qwen3",
            "qwen-local",
            "missing",
        ] {
            for source in [
                None,
                Some(ModelSource::Modelship),
                Some(ModelSource::Local),
                Some(ModelSource::Huggingface),
                Some(ModelSource::Modelscope),
            ] {
                queries.push(TargetQuery::universal_discovery(raw, source));
            }
        }
        for source in [
            None,
            Some(ModelSource::Modelship),
            Some(ModelSource::Huggingface),
        ] {
            queries.push(TargetQuery::name_filter(
                &LocalModelName::from_normalized_parts(
                    "ＰＥＥＲ-STRASSE-模型",
                    nfkc_casefold("ＰＥＥＲ-STRASSE-模型"),
                )
                .unwrap(),
                source,
            ));
            queries.push(TargetQuery::name_filter(&name("Qwen/Qwen3"), source));
        }
        for (task, _) in &all_rows.tasks {
            queries.push(TargetQuery::task_id_filter(
                task.task_id.as_str().parse().unwrap(),
            ));
            queries.push(TargetQuery::universal(task.task_id.as_str()));
        }
        queries.push(TargetQuery::task_id_filter(
            all_rows.tasks[0].0.task_id.as_str()[..16].parse().unwrap(),
        ));
        for query in &queries {
            let sql = p36_query_resolver(registry.target_query_resolution_rows(query).unwrap());
            for action in [
                ResolveAction::Show,
                ResolveAction::TaskWatch,
                ResolveAction::TaskCancel,
                ResolveAction::TaskRetry,
            ] {
                let mut cursor = None;
                let mut digest = None;
                loop {
                    let expected = full.candidate_page_query(
                        query,
                        action,
                        cursor.as_deref(),
                        1,
                        digest.as_deref(),
                    );
                    let actual = sql.candidate_page_query(
                        query,
                        action,
                        cursor.as_deref(),
                        1,
                        digest.as_deref(),
                    );
                    match (actual, expected) {
                        (Ok(actual), Ok(expected)) => {
                            assert_eq!(actual, expected, "query={query:?} action={action:?}");
                            cursor = expected.next_cursor;
                            digest = Some(expected.set_digest);
                            if cursor.is_none() {
                                break;
                            }
                        }
                        (Err(actual), Err(expected)) => {
                            assert_eq!(
                                actual.code, expected.code,
                                "query={query:?} action={action:?}"
                            );
                            break;
                        }
                        (actual, expected) => panic!(
                            "SQL/Core mismatch for {query:?} {action:?}: {actual:?} vs {expected:?}"
                        ),
                    }
                }
            }
        }
        for query in [
            TargetQuery::universal_discovery("ＳＴＲＡＳＳＥ", Some(ModelSource::Modelship)),
            TargetQuery::name_filter(
                &LocalModelName::from_normalized_parts(
                    "Peer-Straße-模型",
                    nfkc_casefold("Peer-Straße-模型"),
                )
                .unwrap(),
                Some(ModelSource::Modelship),
            ),
        ] {
            let mut position = None;
            let mut seen = BTreeSet::new();
            loop {
                let rows = registry
                    .task_list_rows(
                        &TaskListRequest {
                            query: Some(query.clone()),
                            state: TaskListState::All,
                            kind: None,
                            limit: Some(1),
                            cursor: None,
                        },
                        position.as_ref(),
                        1,
                    )
                    .unwrap();
                for (task, name) in &rows.active {
                    assert_eq!(name, "Peer-Straße-模型");
                    assert!(seen.insert(task.task_id.clone()));
                }
                let Some((last, _)) = rows.terminal.last() else {
                    break;
                };
                assert!(seen.insert(last.task_id.clone()));
                position = Some(RegistryListPosition {
                    group: 1,
                    updated_at: last.updated_at.clone(),
                    identifier: last.task_id.to_string(),
                });
            }
            assert_eq!(seen, peer_tasks);
        }
        let push = all_rows
            .tasks
            .iter()
            .find(|(task, _)| {
                task.kind == TaskKind::Push
                    && all_rows.models.iter().any(|model| {
                        Some(&model.model_id) == task.model_id.as_ref()
                            && model.source == ModelSource::Huggingface
                    })
            })
            .unwrap();
        let rows = registry
            .task_list_rows(
                &TaskListRequest {
                    query: Some(TargetQuery::name_filter(
                        &name("Qwen/Qwen3"),
                        Some(ModelSource::Huggingface),
                    )),
                    state: TaskListState::All,
                    kind: Some(TaskKind::Push),
                    limit: None,
                    cursor: None,
                },
                None,
                10,
            )
            .unwrap();
        assert_eq!(rows.active[0].0.task_id, push.0.task_id);
    }

    #[test]
    fn name_queries_ignore_null_hub_fields_in_remote_pull_tasks() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        let task = pull_task(&model.model_id);
        registry
            .create_remote_pull_with_input(&model, &task, &pull_input(RemoteSource::Huggingface))
            .unwrap();
        register_remote_peer(&mut registry, 'b');
        let remote_task = modelship_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", None);
        registry
            .create_modelship_pull_task(
                &remote_task,
                &modelship_input(
                    'b',
                    "Unrelated-Remote-Model",
                    digest('b'),
                    "stg_01ARZ3NDEKTSV4RRFFQ69G5FAW",
                ),
            )
            .unwrap();
        drop(registry);
        let registry = Registry::open(&path).unwrap();

        for (raw, matches) in [
            ("qwen3", true),
            ("ｗＥＮ３", true),
            ("missing-model", false),
        ] {
            let query = TargetQuery::universal(raw);
            let targets = registry.target_query_resolution_rows(&query).unwrap();
            assert_eq!(targets.models.len(), usize::from(matches));
            assert_eq!(targets.tasks.len(), usize::from(matches));
            if matches {
                assert_eq!(targets.models[0].model_id, model.model_id);
                assert_eq!(targets.tasks[0].0.task_id, task.task_id);
            }

            let tasks = registry
                .task_list_rows(
                    &TaskListRequest {
                        query: Some(query.clone()),
                        state: TaskListState::All,
                        kind: None,
                        limit: None,
                        cursor: None,
                    },
                    None,
                    10,
                )
                .unwrap();
            assert_eq!(tasks.active.len(), usize::from(matches));
            assert!(tasks.terminal.is_empty());
            if matches {
                assert_eq!(tasks.active[0].0.task_id, task.task_id);
            }

            let models = registry
                .model_list_rows(
                    &ListRequest {
                        query: Some(query),
                        state: ModelListState::All,
                        source: None,
                        limit: None,
                        cursor: None,
                    },
                    None,
                    10,
                )
                .unwrap();
            assert_eq!(models.models.len(), usize::from(matches));
            assert!(models.unbound_imports.is_empty());
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn target_query_resolution_rows_apply_the_p16_union_and_source_matrix() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();

        let huggingface = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models/hf");
        let huggingface_task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(huggingface.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_remote_pull_with_input(
                &huggingface,
                &huggingface_task,
                &pull_input(RemoteSource::Huggingface),
            )
            .unwrap();

        let modelscope = NewModel {
            model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            identity: ModelIdentity::remote(
                RemoteSource::Modelscope,
                "Qwen",
                "Qwen3",
                "abc123",
                canonical("/models/ms"),
            )
            .unwrap(),
            final_path: canonical("/models/ms/modelscope/Qwen/Qwen3/abc123"),
            label: None,
            state: ModelState::Pending,
            created_at: NOW.to_owned(),
        };
        let modelscope_task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(modelscope.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_remote_pull_with_input(
                &modelscope,
                &modelscope_task,
                &pull_input(RemoteSource::Modelscope),
            )
            .unwrap();

        let local_name =
            LocalModelName::from_normalized_parts("Straße-Model", nfkc_casefold("Straße-Model"))
                .unwrap();
        let local = local_model(
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            ModelIdentity::LocalExternal {
                name: local_name.clone(),
                content_digest: digest('c'),
                source_path: canonical("/imports/strasse"),
            },
            "/imports/strasse",
        );
        registry.create_model(&local).unwrap();
        let unbound = import_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX", Ownership::External);
        registry
            .create_task_with_input(
                &unbound,
                &TaskInput::Import {
                    source_path: canonical("/imports/strasse"),
                    name: local_name,
                    label: None,
                    ownership: Ownership::External,
                    storage_root: canonical("/imports/strasse"),
                    replace: false,
                },
            )
            .unwrap();

        let unicode_remote = registry
            .target_query_resolution_rows(&TargetQuery::universal("ｗＥＮ３"))
            .unwrap();
        assert_eq!(
            unicode_remote
                .models
                .iter()
                .map(|model| model.model_id.clone())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([huggingface.model_id.clone(), modelscope.model_id.clone()])
        );
        assert_eq!(
            unicode_remote
                .tasks
                .iter()
                .map(|(task, _)| task.task_id.clone())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([
                huggingface_task.task_id.clone(),
                modelscope_task.task_id.clone(),
            ])
        );

        let unicode_local = registry
            .target_query_resolution_rows(&TargetQuery::universal("ＳＴＲＡＳＳＥ"))
            .unwrap();
        assert_eq!(unicode_local.models.len(), 1);
        assert_eq!(unicode_local.models[0].model_id, local.model_id);
        assert_eq!(unicode_local.tasks.len(), 1);
        assert_eq!(unicode_local.tasks[0].0.task_id, unbound.task_id);

        let model_id_union = registry
            .target_query_resolution_rows(&TargetQuery::universal(huggingface.model_id.as_str()))
            .unwrap();
        assert_eq!(model_id_union.models.len(), 1);
        assert_eq!(model_id_union.models[0].model_id, huggingface.model_id);
        assert_eq!(model_id_union.tasks.len(), 1);
        assert_eq!(model_id_union.tasks[0].0.task_id, huggingface_task.task_id);

        let task_id_union = registry
            .target_query_resolution_rows(&TargetQuery::universal(
                huggingface_task.task_id.as_str(),
            ))
            .unwrap();
        assert_eq!(task_id_union.models[0].model_id, huggingface.model_id);
        assert_eq!(task_id_union.tasks.len(), 1);
        assert_eq!(task_id_union.tasks[0].0.task_id, huggingface_task.task_id);

        let exact_remote = registry
            .target_query_resolution_rows(&TargetQuery::universal("huggingface:Qwen/Qwen3@main"))
            .unwrap();
        assert_eq!(exact_remote.models.len(), 1);
        assert_eq!(exact_remote.models[0].model_id, huggingface.model_id);
        assert_eq!(exact_remote.tasks.len(), 1);
        assert_eq!(exact_remote.tasks[0].0.task_id, huggingface_task.task_id);

        let exact_name = registry
            .target_query_resolution_rows(&TargetQuery::name_filter(
                &name("Qwen/Qwen3"),
                Some(ModelSource::Huggingface),
            ))
            .unwrap();
        assert_eq!(exact_name.models.len(), 1);
        assert_eq!(exact_name.models[0].model_id, huggingface.model_id);
        assert_eq!(exact_name.tasks.len(), 1);
        assert_eq!(exact_name.tasks[0].0.task_id, huggingface_task.task_id);

        let local_source = registry
            .target_query_resolution_rows(&TargetQuery::universal_discovery(
                "qwen3",
                Some(ModelSource::Local),
            ))
            .unwrap();
        assert!(local_source.models.is_empty());
        assert!(local_source.tasks.is_empty());

        let exact_model_id = registry
            .target_query_resolution_rows(&TargetQuery::model_id_filter(
                huggingface.model_id.as_str().parse().unwrap(),
            ))
            .unwrap();
        assert_eq!(exact_model_id.models.len(), 1);
        assert_eq!(exact_model_id.tasks.len(), 1);

        let exact_task_id = registry
            .target_query_resolution_rows(&TargetQuery::task_id_filter(
                huggingface_task.task_id.as_str().parse().unwrap(),
            ))
            .unwrap();
        assert_eq!(exact_task_id.models[0].model_id, huggingface.model_id);
        assert_eq!(exact_task_id.tasks.len(), 1);

        let short_model_id = registry
            .target_query_resolution_rows(&TargetQuery::model_id_filter(
                "mdl_01ARZ3NDEKTS".parse().unwrap(),
            ))
            .unwrap();
        assert_eq!(short_model_id.models.len(), 3);
        assert_eq!(short_model_id.tasks.len(), 2);

        let short_task_id = registry
            .target_query_resolution_rows(&TargetQuery::task_id_filter(
                "tsk_01ARZ3NDEKTS".parse().unwrap(),
            ))
            .unwrap();
        assert_eq!(short_task_id.models.len(), 2);
        assert_eq!(short_task_id.tasks.len(), 3);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn bounded_list_queries_filter_page_and_load_inputs_in_one_path() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let first = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models/a");
        let first_task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(first.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_remote_pull_with_input(
                &first,
                &first_task,
                &pull_input(RemoteSource::Huggingface),
            )
            .unwrap();
        let resolving = transition(
            &mut registry,
            &first_task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        transition(
            &mut registry,
            &first_task.task_id,
            resolving.status,
            resolving.state_version,
            TaskStatus::Failed,
        );

        let second = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW", "/models/b");
        let second_task = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            kind: TaskKind::Pull,
            model_id: Some(second.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_remote_pull_with_input(
                &second,
                &second_task,
                &pull_input(RemoteSource::Huggingface),
            )
            .unwrap();
        registry
            .connection
            .execute(
                "UPDATE models SET state = 'ready', ready_at = ?1 WHERE model_id = ?2",
                params![NOW, second.model_id.as_str()],
            )
            .unwrap();

        let import = NewTask {
            task_id: "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX".parse().unwrap(),
            kind: TaskKind::Import,
            model_id: None,
            parent_task_id: None,
            import_ownership: Some(Ownership::External),
            created_at: NOW.to_owned(),
        };
        registry
            .create_task_with_input(&import, &import_input(Ownership::External, false))
            .unwrap();

        let all_models = ListRequest {
            query: None,
            state: ModelListState::All,
            source: None,
            limit: None,
            cursor: None,
        };
        let rows = registry.model_list_rows(&all_models, None, 3).unwrap();
        assert_eq!(rows.models.len(), 2);
        assert_eq!(rows.unbound_imports.len(), 1);
        assert_eq!(rows.models[0].2.as_deref(), Some("main"));
        assert_eq!(rows.unbound_imports[0].1.name, "Qwen-Local");
        assert_eq!(
            rows.unbound_imports[0].1.label.as_deref(),
            Some("local label")
        );
        assert_eq!(rows.unbound_imports[0].1.ownership, Ownership::External);
        assert_eq!(
            rows.unbound_imports[0].1.storage_root.as_str(),
            "/imports/qwen"
        );

        let pending = registry
            .model_list_rows(
                &ListRequest {
                    state: ModelListState::Pending,
                    ..all_models.clone()
                },
                None,
                2,
            )
            .unwrap();
        assert!(pending.models.is_empty());
        assert_eq!(pending.unbound_imports.len(), 1);

        let ready = registry
            .model_list_rows(
                &ListRequest {
                    state: ModelListState::Ready,
                    ..all_models.clone()
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(ready.models[0].0.model_id, second.model_id);

        transition(
            &mut registry,
            &second_task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Canceled,
        );
        let ready_after_cancel = registry
            .model_list_rows(
                &ListRequest {
                    state: ModelListState::Ready,
                    ..all_models.clone()
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(ready_after_cancel.models[0].0.model_id, second.model_id);

        let requested_revision = registry
            .model_list_rows(
                &ListRequest {
                    query: Some(TargetQuery::universal("huggingface:Qwen/Qwen3@main")),
                    ..all_models.clone()
                },
                None,
                3,
            )
            .unwrap();
        assert_eq!(requested_revision.models.len(), 2);

        let casefolded_remote_name = registry
            .model_list_rows(
                &ListRequest {
                    query: Some(TargetQuery::universal("ＱｗＥＮ3")),
                    ..all_models.clone()
                },
                None,
                3,
            )
            .unwrap();
        assert_eq!(casefolded_remote_name.models.len(), 2);

        let missing = registry
            .model_list_rows(
                &ListRequest {
                    state: ModelListState::Missing,
                    ..all_models.clone()
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(missing.models[0].0.model_id, first.model_id);
        assert!(missing.unbound_imports.is_empty());

        let after_import = RegistryListPosition {
            group: 0,
            updated_at: NOW.to_owned(),
            identifier: import.task_id.to_string(),
        };
        let later = registry
            .model_list_rows(&all_models, Some(&after_import), 3)
            .unwrap();
        assert!(later.unbound_imports.is_empty());
        assert!(!later.models.is_empty());

        let task_rows = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::All,
                    kind: Some(TaskKind::Pull),
                    query: Some(TargetQuery::universal_discovery(
                        "huggingface:Qwen/Qwen3@main",
                        None,
                    )),
                    limit: None,
                    cursor: None,
                },
                None,
                2,
            )
            .unwrap();
        assert!(task_rows.active.is_empty());
        assert_eq!(task_rows.terminal.len(), 2);
        assert_eq!(task_rows.terminal[0].0.task_id, second_task.task_id);
        assert_eq!(task_rows.terminal[1].0.task_id, first_task.task_id);
        assert_eq!(task_rows.terminal[0].1, "Qwen/Qwen3");
        assert_eq!(task_rows.terminal[1].1, "Qwen/Qwen3");

        let contains_tasks = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::All,
                    kind: Some(TaskKind::Pull),
                    query: Some(TargetQuery::universal("ｗＥｎ3")),
                    limit: None,
                    cursor: None,
                },
                None,
                3,
            )
            .unwrap();
        assert_eq!(contains_tasks.terminal.len(), 2);

        let model_id_tasks = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::All,
                    kind: None,
                    query: Some(TargetQuery::model_id_filter(
                        first.model_id.as_str().parse().unwrap(),
                    )),
                    limit: None,
                    cursor: None,
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(model_id_tasks.terminal.len(), 1);
        assert_eq!(model_id_tasks.terminal[0].0.task_id, first_task.task_id);

        let task_id_tasks = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::All,
                    kind: None,
                    query: Some(TargetQuery::task_id_filter(
                        second_task.task_id.as_str().parse().unwrap(),
                    )),
                    limit: None,
                    cursor: None,
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(task_id_tasks.terminal.len(), 1);
        assert_eq!(task_id_tasks.terminal[0].0.task_id, second_task.task_id);

        let short_model_id_tasks = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::All,
                    kind: None,
                    query: Some(TargetQuery::model_id_filter(
                        "mdl_01ARZ3NDEKTS".parse().unwrap(),
                    )),
                    limit: None,
                    cursor: None,
                },
                None,
                3,
            )
            .unwrap();
        assert_eq!(short_model_id_tasks.terminal.len(), 2);

        let short_task_id_tasks = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::All,
                    kind: None,
                    query: Some(TargetQuery::task_id_filter(
                        "tsk_01ARZ3NDEKTS".parse().unwrap(),
                    )),
                    limit: None,
                    cursor: None,
                },
                None,
                3,
            )
            .unwrap();
        assert_eq!(short_task_id_tasks.active.len(), 1);
        assert_eq!(short_task_id_tasks.terminal.len(), 2);

        let local_tasks = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::Active,
                    kind: None,
                    query: Some(TargetQuery::name_filter(&name("Qwen-Local"), None)),
                    limit: None,
                    cursor: None,
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(local_tasks.active[0].0.task_id, import.task_id);
        assert_eq!(local_tasks.active[0].1, "Qwen-Local");

        let first_ids = registry.ids_after(None, 2).unwrap();
        let second_ids = registry
            .ids_after(first_ids.last().map(String::as_str), 8)
            .unwrap();
        assert_eq!(first_ids.len() + second_ids.len(), 5);
        assert!(first_ids.last().unwrap() < second_ids.first().unwrap());
    }

    #[test]
    fn p26_modelship_task_input_keeps_flat_json_and_a_bounded_enum_layout() {
        let input = modelship_input(
            'b',
            "Remote-Qwen",
            "a".repeat(64).parse().unwrap(),
            "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        );
        let encoded = serde_json::to_value(&input).unwrap();
        assert_eq!(encoded["kind"], "modelship_pull");
        assert!(encoded.get("details").is_none());
        assert_eq!(encoded["storage_root"], "/models");
        assert_eq!(encoded["name"]["display"], "Remote-Qwen");
        assert_eq!(serde_json::from_value::<TaskInput>(encoded).unwrap(), input);
        assert!(
            std::mem::size_of::<TaskInput>() <= 192,
            "TaskInput grew to {} bytes and will regress large task queries",
            std::mem::size_of::<TaskInput>()
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p26_modelship_manifest_binding_completion_and_object_reuse_are_atomic() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        register_remote_peer(&mut registry, 'b');
        register_remote_peer(&mut registry, 'c');
        let files = vec![
            remote_file(0, "config.json", 3, 'a'),
            remote_file(1, "tokenizer.json", 5, 'b'),
            remote_file(2, "weights/model.bin", 7, 'c'),
        ];
        let digest = remote_content_digest(&files);
        let task = modelship_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", None);
        let input = modelship_input(
            'b',
            "Remote-Qwen",
            digest.clone(),
            "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        );

        registry.create_modelship_pull_task(&task, &input).unwrap();
        let persisted = registry.task(&task.task_id).unwrap();
        assert_eq!(persisted.status, TaskStatus::Queued);
        assert_eq!(persisted.model_id, None);
        assert_eq!(registry.task_input(&task.task_id).unwrap(), input);
        let listed = registry
            .task_list_rows(
                &TaskListRequest {
                    state: TaskListState::Active,
                    kind: None,
                    query: None,
                    limit: None,
                    cursor: None,
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(listed.active[0].1, "Remote-Qwen");
        assert_eq!(
            registry
                .connection
                .query_row("SELECT count(*) FROM export_sessions", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap(),
            0,
            "the local task must exist before an export can be created"
        );

        let resolving = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let export_id = ExportId::new();
        let first_page = remote_page(&export_id, 0, false, &files, &files[..2]);
        let final_page = remote_page(&export_id, 1, true, &files, &files[2..]);

        let mut unsafe_page = first_page.clone();
        unsafe_page.items[0].relative_path = "../escape".to_owned();
        assert!(matches!(
            registry.append_modelship_manifest_page(
                &task.task_id,
                resolving.state_version,
                &unsafe_page,
                NOW,
            ),
            Err(RegistryError::InvalidData(message)) if message.contains("unsafe")
        ));
        assert!(
            registry
                .append_modelship_manifest_page(
                    &task.task_id,
                    resolving.state_version,
                    &final_page,
                    NOW,
                )
                .is_err(),
            "manifest pages cannot skip cursor zero"
        );
        assert_eq!(
            registry.modelship_manifest_resume(&task.task_id).unwrap(),
            ModelshipManifestResume {
                next_page_index: 0,
                final_page_persisted: false,
            }
        );

        registry
            .append_modelship_manifest_page(
                &task.task_id,
                resolving.state_version,
                &first_page,
                NOW,
            )
            .unwrap();
        assert!(
            registry
                .append_modelship_manifest_page(
                    &task.task_id,
                    resolving.state_version,
                    &first_page,
                    NOW,
                )
                .is_err(),
            "a persisted page cannot be replayed as a new page"
        );
        registry
            .append_modelship_manifest_page(
                &task.task_id,
                resolving.state_version,
                &final_page,
                NOW,
            )
            .unwrap();
        assert_eq!(
            registry.modelship_manifest_resume(&task.task_id).unwrap(),
            ModelshipManifestResume {
                next_page_index: 2,
                final_page_persisted: true,
            }
        );
        let persisted_page = registry.task_file_page(&task.task_id, None, 2).unwrap();
        assert_eq!(persisted_page.items.len(), 2);
        assert!(persisted_page.has_more);

        let binding = registry
            .bind_modelship_pull_manifest(
                &task.task_id,
                resolving.state_version,
                &digest,
                3,
                15,
                NOW,
            )
            .unwrap();
        assert!(binding.model_created);
        assert!(binding.object.is_none());
        let bound_task = registry.task(&task.task_id).unwrap();
        assert_eq!(bound_task.status, TaskStatus::Resolving);
        assert_eq!(bound_task.model_id.as_ref(), Some(&binding.model_id));
        assert_eq!(bound_task.files_total, Some(3));
        assert_eq!(bound_task.bytes_total, Some(15));

        let mut downloading = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Resolving,
            bound_task.state_version,
            TaskStatus::Downloading,
        );
        for file in &files {
            downloading = registry
                .repair_modelship_file_progress(
                    &task.task_id,
                    downloading.state_version,
                    &file.relative_path,
                    file.size_bytes,
                    NOW,
                )
                .unwrap();
        }
        let verifying = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Downloading,
            downloading.state_version,
            TaskStatus::Verifying,
        );
        let verified = registry
            .seal_modelship_verification(&task.task_id, verifying.state_version, NOW)
            .unwrap();
        let first_model_id = registry
            .complete_modelship_pull(&task.task_id, verified.state_version, NOW)
            .unwrap();
        let first_model = registry.model(&first_model_id).unwrap();
        assert_eq!(first_model.state, ModelState::Ready);
        assert_eq!(first_model.content_digest.as_ref(), Some(&digest));
        let listed = registry
            .model_list_rows(
                &ListRequest {
                    query: None,
                    state: ModelListState::Ready,
                    source: Some(ModelSource::Modelship),
                    limit: None,
                    cursor: None,
                },
                None,
                2,
            )
            .unwrap();
        assert_eq!(listed.models.len(), 1);
        assert_eq!(listed.models[0].2.as_deref(), Some(digest.as_str()));
        let object = registry
            .local_managed_object(&canonical("/models"), &digest)
            .unwrap()
            .unwrap();
        assert_eq!(object.manifest_model_id, first_model_id);

        let second_task = modelship_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW", None);
        let second_input = modelship_input(
            'c',
            "Other-Name",
            digest.clone(),
            "stg_01ARZ3NDEKTSV4RRFFQ69G5FAW",
        );
        registry
            .create_modelship_pull_task(&second_task, &second_input)
            .unwrap();
        let second_resolving = transition(
            &mut registry,
            &second_task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let second_export_id = ExportId::new();
        let second_first = remote_page(&second_export_id, 0, false, &files, &files[..2]);
        let second_final = remote_page(&second_export_id, 1, true, &files, &files[2..]);
        for page in [&second_first, &second_final] {
            registry
                .append_modelship_manifest_page(
                    &second_task.task_id,
                    second_resolving.state_version,
                    page,
                    NOW,
                )
                .unwrap();
        }
        let second_binding = registry
            .bind_modelship_pull_manifest(
                &second_task.task_id,
                second_resolving.state_version,
                &digest,
                3,
                15,
                NOW,
            )
            .unwrap();
        assert!(second_binding.model_created);
        assert_eq!(second_binding.object.as_ref(), Some(&object));
        assert_ne!(second_binding.model_id, first_model_id);
        let second_downloading = transition(
            &mut registry,
            &second_task.task_id,
            TaskStatus::Resolving,
            second_resolving.state_version,
            TaskStatus::Downloading,
        );
        let reused = registry
            .reuse_modelship_download(&second_task.task_id, second_downloading.state_version, NOW)
            .unwrap();
        let second_verifying = transition(
            &mut registry,
            &second_task.task_id,
            TaskStatus::Downloading,
            reused.state_version,
            TaskStatus::Verifying,
        );
        let second_verified = registry
            .seal_modelship_verification(&second_task.task_id, second_verifying.state_version, NOW)
            .unwrap();
        let second_model_id = registry
            .complete_modelship_pull(&second_task.task_id, second_verified.state_version, NOW)
            .unwrap();
        assert_eq!(
            registry.model(&second_model_id).unwrap().final_path,
            first_model.final_path
        );
        assert_eq!(
            registry
                .connection
                .query_row("SELECT count(*) FROM local_managed_objects", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap(),
            1
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p26_retry_restores_exact_offsets_while_fresh_staging_starts_empty() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        register_remote_peer(&mut registry, 'd');
        let files = vec![remote_file(0, "weights.bin", 10, 'a')];
        let digest = remote_content_digest(&files);
        let parent = modelship_task("tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV", None);
        let parent_input = modelship_input(
            'd',
            "Retry-Model",
            digest.clone(),
            "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        );
        registry
            .create_modelship_pull_task(&parent, &parent_input)
            .unwrap();
        let parent_resolving = transition(
            &mut registry,
            &parent.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let parent_page = remote_page(&ExportId::new(), 0, true, &files, &files);
        registry
            .append_modelship_manifest_page(
                &parent.task_id,
                parent_resolving.state_version,
                &parent_page,
                NOW,
            )
            .unwrap();
        registry
            .bind_modelship_pull_manifest(
                &parent.task_id,
                parent_resolving.state_version,
                &digest,
                1,
                10,
                NOW,
            )
            .unwrap();
        let parent_downloading = transition(
            &mut registry,
            &parent.task_id,
            TaskStatus::Resolving,
            parent_resolving.state_version,
            TaskStatus::Downloading,
        );
        let partial = registry
            .repair_modelship_file_progress(
                &parent.task_id,
                parent_downloading.state_version,
                "weights.bin",
                4,
                NOW,
            )
            .unwrap();
        let failed_parent = transition(
            &mut registry,
            &parent.task_id,
            TaskStatus::Downloading,
            partial.state_version,
            TaskStatus::Failed,
        );
        assert_eq!(failed_parent.bytes_completed, 4);

        let retry = modelship_task(
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            Some(parent.task_id.clone()),
        );
        let retry_input = modelship_input(
            'd',
            "Retry-Model",
            digest.clone(),
            "stg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        );
        registry
            .create_modelship_pull_task(&retry, &retry_input)
            .unwrap();
        let retry_resolving = transition(
            &mut registry,
            &retry.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let retry_page = remote_page(&ExportId::new(), 0, true, &files, &files);
        registry
            .append_modelship_manifest_page(
                &retry.task_id,
                retry_resolving.state_version,
                &retry_page,
                NOW,
            )
            .unwrap();
        registry
            .bind_modelship_pull_manifest(
                &retry.task_id,
                retry_resolving.state_version,
                &digest,
                1,
                10,
                NOW,
            )
            .unwrap();
        let retry_downloading = transition(
            &mut registry,
            &retry.task_id,
            TaskStatus::Resolving,
            retry_resolving.state_version,
            TaskStatus::Downloading,
        );
        let restored = registry
            .restore_modelship_retry_progress(&retry.task_id, retry_downloading.state_version, NOW)
            .unwrap();
        assert_eq!(restored.bytes_completed, 4);
        let restored_file = registry.task_file_page(&retry.task_id, None, 1).unwrap();
        assert_eq!(restored_file.items[0].bytes_completed, 4);
        assert_eq!(restored_file.items[0].status, FileStatus::Downloading);

        let failed_retry = transition(
            &mut registry,
            &retry.task_id,
            TaskStatus::Downloading,
            restored.state_version,
            TaskStatus::Failed,
        );
        let fresh = modelship_task(
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            Some(failed_retry.task_id.clone()),
        );
        let fresh_input = modelship_input(
            'd',
            "Retry-Model",
            digest.clone(),
            "stg_01ARZ3NDEKTSV4RRFFQ69G5FAX",
        );
        registry
            .create_modelship_pull_task(&fresh, &fresh_input)
            .unwrap();
        let fresh_resolving = transition(
            &mut registry,
            &fresh.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let fresh_page = remote_page(&ExportId::new(), 0, true, &files, &files);
        registry
            .append_modelship_manifest_page(
                &fresh.task_id,
                fresh_resolving.state_version,
                &fresh_page,
                NOW,
            )
            .unwrap();
        registry
            .bind_modelship_pull_manifest(
                &fresh.task_id,
                fresh_resolving.state_version,
                &digest,
                1,
                10,
                NOW,
            )
            .unwrap();
        let fresh_downloading = transition(
            &mut registry,
            &fresh.task_id,
            TaskStatus::Resolving,
            fresh_resolving.state_version,
            TaskStatus::Downloading,
        );
        let fresh_progress = registry
            .restore_modelship_retry_progress(&fresh.task_id, fresh_downloading.state_version, NOW)
            .unwrap();
        assert_eq!(fresh_progress.bytes_completed, 0);
        let fresh_file = registry.task_file_page(&fresh.task_id, None, 1).unwrap();
        assert_eq!(fresh_file.items[0].bytes_completed, 0);
        assert_eq!(fresh_file.items[0].status, FileStatus::Pending);
    }

    #[test]
    fn p26_export_lifecycle_is_owner_scoped_idempotent_and_page_addressable() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        let file = manifest_file();
        let source = complete_pull_snapshot(&mut registry, &file);
        let digest = content_digest(std::slice::from_ref(&file)).unwrap();
        let request = CreateExport {
            owner_node_id: owner.clone(),
            idempotency_key: "task-generation-1".to_owned(),
            local_task_id: None,
            preparation_generation: 1,
            source_model_id: source.model_id.clone(),
            expected_content_digest: Some(digest.clone()),
            staging_root: None,
            staging_key: None,
            lease_expires_at: "2026-10-31T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let (created, was_created) = registry.create_or_get_export(&request).unwrap();
        assert!(was_created);
        assert_eq!(created.state, ExportState::Preparing);
        let (replayed, was_created) = registry.create_or_get_export(&request).unwrap();
        assert!(!was_created);
        assert_eq!(replayed.export_id, created.export_id);

        let exported = remote_file(0, "weights.bin", 3, 'a');
        let progress = registry
            .append_export_files(
                &created.export_id,
                created.preparation_generation,
                std::slice::from_ref(&exported),
                NOW,
            )
            .unwrap();
        assert_eq!(progress.progress_files, 1);
        assert_eq!(progress.progress_bytes, 3);
        assert!(
            registry
                .append_export_files(
                    &created.export_id,
                    created.preparation_generation,
                    std::slice::from_ref(&exported),
                    NOW,
                )
                .is_err(),
            "an export index cannot replay file zero as its next batch"
        );
        let ready = registry
            .seal_export(
                &created.export_id,
                created.preparation_generation,
                Some(&digest),
                "2026-10-31T11:00:00.000Z",
                NOW,
            )
            .unwrap();
        assert_eq!(ready.state, ExportState::Ready);
        assert_eq!(ready.content_digest.as_ref(), Some(&digest));
        let page = registry
            .export_manifest_page(&created.export_id, &owner, 0)
            .unwrap()
            .unwrap();
        assert!(page.final_page);
        assert_eq!(page.items, vec![exported.clone()]);
        assert!(
            serde_json::to_vec(&page).unwrap().len() <= MAX_REMOTE_PAGE_BYTES,
            "the persisted page must retain the frozen byte bound"
        );
        assert_eq!(
            registry.export_file(&created.export_id, &owner, 0).unwrap(),
            Some(exported)
        );

        let other: NodeId = format!("node_{}", "c".repeat(64)).parse().unwrap();
        assert!(
            registry
                .export_for_owner(&created.export_id, &other)
                .unwrap()
                .is_none()
        );
        assert!(
            registry
                .release_export(&created.export_id, &other, NOW)
                .is_err()
        );
        let released = registry
            .release_export(&created.export_id, &owner, NOW)
            .unwrap();
        assert_eq!(released.state, ExportState::Released);
        assert_eq!(
            registry
                .release_export(&created.export_id, &owner, NOW)
                .unwrap()
                .state,
            ExportState::Released
        );
        assert!(registry.preparing_exports().unwrap().is_empty());
    }

    #[test]
    fn p26_export_page_sizing_uses_the_largest_bounded_prefix() {
        let export_id = ExportId::new();
        let content_digest: ContentDigest = "a".repeat(64).parse().unwrap();
        let files = (0_u64..100)
            .map(|index| RemoteManifestFile {
                file_index: index,
                relative_path: format!("files/{index:03}-{}", "x".repeat(3_980)),
                size_bytes: 1,
                sha256: "b".repeat(64),
            })
            .collect::<Vec<_>>();

        let count = fitting_export_page_prefix(
            &export_id,
            0,
            u64::try_from(files.len()).unwrap(),
            u64::try_from(files.len()).unwrap(),
            &content_digest,
            &files,
        )
        .unwrap();

        assert!(count > 0 && count < files.len());
        let items = files[..count].to_vec();
        let digest = page_digest(
            export_id.as_str(),
            0,
            false,
            u64::try_from(files.len()).unwrap(),
            u64::try_from(files.len()).unwrap(),
            &content_digest,
            &items,
        )
        .unwrap();
        let page = RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: export_id.to_string(),
            page_index: 0,
            final_page: false,
            total_files: u64::try_from(files.len()).unwrap(),
            total_size_bytes: u64::try_from(files.len()).unwrap(),
            content_digest: content_digest.clone(),
            page_digest: digest,
            items,
        };
        page.validate().unwrap();

        let oversized = RemoteManifestPage {
            page_digest: "0".repeat(64),
            items: files[..=count].to_vec(),
            ..page
        };
        assert!(serde_json::to_vec(&oversized).unwrap().len() > MAX_REMOTE_PAGE_BYTES);
    }

    #[test]
    fn p26_export_persists_expected_digest_and_accepts_missing_source_sha256() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        let file = manifest_file();
        let source = complete_pull_snapshot(&mut registry, &file);
        let digest = content_digest(std::slice::from_ref(&file)).unwrap();
        registry
            .connection
            .execute(
                "UPDATE model_files
                 SET checksum_kind = 'none', checksum_value = NULL
                 WHERE model_id = ?1",
                [source.model_id.as_str()],
            )
            .unwrap();
        let request = CreateExport {
            owner_node_id: owner,
            idempotency_key: "missing-sha256".to_owned(),
            local_task_id: None,
            preparation_generation: 1,
            source_model_id: source.model_id.clone(),
            expected_content_digest: Some(digest.clone()),
            staging_root: None,
            staging_key: None,
            lease_expires_at: "2026-10-31T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };

        let (created, was_created) = registry.create_or_get_export(&request).unwrap();

        assert!(was_created);
        assert_eq!(created.content_digest.as_ref(), Some(&digest));
        let exported = RemoteManifestFile {
            file_index: 0,
            relative_path: file.relative_path,
            size_bytes: file.size_bytes.unwrap(),
            sha256: file.checksum_value.unwrap(),
        };
        registry
            .append_export_files(
                &created.export_id,
                created.preparation_generation,
                &[exported],
                NOW,
            )
            .unwrap();
        let ready = registry
            .seal_export(
                &created.export_id,
                created.preparation_generation,
                Some(&digest),
                "2026-10-31T11:00:00.000Z",
                NOW,
            )
            .unwrap();
        assert_eq!(ready.content_digest, Some(digest));
    }

    #[test]
    fn p26_export_digest_mismatch_is_a_source_change() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        let file = manifest_file();
        let source = complete_pull_snapshot(&mut registry, &file);
        let wrong: ContentDigest = "0".repeat(64).parse().unwrap();
        let request = CreateExport {
            owner_node_id: owner,
            idempotency_key: "digest-mismatch".to_owned(),
            local_task_id: None,
            preparation_generation: 1,
            source_model_id: source.model_id.clone(),
            expected_content_digest: Some(wrong.clone()),
            staging_root: None,
            staging_key: None,
            lease_expires_at: "2026-10-31T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let (created, _) = registry.create_or_get_export(&request).unwrap();
        let exported = RemoteManifestFile {
            file_index: 0,
            relative_path: file.relative_path,
            size_bytes: file.size_bytes.unwrap(),
            sha256: file.checksum_value.unwrap(),
        };
        registry
            .append_export_files(
                &created.export_id,
                created.preparation_generation,
                &[exported],
                NOW,
            )
            .unwrap();

        let error = registry
            .seal_export(
                &created.export_id,
                created.preparation_generation,
                Some(&wrong),
                "2026-10-31T11:00:00.000Z",
                NOW,
            )
            .unwrap_err();

        assert!(matches!(error, RegistryError::LocalContentChanged(id) if id == source.model_id));
    }

    fn staging_capacity_fixture(registry: &mut Registry) -> CreateExport {
        let owner = register_remote_peer(registry, 'b');
        let model_id = complete_external_import(
            registry,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            'a',
            false,
        )
        .unwrap();
        registry
            .connection
            .execute(
                "UPDATE models SET size_bytes = ?1 WHERE model_id = ?2",
                params![
                    to_required_i64(REMOTE_STAGING_OPERATION_BYTES).unwrap(),
                    model_id.as_str()
                ],
            )
            .unwrap();
        CreateExport {
            owner_node_id: owner,
            idempotency_key: "capacity-export".to_owned(),
            local_task_id: None,
            preparation_generation: 1,
            source_model_id: model_id,
            expected_content_digest: None,
            staging_root: Some(canonical("/stage-one")),
            staging_key: Some("capacity-export".to_owned()),
            lease_expires_at: "2026-12-01T00:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p36_staging_reservation_serializes_mixed_export_push_receive_across_connections() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let export_request = staging_capacity_fixture(&mut registry);
        let (export, _) = registry.create_or_get_export(&export_request).unwrap();
        let push = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Push,
            model_id: Some(export_request.source_model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        registry
            .create_modelship_push_task(
                &push,
                &push_input('b', &export_request.source_model_id, "capacity-push"),
            )
            .unwrap();
        registry
            .create_or_get_export(&CreateExport {
                local_task_id: Some(push.task_id),
                idempotency_key: "capacity-push".to_owned(),
                staging_root: Some(canonical("/stage-two")),
                staging_key: Some("capacity-push".to_owned()),
                ..export_request.clone()
            })
            .unwrap();
        let (_, receive, _, _) = transfer_fixture(
            &mut registry,
            'c',
            &[remote_file(
                0,
                "large.bin",
                REMOTE_STAGING_OPERATION_BYTES,
                'a',
            )],
        );
        registry.create_or_get_transfer(&receive).unwrap();
        assert_eq!(
            registry.export_staging_reserved_bytes().unwrap()
                + registry.transfer_reserved_payload_bytes().unwrap(),
            3 * REMOTE_STAGING_OPERATION_BYTES
        );
        assert!(
            !registry
                .create_or_get_export_with_capacity(&export_request, |_| panic!(
                    "replay must not reserve twice"
                ))
                .unwrap()
                .1
        );
        let next_export = CreateExport {
            idempotency_key: "race-export".to_owned(),
            staging_root: Some(canonical("/stage-three")),
            staging_key: Some("race-export".to_owned()),
            ..export_request.clone()
        };
        let mut next_receive = receive.clone();
        next_receive.operation_id = OperationId::new();
        next_receive.transfer_id = TransferId::new();
        next_receive.idempotency_key = "race-receive".to_owned();
        next_receive.canonical_storage_root = canonical("/stage-four");
        let barrier = std::sync::Barrier::new(2);
        let (export_result, receive_result) = std::thread::scope(|scope| {
            let export_thread = scope.spawn(|| {
                let mut registry = Registry::open(&path).unwrap();
                barrier.wait();
                registry.create_or_get_export(&next_export).map(|_| ())
            });
            let receive_thread = scope.spawn(|| {
                let mut registry = Registry::open(&path).unwrap();
                barrier.wait();
                registry.create_or_get_transfer(&next_receive).map(|_| ())
            });
            (
                export_thread.join().unwrap(),
                receive_thread.join().unwrap(),
            )
        });
        assert_ne!(export_result.is_ok(), receive_result.is_ok());
        let failure = export_result
            .err()
            .or_else(|| receive_result.err())
            .unwrap();
        assert_eq!(failure.code(), ErrorCode::TransferStorageLimit);
        drop(registry);
        let mut registry = Registry::open(&path).unwrap();
        assert_eq!(
            registry.export_staging_reserved_bytes().unwrap()
                + registry.transfer_reserved_payload_bytes().unwrap(),
            REMOTE_STAGING_HOME_BYTES
        );
        registry
            .cancel_transfer(
                &receive.transfer_id,
                &receive.owner_node_id,
                &receive.bound_session_id,
                NOW,
            )
            .unwrap();
        assert_eq!(
            registry.transfer_reserved_payload_bytes().unwrap() % REMOTE_STAGING_OPERATION_BYTES,
            0
        );
        registry
            .fail_export(&export.export_id, ErrorCode::DiskFull, "full", NOW)
            .unwrap();
        registry
            .release_export(&export.export_id, &export.owner_node_id, NOW)
            .unwrap();
        assert_eq!(
            registry.export_staging_reserved_bytes().unwrap()
                + registry.transfer_reserved_payload_bytes().unwrap(),
            REMOTE_STAGING_HOME_BYTES
        );
        for _ in 0..2 {
            registry
                .complete_export_staging_cleanup(&export.export_id, NOW)
                .unwrap();
        }
        assert_eq!(
            registry.export_staging_reserved_bytes().unwrap()
                + registry.transfer_reserved_payload_bytes().unwrap(),
            3 * REMOTE_STAGING_OPERATION_BYTES
        );
        registry
            .expire_transfer_placeholders("2027-01-01T00:00:00.000Z")
            .unwrap();
        assert_eq!(
            registry
                .transfer_for_operation(&receive.operation_id)
                .unwrap()
                .unwrap()
                .lifecycle_state,
            TransferLifecycleState::Canceled
        );
        assert_eq!(
            registry.transfer_reserved_payload_bytes().unwrap(),
            REMOTE_STAGING_OPERATION_BYTES
        );
    }

    #[test]
    fn p36_staging_capacity_rejection_rolls_back_and_replay_remains_readable() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let request = staging_capacity_fixture(&mut registry);
        registry
            .connection
            .execute(
                "UPDATE models SET size_bytes = size_bytes + 1 WHERE model_id = ?1",
                [request.source_model_id.as_str()],
            )
            .unwrap();
        assert_eq!(
            registry.create_or_get_export(&request).unwrap_err().code(),
            ErrorCode::TransferStorageLimit
        );
        assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
        registry
            .connection
            .execute(
                "UPDATE models SET size_bytes = size_bytes - 1 WHERE model_id = ?1",
                [request.source_model_id.as_str()],
            )
            .unwrap();
        let rejected = registry.create_or_get_export_with_capacity(&request, |_| {
            Err(RegistryError::StorageLimit {
                resource: "metadata",
                required: 1,
                available: 0,
            })
        });
        assert_eq!(
            rejected.unwrap_err().code(),
            ErrorCode::TransferStorageLimit
        );
        assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
        assert!(
            registry
                .export_for_owner_key(&request.owner_node_id, &request.idempotency_key)
                .unwrap()
                .is_none()
        );
        registry.create_or_get_export(&request).unwrap();
        assert!(
            !registry
                .create_or_get_export_with_capacity(&request, |_| panic!(
                    "existing operation remains queryable under low capacity"
                ))
                .unwrap()
                .1
        );
        assert_eq!(
            registry.export_staging_reserved_bytes().unwrap(),
            REMOTE_STAGING_OPERATION_BYTES
        );
    }

    #[test]
    fn p26_external_export_cleanup_marker_preserves_quota_and_is_recoverable() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        let model_id = complete_external_import(
            &mut registry,
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            'a',
            false,
        )
        .unwrap();
        let digest = registry.model(&model_id).unwrap().content_digest.unwrap();
        let request = CreateExport {
            owner_node_id: owner.clone(),
            idempotency_key: "external-cleanup".to_owned(),
            local_task_id: None,
            preparation_generation: 1,
            source_model_id: model_id,
            expected_content_digest: Some(digest),
            staging_root: Some(canonical("/imports/qwen")),
            staging_key: Some("export-cleanup".to_owned()),
            lease_expires_at: "2026-10-31T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let (created, _) = registry.create_or_get_export(&request).unwrap();
        assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 3);
        assert_eq!(registry.expired_exports(NOW).unwrap().len(), 0);
        assert_eq!(
            registry
                .expired_exports("2026-11-01T00:00:00.000Z")
                .unwrap(),
            vec![created.clone()]
        );

        let released = registry
            .release_export(&created.export_id, &owner, NOW)
            .unwrap();
        assert_eq!(released.state, ExportState::Released);
        assert_eq!(
            registry.exports_pending_staging_cleanup().unwrap(),
            vec![released]
        );
        assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 3);

        let cleaned = registry
            .complete_export_staging_cleanup(&created.export_id, NOW)
            .unwrap();
        assert!(cleaned.staging_root.is_none());
        assert!(cleaned.staging_key.is_none());
        assert!(
            registry
                .exports_pending_staging_cleanup()
                .unwrap()
                .is_empty()
        );
        assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
        assert_eq!(
            registry
                .complete_export_staging_cleanup(&created.export_id, NOW)
                .unwrap(),
            cleaned
        );
        let (replayed, was_created) = registry.create_or_get_export(&request).unwrap();
        assert!(!was_created);
        assert_eq!(replayed, cleaned);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p26_1_and_1000_file_export_manifest_and_download_indexes_stay_bounded() {
        for file_count in [1_u64, 1_000] {
            let directory = TempDir::new().unwrap();
            let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
            let owner = register_remote_peer(&mut registry, 'c');
            let mut model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
            model.state = ModelState::Ready;
            registry.create_model(&model).unwrap();

            let mut digest_builder = ContentDigestBuilder::new();
            {
                let transaction = registry.connection.transaction().unwrap();
                for index in 0..file_count {
                    let file = remote_file(index, &format!("files/{index:06}.bin"), 1, 'a');
                    digest_builder.push(&file).unwrap();
                    insert_model_file(&transaction, &model.model_id, &file.as_manifest_file())
                        .unwrap();
                }
                transaction
                    .execute(
                        "UPDATE models
                         SET file_count = ?1, size_bytes = ?1, ready_at = ?2
                         WHERE model_id = ?3",
                        params![
                            to_required_i64(file_count).unwrap(),
                            NOW,
                            model.model_id.as_str()
                        ],
                    )
                    .unwrap();
                transaction.commit().unwrap();
            }
            let digest = digest_builder.finish(file_count, file_count, None).unwrap();
            let baseline_rss = process_rss_kib();
            let mut peak_rss = baseline_rss;
            let overall_started = std::time::Instant::now();

            let request = CreateExport {
                owner_node_id: owner.clone(),
                idempotency_key: format!("resource-boundary-{file_count}"),
                local_task_id: None,
                preparation_generation: 1,
                source_model_id: model.model_id.clone(),
                expected_content_digest: Some(digest.clone()),
                staging_root: None,
                staging_key: None,
                lease_expires_at: "2026-10-31T10:00:00.000Z".to_owned(),
                created_at: NOW.to_owned(),
            };
            let catalog_started = std::time::Instant::now();
            let (export, created) = registry.create_or_get_export(&request).unwrap();
            let catalog_elapsed = catalog_started.elapsed();
            assert!(created);
            peak_rss = peak_rss.max(process_rss_kib());

            let prepare_started = std::time::Instant::now();
            let mut batch = Vec::with_capacity(EXPORT_HASH_BATCH_FILES);
            for index in 0..file_count {
                batch.push(remote_file(index, &format!("files/{index:06}.bin"), 1, 'a'));
                if batch.len() == EXPORT_HASH_BATCH_FILES || index + 1 == file_count {
                    registry
                        .append_export_files(
                            &export.export_id,
                            export.preparation_generation,
                            &batch,
                            NOW,
                        )
                        .unwrap();
                    batch.clear();
                    peak_rss = peak_rss.max(process_rss_kib());
                }
            }
            let append_elapsed = prepare_started.elapsed();
            let seal_started = std::time::Instant::now();
            registry
                .seal_export(
                    &export.export_id,
                    export.preparation_generation,
                    Some(&digest),
                    "2026-10-31T11:00:00.000Z",
                    NOW,
                )
                .unwrap();
            let seal_elapsed = seal_started.elapsed();
            let prepare_elapsed = prepare_started.elapsed();
            peak_rss = peak_rss.max(process_rss_kib());

            let manifest_started = std::time::Instant::now();
            let mut page_index = 0_u32;
            let mut expected_file_index = 0_u64;
            loop {
                let page = registry
                    .export_manifest_page(&export.export_id, &owner, page_index)
                    .unwrap()
                    .unwrap();
                assert!(page.items.len() <= MAX_REMOTE_PAGE_ITEMS);
                assert!(serde_json::to_vec(&page).unwrap().len() <= MAX_REMOTE_PAGE_BYTES);
                for item in &page.items {
                    assert_eq!(item.file_index, expected_file_index);
                    expected_file_index += 1;
                }
                peak_rss = peak_rss.max(process_rss_kib());
                if page.final_page {
                    break;
                }
                page_index += 1;
            }
            let manifest_elapsed = manifest_started.elapsed();
            assert_eq!(expected_file_index, file_count);

            let download_started = std::time::Instant::now();
            for file_index in 0..file_count {
                let file = registry
                    .export_file(&export.export_id, &owner, file_index)
                    .unwrap()
                    .unwrap();
                assert_eq!(file.file_index, file_index);
                assert_eq!(file.relative_path, format!("files/{file_index:06}.bin"));
            }
            let download_elapsed = download_started.elapsed();
            peak_rss = peak_rss.max(process_rss_kib());

            let overall_elapsed = overall_started.elapsed();
            if let (Some(baseline), Some(peak)) = (baseline_rss, peak_rss) {
                let growth = peak.saturating_sub(baseline);
                assert!(
                    growth <= 64 * 1024,
                    "{file_count}-file Registry flow grew RSS by {growth} KiB"
                );
                eprintln!(
                    "P26_RESOURCE files={file_count} pages={} rss_baseline_kib={baseline} rss_peak_kib={peak} catalog_ms={} append_ms={} seal_ms={} prepare_ms={} manifest_ms={} download_lookup_ms={} total_ms={}",
                    page_index + 1,
                    catalog_elapsed.as_millis(),
                    append_elapsed.as_millis(),
                    seal_elapsed.as_millis(),
                    prepare_elapsed.as_millis(),
                    manifest_elapsed.as_millis(),
                    download_elapsed.as_millis(),
                    overall_elapsed.as_millis(),
                );
            }
        }
    }

    #[test]
    #[ignore = "executed once by the fixed resource-rust QA gate"]
    #[allow(clippy::too_many_lines)]
    fn p26_100000_file_export_and_manifest_traversal_stay_bounded() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let owner = register_remote_peer(&mut registry, 'd');
        let mut model = remote_model("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "/models");
        model.state = ModelState::Ready;
        registry.create_model(&model).unwrap();

        let mut digest_builder = ContentDigestBuilder::new();
        {
            let transaction = registry.connection.transaction().unwrap();
            for index in 0..MAX_REMOTE_FILES {
                let file = remote_file(index, &format!("files/{index:06}.bin"), 1, 'a');
                digest_builder.push(&file).unwrap();
                insert_model_file(&transaction, &model.model_id, &file.as_manifest_file()).unwrap();
            }
            transaction
                .execute(
                    "UPDATE models
                     SET file_count = ?1, size_bytes = ?1, ready_at = ?2
                     WHERE model_id = ?3",
                    params![
                        to_required_i64(MAX_REMOTE_FILES).unwrap(),
                        NOW,
                        model.model_id.as_str()
                    ],
                )
                .unwrap();
            transaction.commit().unwrap();
        }
        let digest = digest_builder
            .finish(MAX_REMOTE_FILES, MAX_REMOTE_FILES, None)
            .unwrap();
        let baseline_rss = process_rss_kib();
        let mut peak_rss = baseline_rss;
        let overall_started = std::time::Instant::now();

        let request = CreateExport {
            owner_node_id: owner.clone(),
            idempotency_key: "resource-boundary-100000".to_owned(),
            local_task_id: None,
            preparation_generation: 1,
            source_model_id: model.model_id.clone(),
            expected_content_digest: Some(digest.clone()),
            staging_root: None,
            staging_key: None,
            lease_expires_at: "2026-10-31T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let catalog_started = std::time::Instant::now();
        let (export, created) = registry.create_or_get_export(&request).unwrap();
        let catalog_elapsed = catalog_started.elapsed();
        assert!(created);
        peak_rss = peak_rss.max(process_rss_kib());

        let prepare_started = std::time::Instant::now();
        let mut batch = Vec::with_capacity(EXPORT_HASH_BATCH_FILES);
        for index in 0..MAX_REMOTE_FILES {
            batch.push(remote_file(index, &format!("files/{index:06}.bin"), 1, 'a'));
            if batch.len() == EXPORT_HASH_BATCH_FILES || index + 1 == MAX_REMOTE_FILES {
                registry
                    .append_export_files(
                        &export.export_id,
                        export.preparation_generation,
                        &batch,
                        NOW,
                    )
                    .unwrap();
                batch.clear();
                peak_rss = peak_rss.max(process_rss_kib());
            }
        }
        let append_elapsed = prepare_started.elapsed();
        let seal_started = std::time::Instant::now();
        let ready = registry
            .seal_export(
                &export.export_id,
                export.preparation_generation,
                Some(&digest),
                "2026-10-31T11:00:00.000Z",
                NOW,
            )
            .unwrap();
        let seal_elapsed = seal_started.elapsed();
        let prepare_elapsed = prepare_started.elapsed();
        assert_eq!(ready.file_count, Some(MAX_REMOTE_FILES));
        assert_eq!(ready.size_bytes, Some(MAX_REMOTE_FILES));
        peak_rss = peak_rss.max(process_rss_kib());

        let manifest_started = std::time::Instant::now();
        let mut page_index = 0_u32;
        let mut expected_file_index = 0_u64;
        loop {
            let page = registry
                .export_manifest_page(&export.export_id, &owner, page_index)
                .unwrap()
                .unwrap();
            assert!(page.items.len() <= MAX_REMOTE_PAGE_ITEMS);
            assert!(serde_json::to_vec(&page).unwrap().len() <= MAX_REMOTE_PAGE_BYTES);
            for item in &page.items {
                assert_eq!(item.file_index, expected_file_index);
                expected_file_index += 1;
            }
            peak_rss = peak_rss.max(process_rss_kib());
            if page.final_page {
                break;
            }
            page_index += 1;
        }
        let manifest_elapsed = manifest_started.elapsed();
        assert_eq!(expected_file_index, MAX_REMOTE_FILES);
        assert_eq!(page_index + 1, 391);

        let download_started = std::time::Instant::now();
        for file_index in 0..MAX_REMOTE_FILES {
            let file = registry
                .export_file(&export.export_id, &owner, file_index)
                .unwrap()
                .unwrap();
            assert_eq!(file.file_index, file_index);
            assert_eq!(file.relative_path, format!("files/{file_index:06}.bin"));
            assert_eq!(file.size_bytes, 1);
        }
        let download_elapsed = download_started.elapsed();
        peak_rss = peak_rss.max(process_rss_kib());

        let overall_elapsed = overall_started.elapsed();
        assert!(overall_elapsed < Duration::from_secs(120));
        assert!(manifest_elapsed < Duration::from_secs(30));
        assert!(download_elapsed < Duration::from_secs(60));
        if let (Some(baseline), Some(peak)) = (baseline_rss, peak_rss) {
            let growth = peak.saturating_sub(baseline);
            assert!(
                growth <= 256 * 1024,
                "100000-file Registry flow grew RSS by {growth} KiB"
            );
            eprintln!(
                "P26_RESOURCE files=100000 pages=391 rss_baseline_kib={baseline} rss_peak_kib={peak} catalog_ms={} append_ms={} seal_ms={} prepare_ms={} manifest_ms={} download_lookup_ms={} total_ms={}",
                catalog_elapsed.as_millis(),
                append_elapsed.as_millis(),
                seal_elapsed.as_millis(),
                prepare_elapsed.as_millis(),
                manifest_elapsed.as_millis(),
                download_elapsed.as_millis(),
                overall_elapsed.as_millis(),
            );
        }
    }

    #[test]
    fn p27_transfer_creation_is_idempotent_and_rejects_changed_parameters() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let files = vec![remote_file(0, "weights.bin", 3, 'a')];
        let (_owner, request, _receive, _page) = transfer_fixture(&mut registry, 'b', &files);

        let (created, was_created) = registry.create_or_get_transfer(&request).unwrap();
        assert!(was_created);
        assert_eq!(
            created.lifecycle_state,
            TransferLifecycleState::AwaitingManifest
        );
        let (replayed, was_created) = registry.create_or_get_transfer(&request).unwrap();
        assert!(!was_created);
        assert_eq!(replayed, created);
        assert_eq!(
            registry
                .transfer_for_operation(&request.operation_id)
                .unwrap(),
            Some(created)
        );

        let mut changed = request.clone();
        changed.total_size_bytes += 1;
        assert!(matches!(
            registry.create_or_get_transfer(&changed),
            Err(RegistryError::InvalidData(message)) if message.contains("idempotency key")
        ));

        let mut reused_operation = request;
        reused_operation.transfer_id = TransferId::new();
        reused_operation.idempotency_key = "another-key".to_owned();
        assert!(matches!(
            registry.create_or_get_transfer(&reused_operation),
            Err(RegistryError::InvalidData(message)) if message.contains("operation ID")
        ));
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p29_push_failure_preserves_remote_truth_and_source_across_restart() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("registry.db");
        let mut registry = Registry::open(&path).unwrap();
        let source = complete_pull_snapshot(&mut registry, &manifest_file());
        let original = registry.model(&source.model_id).unwrap();
        let original_files = registry.model_files(&source.model_id).unwrap();
        register_remote_peer(&mut registry, 'b');
        for (remote_status, cancel_pending) in [("unknown", true), ("not_committed", false)] {
            let task = NewTask {
                task_id: TaskId::new(),
                kind: TaskKind::Push,
                model_id: Some(source.model_id.clone()),
                parent_task_id: None,
                import_ownership: None,
                created_at: NOW.to_owned(),
            };
            let input = push_input('b', &source.model_id, "push-staging");
            registry.create_modelship_push_task(&task, &input).unwrap();
            let active = transition(
                &mut registry,
                &task.task_id,
                TaskStatus::Queued,
                0,
                TaskStatus::Resolving,
            );
            let events = registry.task_events(&task.task_id, None).unwrap();
            for (version, truth, message) in [
                (active.state_version + 1, remote_status, "connection lost"),
                (active.state_version, "completed", "connection lost"),
                (active.state_version, remote_status, ""),
            ] {
                assert!(
                    registry
                        .fail_modelship_push_remote(
                            &task.task_id,
                            version,
                            truth,
                            cancel_pending,
                            ErrorCode::NetworkError,
                            message,
                            true,
                            Some("task retry"),
                            NOW
                        )
                        .is_err()
                );
                assert_eq!(registry.task(&task.task_id).unwrap(), active);
                assert_eq!(registry.task_events(&task.task_id, None).unwrap(), events);
            }
            let failed = registry
                .fail_modelship_push_remote(
                    &task.task_id,
                    active.state_version,
                    remote_status,
                    cancel_pending,
                    ErrorCode::NetworkError,
                    "connection lost",
                    true,
                    Some("task retry"),
                    NOW,
                )
                .unwrap();
            assert_eq!(failed.status, TaskStatus::Failed);
            assert_eq!(failed.state_version, active.state_version + 1);
            assert_eq!(failed.remote_commit_status.as_deref(), Some(remote_status));
            assert_eq!(failed.remote_cancel_pending, cancel_pending);
            assert_eq!(
                failed.error_code.as_deref(),
                Some(ErrorCode::NetworkError.as_str())
            );
            assert_eq!(failed.error_message.as_deref(), Some("connection lost"));
            assert_eq!(failed.error_retryable, Some(true));
            assert_eq!(failed.error_action.as_deref(), Some("task retry"));
            assert_eq!(failed.progress_phase.as_deref(), Some("failed"));
            assert_eq!(failed.finished_at.as_deref(), Some(NOW));
            assert!(failed.heartbeat_at.is_none());
            let events = registry
                .task_events(&task.task_id, Some(active.state_version))
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].state_version, failed.state_version);
            assert_eq!(
                events[0].payload_json,
                r#"{"from":"resolving","to":"failed"}"#
            );
            drop(registry);
            registry = Registry::open(&path).unwrap();
            assert_eq!(registry.task(&task.task_id).unwrap(), failed);
            assert_eq!(registry.task_input(&task.task_id).unwrap(), input);
            assert_eq!(
                registry
                    .task_events(&task.task_id, Some(active.state_version))
                    .unwrap(),
                events
            );
            assert_eq!(registry.model(&source.model_id).unwrap(), original);
            assert_eq!(
                registry.model_files(&source.model_id).unwrap(),
                original_files
            );
            assert!(
                registry
                    .fail_modelship_push_remote(
                        &task.task_id,
                        failed.state_version,
                        "not_committed",
                        false,
                        ErrorCode::NetworkError,
                        "late failure",
                        true,
                        None,
                        NOW
                    )
                    .is_err()
            );
            assert_eq!(registry.task(&task.task_id).unwrap(), failed);
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p27_push_commit_request_binding_and_receipt_preserve_local_source_truth() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let file = manifest_file();
        let source = complete_pull_snapshot(&mut registry, &file);
        let original_latest_task = registry
            .model(&source.model_id)
            .unwrap()
            .latest_task_id
            .unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        let task = NewTask {
            task_id: TaskId::new(),
            kind: TaskKind::Push,
            model_id: Some(source.model_id.clone()),
            parent_task_id: None,
            import_ownership: None,
            created_at: NOW.to_owned(),
        };
        let input = push_input('b', &source.model_id, "push-staging");
        registry.create_modelship_push_task(&task, &input).unwrap();
        let resolving = transition(
            &mut registry,
            &task.task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
        );
        let TaskInput::ModelshipPush(details) = &input else {
            unreachable!();
        };
        let digest = content_digest(std::slice::from_ref(&file)).unwrap();
        let export_request = CreateExport {
            owner_node_id: owner,
            idempotency_key: "push-export".to_owned(),
            local_task_id: Some(task.task_id.clone()),
            preparation_generation: 1,
            source_model_id: source.model_id.clone(),
            expected_content_digest: Some(digest.clone()),
            staging_root: None,
            staging_key: None,
            lease_expires_at: "2026-11-04T10:00:00.000Z".to_owned(),
            created_at: NOW.to_owned(),
        };
        let (export, _) = registry.create_or_get_export(&export_request).unwrap();
        let exported = remote_file(0, "weights.bin", 3, 'a');
        registry
            .append_export_files(&export.export_id, 1, std::slice::from_ref(&exported), NOW)
            .unwrap();
        registry
            .seal_export(
                &export.export_id,
                1,
                Some(&digest),
                "2026-11-04T10:00:00.000Z",
                NOW,
            )
            .unwrap();
        let uploading = registry
            .activate_modelship_push_export(
                &task.task_id,
                resolving.state_version,
                &export.export_id,
                NOW,
            )
            .unwrap();
        let transfer_id = TransferId::new();
        let bound = registry
            .bind_modelship_push_transfer(
                &task.task_id,
                uploading.state_version,
                &transfer_id,
                None,
                NOW,
            )
            .unwrap();
        let uploaded = registry
            .record_task_progress(
                &task.task_id,
                &TaskProgressUpdate {
                    expected_status: TaskStatus::Uploading,
                    expected_version: bound.state_version,
                    bytes_total: Some(3),
                    bytes_completed: 3,
                    files_total: Some(1),
                    files_completed: 1,
                    current_file: None,
                    speed_bytes_per_second: None,
                    eta_seconds: None,
                    files: vec![TaskFileProgress {
                        manifest: exported.as_manifest_file(),
                        status: FileStatus::Completed,
                        bytes_completed: 3,
                    }],
                    changed_at: NOW.to_owned(),
                },
            )
            .unwrap();
        let requested = registry
            .mark_modelship_push_commit_requested(&task.task_id, uploaded.state_version, NOW)
            .unwrap();
        assert_eq!(requested.status, TaskStatus::Uploading);
        assert_eq!(requested.remote_commit_status.as_deref(), Some("pending"));

        let receive_task_id = TaskId::new();
        let rebound = registry
            .bind_modelship_push_transfer(
                &task.task_id,
                requested.state_version,
                &transfer_id,
                Some(&receive_task_id),
                NOW,
            )
            .unwrap();
        assert_eq!(rebound.remote_commit_status.as_deref(), Some("pending"));
        let committing = registry
            .mark_modelship_push_committing(&task.task_id, rebound.state_version, NOW)
            .unwrap();
        let remote_model_id = ModelId::new();
        let completed = registry
            .reconcile_modelship_push_receipt(
                &task.task_id,
                committing.state_version,
                &TransferReceipt {
                    operation_id: details.operation_id.clone(),
                    receive_task_id: receive_task_id.clone(),
                    model_id: remote_model_id.clone(),
                    content_digest: digest.clone(),
                    committed_at: NOW.to_owned(),
                },
            )
            .unwrap();
        assert_eq!(completed.status, TaskStatus::Completed);
        assert_eq!(completed.remote_task_id, Some(receive_task_id));
        assert_eq!(completed.remote_model_id, Some(remote_model_id));
        assert_eq!(completed.remote_commit_status.as_deref(), Some("completed"));
        assert_eq!(
            registry
                .model(&source.model_id)
                .unwrap()
                .latest_task_id
                .as_ref(),
            Some(&original_latest_task)
        );
        registry
            .release_export(&export.export_id, &details.remote_peer_id, NOW)
            .unwrap();
        registry
            .complete_export_staging_cleanup(&export.export_id, NOW)
            .unwrap();
        for resolve in [false, true] {
            let child = NewTask {
                task_id: TaskId::new(),
                parent_task_id: Some(task.task_id.clone()),
                ..task.clone()
            };
            let mut child_input = input.clone();
            let TaskInput::ModelshipPush(child_details) = &mut child_input else {
                unreachable!()
            };
            child_details.preparation_generation += 1;
            child_details.staging_key = "fresh-child-staging".to_owned();
            registry
                .create_modelship_push_task(&child, &child_input)
                .unwrap();
            let child_record = if resolve {
                transition(
                    &mut registry,
                    &child.task_id,
                    TaskStatus::Queued,
                    0,
                    TaskStatus::Resolving,
                )
            } else {
                registry.task(&child.task_id).unwrap()
            };
            let context = registry
                .modelship_push_reconciliation_context(&child.task_id)
                .unwrap()
                .unwrap();
            assert_eq!(context.transfer_id, transfer_id);
            assert!(context.commit_may_have_been_sent);
            let mut receipt = TransferReceipt {
                operation_id: OperationId::new(),
                receive_task_id: TaskId::new(),
                model_id: ModelId::new(),
                content_digest: digest.clone(),
                committed_at: NOW.to_owned(),
            };
            assert!(
                registry
                    .reconcile_modelship_push_receipt(
                        &child.task_id,
                        child_record.state_version,
                        &receipt
                    )
                    .is_err()
            );
            assert_eq!(registry.task(&child.task_id).unwrap(), child_record);
            receipt.operation_id = details.operation_id.clone();
            let reconciled = registry
                .reconcile_modelship_push_receipt(
                    &child.task_id,
                    child_record.state_version,
                    &receipt,
                )
                .unwrap();
            assert_eq!(reconciled.status, TaskStatus::Completed);
            assert_eq!(
                registry
                    .modelship_push_reconciliation_context(&child.task_id)
                    .unwrap()
                    .unwrap()
                    .transfer_id,
                transfer_id
            );
            assert_eq!(reconciled.bytes_total, Some(3));
            assert_eq!(reconciled.bytes_completed, 3);
            assert_eq!(reconciled.files_completed, 1);
            assert!(
                registry
                    .push_export_for_task(&child.task_id)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                registry.task_files(&child.task_id).unwrap()[0].status,
                FileStatus::Completed
            );
        }
        // An unrelated operation or peer must never inherit the parent's frozen identity.
        for wrong_peer in [false, true] {
            let child = NewTask {
                task_id: TaskId::new(),
                parent_task_id: Some(task.task_id.clone()),
                ..task.clone()
            };
            let mut child_input = input.clone();
            let TaskInput::ModelshipPush(child_details) = &mut child_input else {
                unreachable!()
            };
            child_details.preparation_generation += 1;
            if wrong_peer {
                child_details.remote_peer_id = register_remote_peer(&mut registry, 'c');
            } else {
                child_details.operation_id = OperationId::new();
            }
            registry
                .create_modelship_push_task(&child, &child_input)
                .unwrap();
            assert!(
                registry
                    .modelship_push_reconciliation_context(&child.task_id)
                    .is_err()
            );
            transition(
                &mut registry,
                &child.task_id,
                TaskStatus::Queued,
                0,
                TaskStatus::Canceled,
            );
        }
    }

    #[test]
    fn p27_manifest_is_ordered_replayable_and_creates_receive_once() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let files = vec![
            remote_file(0, "config.json", 2, 'a'),
            remote_file(1, "weights/model.bin", 3, 'b'),
        ];
        let (owner, request, receive, page) = transfer_fixture(&mut registry, 'b', &files);
        registry.create_or_get_transfer(&request).unwrap();

        let appended = registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();
        assert!(!appended.replayed);
        assert!(appended.receive_task_created);
        assert_eq!(
            appended.transfer.lifecycle_state,
            TransferLifecycleState::Active
        );
        let receive_task = appended.transfer.current_receive_task_id.clone().unwrap();

        let replay = registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();
        assert!(replay.replayed);
        assert!(!replay.receive_task_created);
        assert_eq!(replay.transfer.current_receive_task_id, Some(receive_task));

        let mut changed = page;
        changed.page_digest = "0".repeat(64);
        assert!(
            registry
                .append_transfer_manifest_page(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    &changed,
                    &receive,
                    NOW,
                )
                .is_err()
        );
        let offsets = registry
            .transfer_offset_page(&request.transfer_id, None, 1)
            .unwrap();
        assert_eq!(offsets.items.len(), 1);
        assert!(offsets.has_more);
        assert_eq!(offsets.items[0].file_index, 0);
    }

    #[test]
    fn p27_chunk_commit_cancel_and_receipt_replay_preserve_durable_truth() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let files = vec![remote_file(0, "weights.bin", 3, 'a')];
        let (owner, request, receive, page) = transfer_fixture(&mut registry, 'b', &files);
        registry.create_or_get_transfer(&request).unwrap();
        registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();

        let chunk_hash = format!("{:x}", Sha256::digest(b"abc"));
        let acknowledged = registry
            .acknowledge_transfer_chunk(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                0,
                0,
                3,
                &chunk_hash,
                NOW,
            )
            .unwrap();
        assert!(!acknowledged.replayed);
        assert_eq!(acknowledged.file.durable_offset, 3);
        assert!(acknowledged.file.completed);
        let replay = registry
            .acknowledge_transfer_chunk(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                0,
                0,
                3,
                &chunk_hash,
                NOW,
            )
            .unwrap();
        assert!(replay.replayed);
        assert!(
            registry
                .acknowledge_transfer_chunk(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    0,
                    0,
                    3,
                    &"f".repeat(64),
                    NOW,
                )
                .is_err()
        );

        let decided = registry
            .decide_transfer_commit(&request.transfer_id, &owner, &request.bound_session_id, NOW)
            .unwrap();
        assert_eq!(
            decided.lifecycle_state,
            TransferLifecycleState::CommitDecided
        );
        assert_fresh_reclaim_keeps_transfer(&mut registry, &decided);
        assert_eq!(
            registry
                .cancel_transfer(&request.transfer_id, &owner, &request.bound_session_id, NOW,)
                .unwrap()
                .lifecycle_state,
            TransferLifecycleState::CommitDecided
        );

        let receipt = registry
            .complete_transfer_commit(&request.transfer_id, NOW)
            .unwrap();
        let replayed_receipt = registry
            .complete_transfer_commit(&request.transfer_id, "2026-08-20T11:00:00.000Z")
            .unwrap();
        assert_eq!(replayed_receipt, receipt);
        let completed = registry
            .transfer_for_operation(&request.operation_id)
            .unwrap()
            .unwrap();
        assert_eq!(completed.lifecycle_state, TransferLifecycleState::Completed);
        assert_eq!(completed.receipt_model_id, Some(receipt.model_id));
        assert_eq!(completed.receipt_task_id, Some(receipt.receive_task_id));
        assert_eq!(completed.receipt_committed_at.as_deref(), Some(NOW));
        assert_fresh_reclaim_keeps_transfer(&mut registry, &completed);
    }

    #[test]
    fn p36_receive_manifest_rejects_wrong_declared_digest_before_creating_task() {
        for split in [false, true] {
            let directory = TempDir::new().unwrap();
            let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
            let files = vec![
                RemoteManifestFile {
                    sha256: format!("{:x}", Sha256::digest(b"")),
                    ..remote_file(0, "a-empty.bin", 0, 'a')
                },
                RemoteManifestFile {
                    sha256: format!("{:x}", Sha256::digest(b"abc")),
                    ..remote_file(1, "weights.bin", 3, 'a')
                },
            ];
            let (owner, mut request, mut receive, _) = transfer_fixture(&mut registry, 'b', &files);
            let wrong: ContentDigest = "f".repeat(64).parse().unwrap();
            assert_ne!(request.content_digest, wrong);
            request.content_digest = wrong.clone();
            receive.content_digest = wrong.clone();
            registry.create_or_get_transfer(&request).unwrap();
            let pages = if split {
                vec![(&files[..1], false), (&files[1..], true)]
            } else {
                vec![(&files[..], true)]
            };
            for (index, (items, final_page)) in pages.into_iter().enumerate() {
                let mut page = transfer_page(
                    &request.transfer_id,
                    u32::try_from(index).unwrap(),
                    final_page,
                    &files,
                    items,
                );
                page.content_digest = wrong.clone();
                page.page_digest = page_digest(
                    &page.operation_id,
                    page.page_index,
                    page.final_page,
                    page.total_files,
                    page.total_size_bytes,
                    &wrong,
                    &page.items,
                )
                .unwrap();
                let result = registry.append_transfer_manifest_page(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    &page,
                    &receive,
                    NOW,
                );
                if final_page {
                    assert!(
                        result.is_err(),
                        "valid page hash must not hide a false global digest"
                    );
                } else {
                    result.unwrap();
                }
            }
            let stored = registry.transfer(&request.transfer_id).unwrap().unwrap();
            assert_eq!(
                stored.lifecycle_state,
                TransferLifecycleState::AwaitingManifest
            );
            assert_eq!(stored.manifest_pages_received, u64::from(split));
            assert!(stored.current_receive_task_id.is_none());
            assert!(stored.receipt_model_id.is_none());
            let models: u64 = registry
                .connection
                .query_row("SELECT count(*) FROM models", [], |row| row.get(0))
                .unwrap();
            assert_eq!(models, 0);
        }
    }

    #[test]
    fn p36_legacy_frozen_receive_manifest_must_match_digest_at_decide_and_complete() {
        for already_decided in [false, true] {
            let directory = TempDir::new().unwrap();
            let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
            let files = vec![RemoteManifestFile {
                sha256: format!("{:x}", Sha256::digest(b"abc")),
                ..remote_file(0, "weights.bin", 3, 'a')
            }];
            let (owner, request, receive, page) = transfer_fixture(&mut registry, 'b', &files);
            registry.create_or_get_transfer(&request).unwrap();
            let appended = registry
                .append_transfer_manifest_page(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    &page,
                    &receive,
                    NOW,
                )
                .unwrap();
            let task_id = appended.transfer.current_receive_task_id.unwrap();
            registry
                .acknowledge_transfer_chunk(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    0,
                    0,
                    3,
                    &files[0].sha256,
                    NOW,
                )
                .unwrap();
            if already_decided {
                registry
                    .decide_transfer_commit(
                        &request.transfer_id,
                        &owner,
                        &request.bound_session_id,
                        NOW,
                    )
                    .unwrap();
            }
            // Emulate an old frozen record whose valid per-file hashes and offsets
            // describe another equal-size payload, but whose global declaration does not.
            let changed_hash = format!("{:x}", Sha256::digest(b"xyz"));
            registry.connection.execute(
                "UPDATE transfer_files SET sha256 = ?1, last_chunk_sha256 = ?1 WHERE transfer_id = ?2",
                params![changed_hash, request.transfer_id.as_str()],
            ).unwrap();
            registry
                .connection
                .execute(
                    "UPDATE task_files SET checksum_value = ?1 WHERE task_id = ?2",
                    params![changed_hash, task_id.as_str()],
                )
                .unwrap();
            drop(registry);
            let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
            if already_decided {
                assert!(
                    registry
                        .complete_transfer_commit(&request.transfer_id, NOW)
                        .is_err()
                );
            } else {
                assert!(
                    registry
                        .decide_transfer_commit(
                            &request.transfer_id,
                            &owner,
                            &request.bound_session_id,
                            NOW
                        )
                        .is_err()
                );
            }
            let stored = registry.transfer(&request.transfer_id).unwrap().unwrap();
            assert!(stored.receipt_model_id.is_none());
            let model_id = registry.task(&task_id).unwrap().model_id.unwrap();
            assert_ne!(registry.model(&model_id).unwrap().state, ModelState::Ready);
        }
    }

    #[test]
    fn p27_reclaim_allows_only_the_owner_and_fresh_resets_precommit_progress() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let files = vec![remote_file(0, "weights.bin", 6, 'a')];
        let (owner, request, receive, page) = transfer_fixture(&mut registry, 'b', &files);
        registry.create_or_get_transfer(&request).unwrap();
        let appended = registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();
        let first_task = appended.transfer.current_receive_task_id.unwrap();
        registry
            .acknowledge_transfer_chunk(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                0,
                0,
                3,
                &format!("{:x}", Sha256::digest(b"abc")),
                NOW,
            )
            .unwrap();

        let other_owner = register_remote_peer(&mut registry, 'c');
        let next_session = "ses_01ARZ3NDEKTSV4RRFFQ69G5FAW";
        assert!(
            registry
                .reclaim_transfer(&request.transfer_id, &other_owner, next_session, false, NOW,)
                .is_err()
        );
        let rebound = registry
            .reclaim_transfer(&request.transfer_id, &owner, next_session, false, NOW)
            .unwrap();
        assert!(!rebound.reset_staging);
        let rebound = rebound.transfer;
        assert_eq!(rebound.bound_session_id, next_session);
        assert!(
            registry
                .transfer_file_for_upload(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    0,
                )
                .is_err()
        );

        let canceled = registry
            .cancel_transfer(&request.transfer_id, &owner, next_session, NOW)
            .unwrap();
        assert_eq!(canceled.lifecycle_state, TransferLifecycleState::Canceled);
        let resume_session = "ses_01ARZ3NDEKTSV4RRFFQ69G5FAX";
        let resumed = registry
            .reclaim_transfer(&request.transfer_id, &owner, resume_session, false, NOW)
            .unwrap();
        assert!(!resumed.reset_staging);
        let resumed = resumed.transfer;
        assert_eq!(resumed.lifecycle_state, TransferLifecycleState::Active);
        let resumed_task = resumed.current_receive_task_id.unwrap();
        assert_ne!(resumed_task, first_task);
        let resumed_offset = registry
            .transfer_file_for_upload(&request.transfer_id, &owner, resume_session, 0)
            .unwrap()
            .unwrap();
        assert_eq!(resumed_offset.durable_offset, 3);
        assert!(!resumed_offset.completed);
        assert_eq!(
            registry.task(&resumed_task).unwrap().parent_task_id,
            Some(first_task.clone())
        );

        let fresh = registry
            .reclaim_transfer(&request.transfer_id, &owner, resume_session, true, NOW)
            .unwrap();
        assert!(fresh.reset_staging);
        let fresh = fresh.transfer;
        let next_task = fresh.current_receive_task_id.unwrap();
        assert_ne!(next_task, first_task);
        let offset = registry
            .transfer_file_for_upload(&request.transfer_id, &owner, resume_session, 0)
            .unwrap()
            .unwrap();
        assert_eq!(offset.durable_offset, 0);
        assert!(!offset.completed);
        assert_eq!(
            registry.task(&first_task).unwrap().status,
            TaskStatus::Canceled
        );
        assert_eq!(
            registry.task(&next_task).unwrap().parent_task_id,
            Some(resumed_task)
        );
    }

    #[test]
    fn p27_receive_progress_is_strictly_ordered_and_repairable() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let files = vec![
            remote_file(0, "config.json", 3, 'a'),
            remote_file(1, "weights.bin", 6, 'b'),
        ];
        let (owner, request, receive, page) = transfer_fixture(&mut registry, 'b', &files);
        registry.create_or_get_transfer(&request).unwrap();
        let appended = registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                &page,
                &receive,
                NOW,
            )
            .unwrap();
        let receive_task = appended.transfer.current_receive_task_id.unwrap();
        let first_hash = format!("{:x}", Sha256::digest(b"abc"));
        let second_hash = format!("{:x}", Sha256::digest(b"def"));

        assert!(
            registry
                .transfer_file_for_upload(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    1,
                )
                .is_err()
        );
        assert!(
            registry
                .acknowledge_transfer_chunk(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    1,
                    0,
                    3,
                    &second_hash,
                    NOW,
                )
                .is_err()
        );
        registry
            .acknowledge_transfer_chunk(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                0,
                0,
                3,
                &first_hash,
                NOW,
            )
            .unwrap();
        registry
            .acknowledge_transfer_chunk(
                &request.transfer_id,
                &owner,
                &request.bound_session_id,
                1,
                0,
                3,
                &second_hash,
                NOW,
            )
            .unwrap();

        registry
            .reset_transfer_progress_from(&request.transfer_id, 1, NOW)
            .unwrap();

        let offsets = registry
            .transfer_offset_page(&request.transfer_id, None, 2)
            .unwrap();
        assert_eq!(offsets.items[0].durable_offset, 3);
        assert!(offsets.items[0].completed);
        assert_eq!(offsets.items[1].durable_offset, 0);
        assert!(!offsets.items[1].completed);
        let task = registry.task(&receive_task).unwrap();
        assert_eq!(task.bytes_completed, 3);
        assert_eq!(task.files_completed, 1);
        assert_eq!(task.status, TaskStatus::Receiving);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p27_1_and_1000_file_transfer_offsets_and_receive_indexes_stay_bounded() {
        for file_count in [1_u64, 1_000] {
            let directory = TempDir::new().unwrap();
            let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
            let owner = register_remote_peer(&mut registry, 'b');
            let (request, receive) =
                generated_transfer_fixture(&owner, file_count, 1, &format!("Scale-{file_count}"));
            let baseline_rss = process_rss_kib();
            let started = std::time::Instant::now();
            registry.create_or_get_transfer(&request).unwrap();
            let page_count =
                append_generated_transfer_manifest(&mut registry, &owner, &request, &receive, 1);
            let append_elapsed = started.elapsed();
            let transfer = registry
                .transfer_for_operation(&request.operation_id)
                .unwrap()
                .unwrap();
            let task_id = transfer.current_receive_task_id.unwrap();

            let offsets_started = std::time::Instant::now();
            let mut after = None;
            let mut offset_count = 0_u64;
            let mut offset_pages = 0_u32;
            loop {
                let page = registry
                    .transfer_offset_page(&request.transfer_id, after, MAX_REMOTE_PAGE_ITEMS)
                    .unwrap();
                assert!(!page.items.is_empty());
                for item in &page.items {
                    assert_eq!(item.file_index, offset_count);
                    assert_eq!(item.durable_offset, 0);
                    offset_count += 1;
                }
                offset_pages += 1;
                after = page.items.last().map(|item| item.file_index);
                if !page.has_more {
                    break;
                }
            }
            let offsets_elapsed = offsets_started.elapsed();
            assert_eq!(offset_count, file_count);
            assert_eq!(offset_pages, page_count);

            let task_index_started = std::time::Instant::now();
            let mut after_path = None;
            let mut task_file_count = 0_u64;
            let mut task_pages = 0_u32;
            loop {
                let page = registry
                    .task_file_page(&task_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)
                    .unwrap();
                assert!(!page.items.is_empty());
                task_file_count += u64::try_from(page.items.len()).unwrap();
                after_path = page
                    .items
                    .last()
                    .map(|item| item.manifest.relative_path.clone());
                task_pages += 1;
                if !page.has_more {
                    break;
                }
            }
            let task_index_elapsed = task_index_started.elapsed();
            assert_eq!(task_file_count, file_count);
            assert_eq!(task_pages, page_count);
            assert_eq!(
                registry.task(&task_id).unwrap().status,
                TaskStatus::Receiving
            );
            let peak_rss = process_rss_kib();
            if let (Some(baseline), Some(peak)) = (baseline_rss, peak_rss) {
                let growth = peak.saturating_sub(baseline);
                assert!(
                    growth <= 64 * 1024,
                    "{file_count}-file receive flow grew RSS by {growth} KiB"
                );
                eprintln!(
                    "P27_RECEIVE_RESOURCE files={file_count} pages={page_count} rss_baseline_kib={baseline} rss_peak_kib={peak} append_ms={} offsets_ms={} task_index_ms={} total_ms={}",
                    append_elapsed.as_millis(),
                    offsets_elapsed.as_millis(),
                    task_index_elapsed.as_millis(),
                    started.elapsed().as_millis(),
                );
            }
        }
    }

    #[test]
    #[ignore = "executed once by the fixed resource-rust QA gate"]
    #[allow(clippy::too_many_lines)]
    fn p27_100000_file_transfer_and_receive_indexes_stay_bounded() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry.db")).unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        let baseline_rss = process_rss_kib();
        let started = std::time::Instant::now();
        let (request, receive) =
            generated_transfer_fixture(&owner, MAX_REMOTE_FILES, 1, "Scale-100000");
        let digest_elapsed = started.elapsed();
        registry.create_or_get_transfer(&request).unwrap();
        let append_started = std::time::Instant::now();
        let page_count =
            append_generated_transfer_manifest(&mut registry, &owner, &request, &receive, 1);
        let append_elapsed = append_started.elapsed();
        assert_eq!(page_count, 391);
        let transfer = registry
            .transfer_for_operation(&request.operation_id)
            .unwrap()
            .unwrap();
        let task_id = transfer.current_receive_task_id.unwrap();
        let after_append_rss = process_rss_kib();

        let offsets_started = std::time::Instant::now();
        let mut after = None;
        let mut offset_count = 0_u64;
        let mut offset_pages = 0_u32;
        loop {
            let page = registry
                .transfer_offset_page(&request.transfer_id, after, MAX_REMOTE_PAGE_ITEMS)
                .unwrap();
            assert!(!page.items.is_empty());
            for item in &page.items {
                assert_eq!(item.file_index, offset_count);
                offset_count += 1;
            }
            offset_pages += 1;
            after = page.items.last().map(|item| item.file_index);
            if !page.has_more {
                break;
            }
        }
        let offsets_elapsed = offsets_started.elapsed();
        assert_eq!(offset_count, MAX_REMOTE_FILES);
        assert_eq!(offset_pages, page_count);

        let task_index_started = std::time::Instant::now();
        let mut after_path = None;
        let mut task_file_count = 0_u64;
        let mut task_pages = 0_u32;
        loop {
            let page = registry
                .task_file_page(&task_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)
                .unwrap();
            assert!(!page.items.is_empty());
            task_file_count += u64::try_from(page.items.len()).unwrap();
            after_path = page
                .items
                .last()
                .map(|item| item.manifest.relative_path.clone());
            task_pages += 1;
            if !page.has_more {
                break;
            }
        }
        let task_index_elapsed = task_index_started.elapsed();
        assert_eq!(task_file_count, MAX_REMOTE_FILES);
        assert_eq!(task_pages, page_count);
        let overall_elapsed = started.elapsed();
        assert!(overall_elapsed < Duration::from_secs(120));
        assert!(append_elapsed < Duration::from_secs(90));
        assert!(offsets_elapsed < Duration::from_secs(30));
        assert!(task_index_elapsed < Duration::from_secs(30));
        let peak_rss = process_rss_kib();
        if let (Some(baseline), Some(after_append), Some(peak)) =
            (baseline_rss, after_append_rss, peak_rss)
        {
            let growth = peak.saturating_sub(baseline);
            assert!(
                growth <= 256 * 1024,
                "100000-file receive flow grew RSS by {growth} KiB"
            );
            eprintln!(
                "P27_RECEIVE_RESOURCE files=100000 pages={page_count} rss_baseline_kib={baseline} rss_after_append_kib={after_append} rss_peak_kib={peak} digest_ms={} append_ms={} offsets_ms={} task_index_ms={} total_ms={}",
                digest_elapsed.as_millis(),
                append_elapsed.as_millis(),
                offsets_elapsed.as_millis(),
                task_index_elapsed.as_millis(),
                overall_elapsed.as_millis(),
            );
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn p27_completed_receipts_remain_indexed_and_do_not_impose_a_count_quota() {
        const RECEIPT_COUNT: usize = 2_000;

        let directory = TempDir::new().unwrap();
        let database = directory.path().join("registry.db");
        let mut registry = Registry::open(&database).unwrap();
        let owner = register_remote_peer(&mut registry, 'b');
        registry
            .connection
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let baseline_bytes = fs::metadata(&database).unwrap().len();
        let mut operations = Vec::with_capacity(RECEIPT_COUNT);
        let create_started = std::time::Instant::now();
        for index in 0..RECEIPT_COUNT {
            let (request, receive) =
                generated_transfer_fixture(&owner, 1, 0, &format!("Receipt-{index:06}"));
            registry.create_or_get_transfer(&request).unwrap();
            append_generated_transfer_manifest(&mut registry, &owner, &request, &receive, 0);
            registry
                .decide_transfer_commit(
                    &request.transfer_id,
                    &owner,
                    &request.bound_session_id,
                    NOW,
                )
                .unwrap();
            registry
                .complete_transfer_commit(&request.transfer_id, NOW)
                .unwrap();
            operations.push(request.operation_id);
        }
        let create_elapsed = create_started.elapsed();

        let lookup_started = std::time::Instant::now();
        for operation_id in &operations {
            let transfer = registry
                .transfer_for_operation(operation_id)
                .unwrap()
                .unwrap();
            assert_eq!(transfer.lifecycle_state, TransferLifecycleState::Completed);
            assert!(transfer.receipt_model_id.is_some());
            assert!(transfer.receipt_task_id.is_some());
        }
        let lookup_elapsed = lookup_started.elapsed();
        assert!(lookup_elapsed < Duration::from_secs(10));

        let plan = registry
            .connection
            .query_row(
                "EXPLAIN QUERY PLAN SELECT * FROM transfer_sessions WHERE operation_id = ?1",
                [operations[RECEIPT_COUNT / 2].as_str()],
                |row| row.get::<_, String>(3),
            )
            .unwrap();
        assert!(
            plan.contains("SEARCH transfer_sessions") && plan.contains("operation_id"),
            "operation lookup did not use its index: {plan}"
        );

        let pagination_started = std::time::Instant::now();
        let mut after = String::new();
        let mut receipt_count = 0_usize;
        let mut page_count = 0_usize;
        loop {
            let mut statement = registry
                .connection
                .prepare(
                    "SELECT transfer_id FROM transfer_sessions
                     WHERE lifecycle_state = 'completed' AND transfer_id > ?1
                     ORDER BY transfer_id ASC LIMIT 256",
                )
                .unwrap();
            let items = statement
                .query_map([after.as_str()], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            if items.is_empty() {
                break;
            }
            receipt_count += items.len();
            page_count += 1;
            after = items.last().unwrap().clone();
        }
        let pagination_elapsed = pagination_started.elapsed();
        assert_eq!(receipt_count, RECEIPT_COUNT);
        assert_eq!(page_count, RECEIPT_COUNT.div_ceil(256));
        assert!(pagination_elapsed < Duration::from_secs(5));

        let (next, _) = generated_transfer_fixture(&owner, 1, 0, "Receipt-Next");
        assert!(registry.create_or_get_transfer(&next).unwrap().1);
        assert_eq!(
            registry.transfer_reserved_metadata_bytes().unwrap(),
            next.reserved_metadata_bytes
        );
        registry
            .connection
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let final_bytes = fs::metadata(&database).unwrap().len();
        let growth = final_bytes.saturating_sub(baseline_bytes);
        assert!(growth <= 128 * 1024 * 1024);
        eprintln!(
            "P27_RECEIPTS completed={RECEIPT_COUNT} pages={page_count} registry_growth_bytes={growth} create_ms={} lookup_ms={} pagination_ms={}",
            create_elapsed.as_millis(),
            lookup_elapsed.as_millis(),
            pagination_elapsed.as_millis(),
        );
    }
}
