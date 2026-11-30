use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::future::Future as _;
use std::io::{self, Read, Seek as _, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::extract::{Extension, Path as AxumPath, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};
use base64::Engine as _;
use ed25519_dalek::{Signature, Signer as _, SigningKey, Verifier as _, VerifyingKey};
use http_body_util::{BodyExt as _, Full};
use hyper::body::{Bytes, Frame, SizeHint};
use hyper::client::conn::http1 as client_http1;
use hyper::server::conn::http1;
use hyper::{Method, Request as HyperRequest};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use modelship_core::v1::config::ConfigStore;
use modelship_core::v1::contract::{
    CliError, EndpointTrustMode, LoginResultData, LoginResultEnvelope, LoginResultKind,
    LogoutItemResult, LogoutResultData, LogoutResultEnvelope, LogoutResultItem, LogoutResultKind,
    ModelAvailability, ModelListData, ModelListEnvelope, ModelListItem, ModelListKind,
    ModelListSchemaVersion, OutputDocument, OutputModelState, OutputScope, Progress, RemoteAction,
    RemoteActionData, RemoteActionEnvelope, RemoteActionKind, RemoteEndpoint, RemoteInfoEnvelope,
    RemoteInfoKind, RemoteListData, RemoteListEnvelope, RemoteListKind, RemoteOrigin, RemotePeer,
    RemoteSessionState, SchemaVersion, ServerAction, ServerActionData, ServerActionEnvelope,
    ServerActionKind, ServerRevocationState, ServerRuntimeState, ServerStatusData,
    ServerStatusEnvelope, ServerStatusKind, TlsMode,
};
use modelship_core::v1::domain::{
    CanonicalPath, ContentDigest, ErrorCode, ExportId, LocalModelName, ModelId, ModelSource,
    NodeId, OperationId, Ownership, TaskId, TaskStatus, TransferId,
};
use modelship_core::v1::ipc::{
    AuthLoginParams, AuthLogoutParams, IpcResult, PageParams, PeerAliasParams, PeerSetUrlParams,
    PeerShowParams, RemoteQueryParams, RequestId, SecretResult, ServerKeyRotateParams,
    ServerStartParams,
};
use modelship_core::v1::registry::{
    ClientRevocationState, ClientSessionRecord, CreateExport, CreateTransfer, ExportRecord,
    ExportState, ModelshipReceiveInput, Registry, RegistryError, RemoteCatalogFilter,
    RemoteEndpointRecord, RemoteIdentityRecord, RemotePeerRecord, ServerSessionAuthorization,
    ServerSessionRecord, ServerSessionRevokeResult, ServerSettingsRecord, TaskInput,
    TransferLifecycleState, TransferReceipt, TransferRecord, remote_catalog_model_name,
};
use modelship_core::v1::remote_manifest::{
    MAX_REMOTE_FILES, MAX_REMOTE_PAGE_ITEMS, RemoteManifestPage,
};
use modelship_core::v1::request::local_model_name;
use rcgen::generate_simple_self_signed;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use rustls_pki_types::pem::PemObject as _;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::io::{AsyncRead, AsyncReadExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, timeout};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use ulid::Ulid;
use url::{Host, Url};
use x509_parser::parse_x509_certificate;

use crate::{v1_commit, v1_export, v1_receive};

const IDENTITY_KEY_REF: &str = "remote/identity.key";
const BOOTSTRAP_KEY_REF: &str = "remote/server-key";
const BOOTSTRAP_KEY_ROTATION_REF: &str = "remote/server-key.rotation";
const REMOTE_DIRECTORY: &str = "remote";
const TLS_DIRECTORY: &str = "remote/tls";
const CREDENTIAL_DIRECTORY: &str = "remote/credentials";
const STAGING_BYTES_LIMIT: u64 = 4 * 1024 * 1024 * 1024 * 1024;
const CONNECTION_LIMIT: usize = 64;
const TLS_HANDSHAKE_LIMIT: usize = 8;
const CONTROL_REQUEST_LIMIT: usize = 16;
const RESERVED_CONTROL_REQUEST_LIMIT: usize = 4;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const CONTROL_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONTROL_JSON_LIMIT: usize = 1024 * 1024;
const INFO_PROOF_TTL_SECONDS: i64 = 60;
const AUTH_CHALLENGE_TTL_SECONDS: i64 = 60;
const AUTH_SESSION_TTL_DAYS: i64 = 30;
const AUTH_CHALLENGE_LIMIT: usize = 100;
const AUTH_PER_IP_LIMIT: usize = 10;
const AUTH_GLOBAL_LIMIT: usize = 100;
const AUTH_RATE_WINDOW: Duration = Duration::from_secs(60);
const EXPORT_STREAM_LIMIT: usize = 2;
const DOWNLOAD_STREAM_LIMIT: usize = 2;
const UPLOAD_STREAM_LIMIT: usize = 2;
const RECEIVE_STREAM_LIMIT: usize = 2;
const EXPORT_JOB_LIMIT: usize = 2;
const EXPORT_JOB_QUEUE_LIMIT: usize = 128;
const HASH_JOB_LIMIT: usize = 2;
const EXPORT_LEASE_HOURS: i64 = 24;
const TRANSFER_OPERATION_BYTES_LIMIT: u64 = 1024 * 1024 * 1024 * 1024;
const TRANSFER_METADATA_BASE_BYTES: u64 = 1024 * 1024;
const TRANSFER_METADATA_PER_FILE_BYTES: u64 = 1024;
const TRANSFER_METADATA_PER_PAGE_BYTES: u64 = 4096;
const TRANSFER_METADATA_MAX_BYTES: u64 = 128 * 1024 * 1024;
const STREAM_BUFFER_SIZE: usize = 256 * 1024;
const STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_CERTIFICATE_BYTES: u64 = 1024 * 1024;
const MAX_PRIVATE_KEY_BYTES: u64 = 1024 * 1024;
const BOOTSTRAP_KEY_BYTES: usize = 32;

pub struct RemoteServer {
    home: PathBuf,
    runtime: Mutex<RemoteRuntime>,
    identity_initialization: Mutex<()>,
    auth_epoch: Arc<Mutex<()>>,
    download_slots: Arc<Semaphore>,
    download_peer_slots: Mutex<BTreeMap<NodeId, Weak<Semaphore>>>,
    upload_slots: Arc<Semaphore>,
    upload_peer_slots: Mutex<BTreeMap<NodeId, Weak<Semaphore>>>,
    export_job_slots: Arc<Semaphore>,
    export_queue_slots: Arc<Semaphore>,
    hash_job_slots: Arc<Semaphore>,
    managed_object_locks: Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
    staging_locks: Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
    changed: Arc<tokio::sync::Notify>,
}

pub(crate) struct LocalExportPermits {
    _job: OwnedSemaphorePermit,
    pub(crate) hash: hash_pool::HashJobPermit,
}

struct RemoteRuntime {
    phase: RuntimePhase,
    running: Option<RunningListener>,
    last_error: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RuntimePhase {
    Stopped,
    Starting,
    Running,
    Stopping,
    Failed,
}

struct RunningListener {
    settings: ServerSettingsRecord,
    shutdown: watch::Sender<bool>,
    lease_cancel: watch::Sender<bool>,
    lease_owner: Option<RequestId>,
    key_generation: Arc<AtomicU64>,
    export_cancel: Arc<AtomicBool>,
    active_export_streams: Arc<ActiveExportStreams>,
    receive_cancel: Arc<AtomicBool>,
    active_receive_streams: Arc<ActiveExportStreams>,
    task: JoinHandle<()>,
}

struct PreparedIdentity {
    record: RemoteIdentityRecord,
    signing_key: SigningKey,
    public_key: [u8; 32],
}

struct TlsMaterial {
    mode: TlsMode,
    cert_ref: String,
    key_ref: String,
    spki: [u8; 32],
    spki_hex: String,
    config: Arc<ServerConfig>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BootstrapKeyRotationJournal {
    format_version: u8,
    previous_generation: u64,
    next_generation: u64,
    previous_key: String,
    next_key_sha256: String,
}

struct HttpState {
    home: PathBuf,
    registry: Arc<Mutex<Registry>>,
    node_id: NodeId,
    public_key: [u8; 32],
    public_key_hex: String,
    signing_key: SigningKey,
    tls_spki: [u8; 32],
    tls_spki_hex: String,
    key_generation: Arc<AtomicU64>,
    control_slots: Arc<Semaphore>,
    reserved_control_slots: Arc<Semaphore>,
    export_stream_slots: Arc<Semaphore>,
    export_peer_slots: Mutex<BTreeMap<NodeId, Weak<Semaphore>>>,
    receive_stream_slots: Arc<Semaphore>,
    receive_peer_slots: Mutex<BTreeMap<NodeId, Weak<Semaphore>>>,
    export_job_slots: Arc<Semaphore>,
    export_queue_slots: Arc<Semaphore>,
    hash_job_slots: Arc<Semaphore>,
    preparing_exports: Mutex<BTreeMap<ExportId, Arc<ExportPreparation>>>,
    closing_exports: Mutex<BTreeMap<ExportId, Arc<ExportClose>>>,
    export_cancel: Arc<AtomicBool>,
    active_export_streams: Arc<ActiveExportStreams>,
    receive_cancel: Arc<AtomicBool>,
    active_receive_streams: Arc<ActiveExportStreams>,
    operation_locks: Mutex<BTreeMap<OperationId, Weak<Mutex<()>>>>,
    committing_transfers: Mutex<BTreeSet<TransferId>>,
    managed_object_locks: Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
    staging_locks: Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
    changed: Arc<tokio::sync::Notify>,
    auth_epoch: Arc<Mutex<()>>,
    challenges: Mutex<ChallengeCache>,
    auth_rate: Mutex<AuthRateState>,
}

struct ExportPreparation {
    canceled: Arc<AtomicBool>,
    cancel_signal: watch::Sender<bool>,
    finished: watch::Sender<bool>,
}

struct ExportClose {
    result: watch::Sender<Option<Result<(), ExportCloseFailure>>>,
}

#[derive(Clone)]
struct ExportCloseFailure {
    code: ErrorCode,
    message: String,
}

impl ExportPreparation {
    fn new() -> Self {
        let (cancel_signal, _) = watch::channel(false);
        let (finished, _) = watch::channel(false);
        Self {
            canceled: Arc::new(AtomicBool::new(false)),
            cancel_signal,
            finished,
        }
    }

    fn cancel(&self) {
        self.canceled.store(true, Ordering::Release);
        self.cancel_signal.send_replace(true);
    }
}

impl ExportClose {
    fn new() -> Self {
        let (result, _) = watch::channel(None);
        Self { result }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InfoResponse {
    api_version: String,
    capabilities: Vec<String>,
    node_id: NodeId,
    node_public_key: String,
    tls_spki_sha256: String,
    key_generation: u64,
    expires_at: String,
    nonce: String,
    proof: String,
}

#[derive(Debug, Clone)]
struct ChallengeRecord {
    client_node_id: NodeId,
    client_public_key: [u8; 32],
    nonce: [u8; 32],
    key_generation: u64,
    expires_at: OffsetDateTime,
    used: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChallengeRequest {
    client_node_id: NodeId,
    client_public_key: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChallengeResponse {
    api_version: String,
    challenge_id: String,
    nonce: String,
    key_generation: u64,
    expires_at: String,
    server_node_id: NodeId,
    tls_spki_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRequest {
    challenge_id: String,
    bootstrap_key: String,
    client_node_id: NodeId,
    client_public_key: String,
    client_proof: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionResponse {
    api_version: String,
    session_id: String,
    access_token: String,
    revoke_token: String,
    expires_at: String,
    key_generation: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RevokeRequest {
    session_id: String,
    revoke_token: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeResponse {
    api_version: String,
    session_id: String,
    result: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogModel {
    model_id: modelship_core::v1::domain::ModelId,
    name: String,
    content_digest: String,
    resolved_revision: String,
    size_bytes: u64,
    file_count: u64,
    origin: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogPage {
    api_version: String,
    items: Vec<CatalogModel>,
    next_cursor: Option<String>,
    set_digest: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ResolveRequest {
    query: Option<String>,
    model_id: Option<modelship_core::v1::domain::ModelId>,
    content_digest: Option<String>,
    cursor: Option<String>,
    limit: u16,
    expected_set_digest: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CreateExportRequest {
    idempotency_key: String,
    model_id: ModelId,
    expected_content_digest: Option<ContentDigest>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExportProgressResponse {
    pub bytes_total: Option<u64>,
    pub bytes_completed: u64,
    pub files_total: Option<u64>,
    pub files_completed: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExportStatusResponse {
    pub api_version: String,
    pub export_id: ExportId,
    pub state: ExportState,
    pub model_id: ModelId,
    pub content_digest: Option<ContentDigest>,
    pub file_count: Option<u64>,
    pub size_bytes: Option<u64>,
    pub progress: ExportProgressResponse,
    pub expires_at: String,
    pub error: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateTransferRequest {
    pub operation_id: OperationId,
    pub idempotency_key: String,
    pub name: String,
    pub content_digest: ContentDigest,
    pub total_files: u64,
    pub total_size_bytes: u64,
    pub origin: Option<RemoteOrigin>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransferReceiptResponse {
    pub operation_id: OperationId,
    pub receive_task_id: TaskId,
    pub model_id: ModelId,
    pub content_digest: ContentDigest,
    pub committed_at: String,
}

impl From<TransferReceipt> for TransferReceiptResponse {
    fn from(receipt: TransferReceipt) -> Self {
        Self {
            operation_id: receipt.operation_id,
            receive_task_id: receipt.receive_task_id,
            model_id: receipt.model_id,
            content_digest: receipt.content_digest,
            committed_at: receipt.committed_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransferOffsetResponse {
    pub file_index: u64,
    pub durable_offset: u64,
    pub completed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransferStatusResponse {
    pub api_version: String,
    pub transfer_id: TransferId,
    pub operation_id: OperationId,
    pub state: String,
    pub receive_task_id: Option<TaskId>,
    pub durable_offsets: Vec<TransferOffsetResponse>,
    pub next_cursor: Option<String>,
    pub receipt: Option<TransferReceiptResponse>,
    pub expires_at: String,
    pub error: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChunkAckResponse {
    pub api_version: String,
    pub transfer_id: TransferId,
    pub file_index: u64,
    pub durable_offset: u64,
    pub completed: bool,
    pub replayed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReclaimTransferRequest {
    fresh: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ModelshipPullTarget {
    pub remote_peer_id: NodeId,
    pub remote_model_id: ModelId,
    pub name: LocalModelName,
    pub content_digest: ContentDigest,
    pub source_endpoint: String,
    pub source_ip: String,
    pub remote_origin: Option<RemoteOrigin>,
}

struct ExportFileBody {
    reader: Option<File>,
    pending_read: Option<JoinHandle<ExportReadResult>>,
    remaining: u64,
    buffer: Vec<u8>,
    global_permit: Arc<OwnedSemaphorePermit>,
    peer_permit: Arc<OwnedSemaphorePermit>,
    cancellation: ExportStreamRegistration,
}

struct ExportReadResult {
    reader: File,
    buffer: Vec<u8>,
    result: io::Result<usize>,
    _permits: (Arc<OwnedSemaphorePermit>, Arc<OwnedSemaphorePermit>),
    lifetime: ExportStreamRegistration,
}

impl ExportReadResult {
    fn read(mut self) -> Self {
        let midway = self.reader.stream_position().unwrap_or(0) > 0;
        test_export_read_gate(&self.lifetime, midway);
        self.result = self.reader.read(&mut self.buffer);
        self
    }
}

#[derive(Clone)]
struct ConnectionAbort(Arc<export_connection::ExportConnection>);

#[derive(Default)]
struct ActiveExportStreams {
    next_id: AtomicU64,
    streams: StdMutex<BTreeMap<String, BTreeMap<u64, Weak<ExportStreamCancellation>>>>,
}

struct ExportStreamCancellation {
    canceled: AtomicBool,
    waker: StdMutex<Option<Waker>>,
    export_id: Option<ExportId>,
    connection: Option<Weak<export_connection::ExportConnection>>,
    finished: watch::Sender<bool>,
}

#[derive(Clone)]
struct ExportStreamRegistration {
    cancellation: Arc<ExportStreamCancellation>,
    _lease: Arc<ExportStreamLease>,
}

struct ExportStreamLease {
    session_id: String,
    stream_id: u64,
    cancellation: Arc<ExportStreamCancellation>,
    active: Arc<ActiveExportStreams>,
}

impl ActiveExportStreams {
    fn register(self: &Arc<Self>, session_id: &str) -> ExportStreamRegistration {
        self.register_export(session_id, None, None)
    }

    fn register_export(
        self: &Arc<Self>,
        session_id: &str,
        export_id: Option<ExportId>,
        connection: Option<ConnectionAbort>,
    ) -> ExportStreamRegistration {
        let stream_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (finished, _) = watch::channel(false);
        let cancellation = Arc::new(ExportStreamCancellation {
            canceled: AtomicBool::new(false),
            waker: StdMutex::new(None),
            export_id,
            connection: connection.map(|connection| Arc::downgrade(&connection.0)),
            finished,
        });
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(session_id.to_owned())
            .or_default()
            .insert(stream_id, Arc::downgrade(&cancellation));
        ExportStreamRegistration {
            cancellation: Arc::clone(&cancellation),
            _lease: Arc::new(ExportStreamLease {
                session_id: session_id.to_owned(),
                stream_id,
                cancellation,
                active: Arc::clone(self),
            }),
        }
    }

    fn matching(
        &self,
        matches: impl Fn(&str, &ExportStreamCancellation) -> bool,
    ) -> Vec<Arc<ExportStreamCancellation>> {
        let streams = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        streams
            .iter()
            .flat_map(|(session, streams)| {
                streams
                    .values()
                    .filter_map(Weak::upgrade)
                    .filter(|stream| matches(session, stream))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn cancel_session(&self, session_id: &str) {
        for stream in self.matching(|session, _| session == session_id) {
            stream.cancel();
        }
    }

    fn cancel_all(&self) {
        for stream in self.matching(|_, _| true) {
            stream.cancel();
        }
    }

    async fn cancel_export_and_wait(&self, export_id: &ExportId) {
        let streams = self.matching(|_, stream| stream.export_id.as_ref() == Some(export_id));
        for stream in &streams {
            stream.cancel();
        }
        for stream in streams {
            let mut finished = stream.finished.subscribe();
            if !*finished.borrow() {
                let _ = finished.changed().await;
            }
        }
    }

    fn remove(&self, session_id: &str, stream_id: u64) {
        let mut streams = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let remove_session = streams.get_mut(session_id).is_some_and(|session| {
            session.remove(&stream_id);
            session.is_empty()
        });
        if remove_session {
            streams.remove(session_id);
        }
    }
}

impl ExportStreamCancellation {
    fn cancel(&self) {
        self.canceled.store(true, Ordering::Release);
        if let Some(connection) = self.connection.as_ref().and_then(Weak::upgrade) {
            connection.cancel();
        }
        if let (Some(export_id), Some(root)) = (
            &self.export_id,
            std::env::var_os("MODELSHIP_V1_TEST_EXPORT_STREAM_DIR"),
        ) {
            let _ = fs::write(
                PathBuf::from(root).join(format!("{export_id}.canceled")),
                "canceled",
            );
        }
        if let Some(waker) = self
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            waker.wake();
        }
    }

    fn poll_canceled(&self, context: &Context<'_>) -> bool {
        if self.canceled.load(Ordering::Acquire) {
            return true;
        }
        let mut waker = self
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if waker
            .as_ref()
            .is_none_or(|registered| !registered.will_wake(context.waker()))
        {
            *waker = Some(context.waker().clone());
        }
        if self.canceled.load(Ordering::Acquire) {
            waker.take();
            return true;
        }
        false
    }

    fn clear_waker(&self) {
        self.waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }
}

impl ExportStreamRegistration {
    fn poll_canceled(&self, context: &Context<'_>) -> bool {
        self.cancellation.poll_canceled(context)
    }

    fn clear_waker(&self) {
        self.cancellation.clear_waker();
    }

    async fn canceled(&self) {
        std::future::poll_fn(|context| {
            if self.poll_canceled(context) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

impl Drop for ExportStreamLease {
    fn drop(&mut self) {
        self.active.remove(&self.session_id, self.stream_id);
        self.cancellation.finished.send_replace(true);
    }
}

fn test_export_read_gate(registration: &ExportStreamRegistration, midway: bool) {
    let Some(root) = std::env::var_os("MODELSHIP_V1_TEST_EXPORT_STREAM_DIR").map(PathBuf::from)
    else {
        return;
    };
    let Some(export_id) = registration.cancellation.export_id.as_ref() else {
        return;
    };
    if !midway || !root.join("hold-read").is_file() {
        return;
    }
    let _ = fs::write(root.join(format!("{export_id}.read.entered")), "entered");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !root.join(format!("{export_id}.read.release")).is_file()
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[derive(Debug, Clone)]
struct RemoteDownloadResponse {
    status: StatusCode,
    headers: HeaderMap,
}

impl ExportFileBody {
    fn start_read(&mut self, frame_size: usize) {
        let reader = self
            .reader
            .take()
            .expect("export reader is available when no read is pending");
        let mut buffer = std::mem::take(&mut self.buffer);
        buffer.resize(frame_size, 0);
        let work = ExportReadResult {
            reader,
            buffer,
            result: Ok(0),
            _permits: (
                Arc::clone(&self.global_permit),
                Arc::clone(&self.peer_permit),
            ),
            lifetime: self.cancellation.clone(),
        };
        // Capture one owner so cancellation drops the fd and permits before signaling exit.
        self.pending_read = Some(tokio::task::spawn_blocking(move || work.read()));
    }
}

impl Drop for ExportFileBody {
    fn drop(&mut self) {
        if let Some(read) = &self.pending_read {
            // Queued reads can stop immediately; running reads retain their fd and permits.
            read.abort();
        }
    }
}

impl hyper::body::Body for ExportFileBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.cancellation.poll_canceled(context) {
            if let Some(read) = &this.pending_read {
                read.abort();
            }
            this.remaining = 0;
            return Poll::Ready(Some(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "the authenticated export stream was revoked",
            ))));
        }
        if this.remaining == 0 {
            this.cancellation.clear_waker();
            return Poll::Ready(None);
        }
        let frame_size = usize::try_from(this.remaining.min(STREAM_BUFFER_SIZE as u64))
            .expect("stream frame limit fits usize");
        if this.pending_read.is_none() {
            this.start_read(frame_size);
        }
        let pending = this
            .pending_read
            .as_mut()
            .expect("export read was just started");
        match Pin::new(pending).poll(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => {
                this.pending_read = None;
                this.cancellation.clear_waker();
                Poll::Ready(Some(Err(io::Error::other(format!(
                    "export read worker stopped: {error}"
                )))))
            }
            Poll::Ready(Ok(output)) => {
                this.pending_read = None;
                this.reader = Some(output.reader);
                this.buffer = output.buffer;
                this.cancellation.clear_waker();
                match output.result {
                    Err(error) => Poll::Ready(Some(Err(error))),
                    Ok(0) => Poll::Ready(Some(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "immutable export file was truncated",
                    )))),
                    Ok(count) => {
                        this.remaining = this
                            .remaining
                            .saturating_sub(u64::try_from(count).expect("frame length fits u64"));
                        Poll::Ready(Some(Ok(Frame::data(Bytes::copy_from_slice(
                            &this.buffer[..count],
                        )))))
                    }
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogCursor {
    last_model_id: modelship_core::v1::domain::ModelId,
    set_digest: String,
    filter_digest: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteCatalogPageCursor {
    peer_node_id: NodeId,
    peer_catalog_generation: u64,
    remote_cursor: String,
    set_digest: String,
    filter_digest: String,
}

#[derive(Debug, Default)]
struct ChallengeCache {
    records: BTreeMap<String, ChallengeRecord>,
}

#[derive(Debug, Default)]
struct AuthRateState {
    global: VecDeque<Instant>,
    per_ip: BTreeMap<IpAddr, VecDeque<Instant>>,
}

#[derive(Debug, Clone)]
struct NormalizedEndpoint {
    url: String,
    host: String,
    port: u16,
}

#[derive(Debug, Clone)]
enum ClientTrust {
    Discover,
    PublicPki,
    PrivateCa(PathBuf),
    PinnedSpki([u8; 32]),
    Probe,
}

#[derive(Debug, Clone)]
struct VerifiedEndpoint {
    endpoint: NormalizedEndpoint,
    observed_ip: IpAddr,
    tls_spki: [u8; 32],
    trust_mode: EndpointTrustMode,
    trust_ref: Option<String>,
    trust: ClientTrust,
    info: InfoResponse,
}

#[derive(Debug, Clone)]
struct ResolvedRemoteTarget {
    peer: Option<RemotePeerRecord>,
    endpoints: Vec<RemoteEndpointRecord>,
    endpoint_record: Option<RemoteEndpointRecord>,
    endpoint: NormalizedEndpoint,
}

#[derive(Debug)]
struct SpkiServerVerifier {
    expected_spki: Option<[u8; 32]>,
    provider: Arc<CryptoProvider>,
}

#[derive(Debug)]
struct RemoteControlResponse {
    status: StatusCode,
    body: Bytes,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteErrorEnvelope {
    api_version: String,
    error: RemoteErrorBody,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteErrorBody {
    code: ErrorCode,
    message: String,
    retryable: bool,
    retry_after_seconds: Option<u64>,
    details: BTreeMap<String, Value>,
}

#[derive(Debug, Serialize, Deserialize)]
struct PeerPageCursor {
    last_node_id: NodeId,
    set_digest: String,
}

#[derive(Debug, Serialize)]
struct HttpErrorEnvelope {
    api_version: &'static str,
    error: HttpError,
}

#[derive(Debug, Serialize)]
struct HttpError {
    code: &'static str,
    message: String,
    retryable: bool,
    retry_after_seconds: Option<u64>,
    details: BTreeMap<String, Value>,
}

impl ServerCertVerifier for SpkiServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let actual = certificate_spki(end_entity).map_err(|error| {
            rustls::Error::General(format!("cannot parse peer TLS certificate: {error}"))
        })?;
        if self
            .expected_spki
            .is_some_and(|expected| !bool::from(actual.ct_eq(&expected)))
        {
            return Err(rustls::Error::General(
                "peer TLS SPKI does not match the pinned fingerprint".to_owned(),
            ));
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl RemoteServer {
    #[must_use]
    pub fn new(home: PathBuf) -> Self {
        Self {
            home,
            auth_epoch: Arc::new(Mutex::new(())),
            download_slots: Arc::new(Semaphore::new(DOWNLOAD_STREAM_LIMIT)),
            download_peer_slots: Mutex::new(BTreeMap::new()),
            upload_slots: Arc::new(Semaphore::new(UPLOAD_STREAM_LIMIT)),
            upload_peer_slots: Mutex::new(BTreeMap::new()),
            export_job_slots: Arc::new(Semaphore::new(EXPORT_JOB_LIMIT)),
            export_queue_slots: Arc::new(Semaphore::new(EXPORT_JOB_QUEUE_LIMIT)),
            hash_job_slots: Arc::new(Semaphore::new(HASH_JOB_LIMIT)),
            managed_object_locks: Arc::new(Mutex::new(BTreeMap::new())),
            staging_locks: Arc::new(Mutex::new(BTreeMap::new())),
            changed: Arc::new(tokio::sync::Notify::new()),
            identity_initialization: Mutex::new(()),
            runtime: Mutex::new(RemoteRuntime {
                phase: RuntimePhase::Stopped,
                running: None,
                last_error: None,
            }),
        }
    }

    pub(crate) fn managed_object_locks(&self) -> Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>> {
        Arc::clone(&self.managed_object_locks)
    }

    pub(crate) fn staging_locks(&self) -> Arc<Mutex<BTreeMap<String, Arc<Mutex<()>>>>> {
        Arc::clone(&self.staging_locks)
    }

    pub(crate) fn changed(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.changed)
    }

    pub(crate) async fn acquire_local_export_permits(
        &self,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<Option<LocalExportPermits>, CliError> {
        let Some(queue) = acquire_local_export_permit(&self.export_queue_slots, stop).await? else {
            return Ok(None);
        };
        let Some(job) = acquire_local_export_permit(&self.export_job_slots, stop).await? else {
            return Ok(None);
        };
        let Some(hash) = acquire_local_export_permit(&self.hash_job_slots, stop).await? else {
            return Ok(None);
        };
        Ok(Some(LocalExportPermits {
            _job: job,
            hash: hash_pool::HashJobPermit::new("local-export".to_owned(), queue, hash),
        }))
    }

    pub(crate) async fn acquire_local_hash_permit(
        &self,
        stop: &mut watch::Receiver<Option<TaskStatus>>,
    ) -> Result<Option<hash_pool::HashJobPermit>, CliError> {
        if stop.borrow().is_some() {
            return Ok(None);
        }
        let queue = Arc::clone(&self.export_queue_slots)
            .try_acquire_owned()
            .map_err(|_| remote_error(ErrorCode::TransferBusy, "the remote hash queue is full"))?;
        let Some(hash) = acquire_local_export_permit(&self.hash_job_slots, stop).await? else {
            return Ok(None);
        };
        Ok(Some(hash_pool::HashJobPermit::new(
            "outbound".to_owned(),
            queue,
            hash,
        )))
    }

    pub async fn start(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: ServerStartParams,
        lease_owner: Option<RequestId>,
    ) -> Result<IpcResult, CliError> {
        let mut runtime = self.runtime.lock().await;
        refresh_finished_listener(&mut runtime);
        let _initialization = self.identity_initialization.lock().await;
        let (persisted_identity, persisted_settings, credential_refs) = {
            let registry = registry.lock().await;
            (
                registry.remote_identity().map_err(registry_cli_error)?,
                registry.server_settings().map_err(registry_cli_error)?,
                registry
                    .client_credential_refs()
                    .map_err(registry_cli_error)?,
            )
        };

        if let Some(running) = runtime.running.as_ref() {
            ensure_running_request_matches(&self.home, running, &params, lease_owner.as_ref())?;
            return Ok(server_action_result(
                ServerAction::Start,
                false,
                server_status(
                    persisted_identity.as_ref(),
                    Some(&running.settings),
                    RuntimePhase::Running,
                    None,
                )?,
            ));
        }

        runtime.phase = RuntimePhase::Starting;
        runtime.last_error = None;
        let identity_published = persisted_identity.is_some();
        let start_result = self
            .start_locked(
                registry,
                &params,
                lease_owner,
                persisted_identity,
                persisted_settings.clone(),
            )
            .await;
        let start_result = match start_result {
            Err(error) => {
                let cleanup = if persisted_settings.is_none() {
                    cleanup_unpublished_credentials(
                        &self.home,
                        identity_published,
                        &credential_refs,
                    )
                } else {
                    cleanup_unreferenced_tls(&self.home, persisted_settings.as_ref(), None)
                };
                match cleanup {
                    Ok(()) => Err(error),
                    Err(cleanup_error) => Err(server_error(
                        ErrorCode::ServerError,
                        format!(
                            "{}; unpublished credential cleanup also failed: {}",
                            error.message, cleanup_error.message
                        ),
                    )),
                }
            }
            result => result,
        };
        match start_result {
            Ok(running) => {
                let status = server_status(
                    Some(&running.0),
                    Some(&running.1.settings),
                    RuntimePhase::Running,
                    None,
                )?;
                runtime.phase = RuntimePhase::Running;
                runtime.running = Some(running.1);
                Ok(server_action_result(ServerAction::Start, true, status))
            }
            Err(error) => {
                if is_runtime_failure(error.code) {
                    runtime.phase = RuntimePhase::Failed;
                    runtime.last_error = Some(error.message.clone());
                    if persisted_settings.is_some() {
                        let _ = registry.lock().await.record_server_error(
                            error.code,
                            &error.message,
                            &now_timestamp(),
                        );
                    }
                } else {
                    runtime.phase = RuntimePhase::Stopped;
                }
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn start_locked(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: &ServerStartParams,
        lease_owner: Option<RequestId>,
        persisted_identity: Option<RemoteIdentityRecord>,
        persisted_settings: Option<ServerSettingsRecord>,
    ) -> Result<(RemoteIdentityRecord, RunningListener), CliError> {
        if persisted_identity.is_none() && persisted_settings.is_some() {
            return Err(server_error(
                ErrorCode::ServerError,
                "persisted server settings are missing their node identity",
            ));
        }
        prepare_remote_directories(&self.home)?;
        if persisted_settings.is_none() {
            let credential_refs = registry
                .lock()
                .await
                .client_credential_refs()
                .map_err(registry_cli_error)?;
            cleanup_unpublished_credentials(
                &self.home,
                persisted_identity.is_some(),
                &credential_refs,
            )?;
        }
        recover_bootstrap_key_rotation(&self.home, persisted_settings.as_ref())?;
        let identity = prepare_identity(&self.home, persisted_identity.as_ref())?;

        let key_generation = persisted_settings
            .as_ref()
            .map_or(1, |settings| settings.key_generation);
        prepare_bootstrap_key(
            &self.home,
            persisted_settings.as_ref(),
            params.bootstrap_key.as_deref(),
        )?;
        let tls = prepare_tls(
            &self.home,
            persisted_settings.as_ref(),
            params.tls_cert.as_ref().map(CanonicalPath::as_path),
            params.tls_key.as_ref().map(CanonicalPath::as_path),
        )?;
        cleanup_unreferenced_tls(&self.home, persisted_settings.as_ref(), Some(&tls))?;
        let address = requested_address(params, persisted_settings.as_ref())?;
        let listener = TcpListener::bind(address).await.map_err(|error| {
            if error.kind() == io::ErrorKind::AddrInUse {
                server_error(
                    ErrorCode::ServerPortInUse,
                    format!("server address {address} is already in use"),
                )
            } else {
                server_error(
                    ErrorCode::ServerError,
                    format!("cannot bind server address {address}: {error}"),
                )
            }
        })?;
        let actual = listener.local_addr().map_err(|error| {
            server_error(
                ErrorCode::ServerError,
                format!("cannot read bound server address: {error}"),
            )
        })?;
        let settings = ServerSettingsRecord {
            desired_running: true,
            host: actual.ip().to_string(),
            port: actual.port(),
            foreground: params.foreground,
            key_generation,
            bootstrap_key_ref: BOOTSTRAP_KEY_REF.to_owned(),
            tls_mode: tls.mode,
            tls_cert_ref: tls.cert_ref.clone(),
            tls_key_ref: tls.key_ref.clone(),
            tls_spki_sha256: tls.spki_hex.clone(),
            last_error_code: None,
            last_error_message: None,
            updated_at: now_timestamp(),
        };
        {
            let mut registry = registry.lock().await;
            registry
                .publish_server_settings(&identity.record, &settings)
                .map_err(registry_cli_error)?;
        }

        let generation = Arc::new(AtomicU64::new(key_generation));
        let export_cancel = Arc::new(AtomicBool::new(false));
        let active_export_streams = Arc::new(ActiveExportStreams::default());
        let receive_cancel = Arc::new(AtomicBool::new(false));
        let active_receive_streams = Arc::new(ActiveExportStreams::default());
        let http_state = Arc::new(HttpState {
            home: self.home.clone(),
            registry: Arc::clone(registry),
            node_id: identity.record.node_id.clone(),
            public_key: identity.public_key,
            public_key_hex: identity.record.node_public_key.clone(),
            signing_key: identity.signing_key,
            tls_spki: tls.spki,
            tls_spki_hex: tls.spki_hex,
            key_generation: Arc::clone(&generation),
            control_slots: Arc::new(Semaphore::new(CONTROL_REQUEST_LIMIT)),
            reserved_control_slots: Arc::new(Semaphore::new(RESERVED_CONTROL_REQUEST_LIMIT)),
            export_stream_slots: Arc::new(Semaphore::new(EXPORT_STREAM_LIMIT)),
            export_peer_slots: Mutex::new(BTreeMap::new()),
            receive_stream_slots: Arc::new(Semaphore::new(RECEIVE_STREAM_LIMIT)),
            receive_peer_slots: Mutex::new(BTreeMap::new()),
            export_job_slots: Arc::clone(&self.export_job_slots),
            export_queue_slots: Arc::clone(&self.export_queue_slots),
            hash_job_slots: Arc::clone(&self.hash_job_slots),
            preparing_exports: Mutex::new(BTreeMap::new()),
            closing_exports: Mutex::new(BTreeMap::new()),
            export_cancel: Arc::clone(&export_cancel),
            active_export_streams: Arc::clone(&active_export_streams),
            receive_cancel: Arc::clone(&receive_cancel),
            active_receive_streams: Arc::clone(&active_receive_streams),
            operation_locks: Mutex::new(BTreeMap::new()),
            committing_transfers: Mutex::new(BTreeSet::new()),
            managed_object_locks: Arc::clone(&self.managed_object_locks),
            staging_locks: Arc::clone(&self.staging_locks),
            changed: Arc::clone(&self.changed),
            auth_epoch: Arc::clone(&self.auth_epoch),
            challenges: Mutex::new(ChallengeCache::default()),
            auth_rate: Mutex::new(AuthRateState::default()),
        });
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let (lease_cancel, _lease_receiver) = watch::channel(false);
        let task = tokio::spawn(run_listener(
            listener,
            tls.config,
            http_state,
            shutdown_receiver,
        ));
        Ok((
            identity.record,
            RunningListener {
                settings,
                shutdown,
                lease_cancel,
                lease_owner,
                key_generation: generation,
                export_cancel,
                active_export_streams,
                receive_cancel,
                active_receive_streams,
                task,
            },
        ))
    }

    pub async fn stop(&self, registry: &Arc<Mutex<Registry>>) -> Result<IpcResult, CliError> {
        let mut runtime = self.runtime.lock().await;
        refresh_finished_listener(&mut runtime);
        let identity = registry
            .lock()
            .await
            .remote_identity()
            .map_err(registry_cli_error)?;
        let mut settings = registry
            .lock()
            .await
            .server_settings()
            .map_err(registry_cli_error)?
            .ok_or_else(|| {
                server_error(ErrorCode::StateConflict, "server has not been initialized")
            })?;
        let changed = runtime.running.is_some() || settings.desired_running;
        if runtime.running.is_some() {
            runtime.phase = RuntimePhase::Stopping;
            stop_running_listener(&mut runtime).await;
        }
        if settings.desired_running || settings.foreground {
            registry
                .lock()
                .await
                .set_server_desired_running(false, false, &now_timestamp())
                .map_err(registry_cli_error)?;
            settings.desired_running = false;
            settings.foreground = false;
            settings.last_error_code = None;
            settings.last_error_message = None;
        }
        runtime.phase = RuntimePhase::Stopped;
        runtime.last_error = None;
        Ok(server_action_result(
            ServerAction::Stop,
            changed,
            server_status(
                identity.as_ref(),
                Some(&settings),
                RuntimePhase::Stopped,
                None,
            )?,
        ))
    }

    pub async fn status(&self, registry: &Arc<Mutex<Registry>>) -> Result<IpcResult, CliError> {
        let mut runtime = self.runtime.lock().await;
        refresh_finished_listener(&mut runtime);
        let (identity, settings) = {
            let registry = registry.lock().await;
            (
                registry.remote_identity().map_err(registry_cli_error)?,
                registry.server_settings().map_err(registry_cli_error)?,
            )
        };
        let status = server_status(
            identity.as_ref(),
            settings.as_ref(),
            runtime.phase,
            runtime.last_error.as_deref(),
        )?;
        Ok(IpcResult::Document(Box::new(OutputDocument::ServerStatus(
            ServerStatusEnvelope {
                schema_version: SchemaVersion::V2,
                kind: ServerStatusKind::Value,
                data: status,
            },
        ))))
    }

    pub async fn key_show(&self, registry: &Arc<Mutex<Registry>>) -> Result<IpcResult, CliError> {
        let settings = registry
            .lock()
            .await
            .server_settings()
            .map_err(registry_cli_error)?
            .ok_or_else(|| {
                server_error(ErrorCode::StateConflict, "server has not been initialized")
            })?;
        let value = read_bootstrap_key(&self.home, &settings.bootstrap_key_ref)?;
        Ok(IpcResult::Secret(SecretResult { value }))
    }

    pub async fn key_rotate(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: ServerKeyRotateParams,
    ) -> Result<IpcResult, CliError> {
        let _auth_epoch = self.auth_epoch.lock().await;
        let mut runtime = self.runtime.lock().await;
        refresh_finished_listener(&mut runtime);
        let (identity, mut settings) = {
            let registry = registry.lock().await;
            (
                registry.remote_identity().map_err(registry_cli_error)?,
                registry
                    .server_settings()
                    .map_err(registry_cli_error)?
                    .ok_or_else(|| {
                        server_error(ErrorCode::StateConflict, "server has not been initialized")
                    })?,
            )
        };
        recover_bootstrap_key_rotation(&self.home, Some(&settings))?;
        let old_key = read_bootstrap_key(&self.home, &settings.bootstrap_key_ref)?;
        let next_key = match params.bootstrap_key {
            Some(value) => {
                validate_bootstrap_key(&value)?;
                value
            }
            None => generate_bootstrap_key()?,
        };
        if bool::from(old_key.as_bytes().ct_eq(next_key.as_bytes())) {
            return Err(server_error(
                ErrorCode::StateConflict,
                "new bootstrap key must differ from the current key",
            ));
        }
        let next_generation = settings.key_generation.checked_add(1).ok_or_else(|| {
            server_error(
                ErrorCode::StateConflict,
                "bootstrap key generation cannot advance further",
            )
        })?;
        let key_path =
            resolve_exact_ref(&self.home, &settings.bootstrap_key_ref, BOOTSTRAP_KEY_REF)?;
        let journal = BootstrapKeyRotationJournal {
            format_version: 1,
            previous_generation: settings.key_generation,
            next_generation,
            previous_key: old_key.clone(),
            next_key_sha256: lower_hex(&Sha256::digest(next_key.as_bytes())),
        };
        write_bootstrap_key_rotation(&self.home, &journal)?;
        atomic_write_private(&key_path, next_key.as_bytes())?;
        let update = registry.lock().await.rotate_server_key_generation(
            settings.key_generation,
            next_generation,
            &now_timestamp(),
        );
        if let Err(error) = update {
            let rollback = atomic_write_private(&key_path, old_key.as_bytes());
            if rollback.is_ok() {
                let _ = remove_bootstrap_key_rotation(&self.home);
            }
            return Err(if rollback.is_err() {
                server_error(
                    ErrorCode::ServerError,
                    "bootstrap key rotation failed; recovery is required before the next remote operation",
                )
            } else {
                registry_cli_error(error)
            });
        }
        settings.key_generation = next_generation;
        settings.last_error_code = None;
        settings.last_error_message = None;
        if let Some(running) = runtime.running.as_mut() {
            running
                .key_generation
                .store(next_generation, Ordering::Release);
            running.active_export_streams.cancel_all();
            running.active_receive_streams.cancel_all();
            running.settings.key_generation = next_generation;
        }
        if let Err(error) = remove_bootstrap_key_rotation(&self.home) {
            runtime.last_error = Some(error.message);
        }
        Ok(server_action_result(
            ServerAction::KeyRotate,
            true,
            server_status(
                identity.as_ref(),
                Some(&settings),
                runtime.phase,
                runtime.last_error.as_deref(),
            )?,
        ))
    }

    #[allow(clippy::too_many_lines)]
    pub async fn login(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: AuthLoginParams,
    ) -> Result<IpcResult, CliError> {
        let identity = {
            let _initialization = self.identity_initialization.lock().await;
            prepare_remote_directories(&self.home)?;
            let mut registry = registry.lock().await;
            let persisted = registry.remote_identity().map_err(registry_cli_error)?;
            let identity = prepare_identity(&self.home, persisted.as_ref())?;
            registry
                .publish_remote_identity(&identity.record)
                .map_err(registry_cli_error)?;
            identity
        };

        let target = {
            let registry = registry.lock().await;
            resolve_remote_target(&registry, &params.remote)?
        };
        if let (Some(peer), Some(alias)) = (target.peer.as_ref(), params.alias.as_deref())
            && peer
                .alias
                .as_deref()
                .is_some_and(|current| current != alias)
        {
            return Err(remote_error(
                ErrorCode::RemoteAliasConflict,
                "login cannot replace an existing alias; use `remote alias` explicitly",
            ));
        }
        let trust = client_trust(
            params.fingerprint.as_deref(),
            params.ca_file.as_ref().map(CanonicalPath::as_path),
            target.endpoint_record.as_ref(),
        )?;
        let verified = verify_remote_endpoint(
            &target.endpoint,
            trust,
            target.peer.as_ref().map(|peer| &peer.node_id),
            &["info", "auth", "catalog"],
        )
        .await?;
        if verified.info.node_id == identity.record.node_id {
            return Err(remote_error(
                ErrorCode::StateConflict,
                "a ModelShip node cannot log in to itself",
            ));
        }

        let (known_peer, known_endpoints) = registry
            .lock()
            .await
            .remote_peer_by_selector(verified.info.node_id.as_str())
            .map_err(registry_cli_error)?
            .map_or_else(
                || (None, Vec::new()),
                |(peer, endpoints)| (Some(peer), endpoints),
            );
        if let (Some(peer), Some(alias)) = (known_peer.as_ref(), params.alias.as_deref())
            && peer
                .alias
                .as_deref()
                .is_some_and(|current| current != alias)
        {
            return Err(remote_error(
                ErrorCode::RemoteAliasConflict,
                "login cannot replace an existing alias; use `remote alias` explicitly",
            ));
        }
        let now = now_timestamp();
        let base_peer = known_peer.as_ref().or(target.peer.as_ref());
        let peer = RemotePeerRecord {
            node_id: verified.info.node_id.clone(),
            node_public_key: verified.info.node_public_key.clone(),
            alias: base_peer
                .and_then(|peer| peer.alias.clone())
                .or_else(|| params.alias.clone()),
            last_observed_ip: Some(verified.observed_ip.to_string()),
            catalog_generation: base_peer.map_or(0, |peer| peer.catalog_generation),
            created_at: base_peer.map_or_else(|| now.clone(), |peer| peer.created_at.clone()),
            updated_at: now.clone(),
        };
        if let Some(alias) = peer.alias.as_deref()
            && let Some((owner, _)) = registry
                .lock()
                .await
                .remote_peer_by_selector(alias)
                .map_err(registry_cli_error)?
            && owner.node_id != peer.node_id
        {
            return Err(remote_error(
                ErrorCode::RemoteAliasConflict,
                "the requested alias belongs to another peer",
            ));
        }
        let existing_endpoint = known_endpoints
            .iter()
            .chain(target.endpoints.iter())
            .find(|item| item.normalized_url == verified.endpoint.url);
        let endpoint = RemoteEndpointRecord {
            endpoint_id: existing_endpoint.map_or_else(
                || format!("end_{}", Ulid::new()),
                |item| item.endpoint_id.clone(),
            ),
            peer_node_id: peer.node_id.clone(),
            normalized_url: verified.endpoint.url.clone(),
            preferred: true,
            trust_mode: verified.trust_mode,
            trust_ref: verified.trust_ref.clone(),
            tls_spki_sha256: lower_hex(&verified.tls_spki),
            last_verified_ip: Some(verified.observed_ip.to_string()),
            verified_at: now.clone(),
        };

        let active_session = registry
            .lock()
            .await
            .active_client_session(&peer.node_id, &now)
            .map_err(registry_cli_error)?;
        if let Some(active_session) = active_session
            && let Some(reference) = active_session.access_credential_ref.as_deref()
            && let Ok(access_token) = read_credential(&self.home, reference)
        {
            let validation = remote_json_request::<(), CatalogPage>(
                &verified,
                Method::GET,
                "/api/v1/models?limit=1",
                None,
                Some(&access_token),
            )
            .await;
            match validation {
                Ok(page) => {
                    validate_catalog_page(&page, 1)?;
                    registry
                        .lock()
                        .await
                        .upsert_remote_peer_endpoint(&peer, &endpoint)
                        .map_err(registry_cli_error)?;
                    let output_peer = {
                        let registry = registry.lock().await;
                        remote_peer_output(&registry, &peer.node_id, &now_timestamp())?
                    };
                    return Ok(IpcResult::Document(Box::new(OutputDocument::LoginResult(
                        LoginResultEnvelope {
                            schema_version: SchemaVersion::V2,
                            kind: LoginResultKind::Value,
                            data: LoginResultData {
                                peer: output_peer,
                                session_id: active_session.session_id,
                                created: false,
                                expires_at: active_session.expires_at,
                            },
                        },
                    ))));
                }
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::AuthRequired
                            | ErrorCode::AuthInvalid
                            | ErrorCode::AuthExpired
                            | ErrorCode::AuthRevoked
                    ) => {}
                Err(error) => return Err(error),
            }
        }

        let challenge: ChallengeResponse = remote_json_request(
            &verified,
            Method::POST,
            "/api/v1/auth/challenges",
            Some(&ChallengeRequest {
                client_node_id: identity.record.node_id.clone(),
                client_public_key: identity.record.node_public_key.clone(),
            }),
            None,
        )
        .await?;
        validate_challenge(&verified, &challenge)?;
        let challenge_nonce = decode_base64_32(&challenge.nonce, "challenge nonce")?;
        let challenge_expires = parse_timestamp(&challenge.expires_at, "challenge expiry")?;
        let expires_seconds = u64::try_from(challenge_expires.unix_timestamp()).map_err(|_| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer returned an invalid challenge expiry",
            )
        })?;
        let proof = identity
            .signing_key
            .sign(&login_proof_message(
                identity.public_key,
                decode_lower_hex_32(&verified.info.node_public_key).ok_or_else(|| {
                    remote_error(
                        ErrorCode::RemoteProtocolMismatch,
                        "the peer returned an invalid node public key",
                    )
                })?,
                verified.tls_spki,
                challenge_nonce,
                challenge.key_generation,
                expires_seconds,
            ))
            .to_bytes();
        let session: SessionResponse = remote_json_request(
            &verified,
            Method::POST,
            "/api/v1/auth/sessions",
            Some(&SessionRequest {
                challenge_id: challenge.challenge_id,
                bootstrap_key: params.bootstrap_key,
                client_node_id: identity.record.node_id,
                client_public_key: identity.record.node_public_key,
                client_proof: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(proof),
            }),
            None,
        )
        .await?;
        if session.api_version != "1"
            || !valid_remote_ulid(&session.session_id, "ses_")
            || !(43..=4096).contains(&session.access_token.len())
            || !(43..=4096).contains(&session.revoke_token.len())
            || session.key_generation != verified.info.key_generation
            || parse_timestamp(&session.expires_at, "session expiry")? <= OffsetDateTime::now_utc()
        {
            return Err(remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer returned an invalid authentication session",
            ));
        }

        let credential_publication = self.identity_initialization.lock().await;
        let access_ref = format!("{CREDENTIAL_DIRECTORY}/{}.access", session.session_id);
        let revoke_ref = format!("{CREDENTIAL_DIRECTORY}/{}.revoke", session.session_id);
        let access_path = resolve_safe_ref(&self.home, &access_ref)?;
        let revoke_path = resolve_safe_ref(&self.home, &revoke_ref)?;
        atomic_write_private(&access_path, session.access_token.as_bytes())?;
        if let Err(error) = atomic_write_private(&revoke_path, session.revoke_token.as_bytes()) {
            let _ = fs::remove_file(&access_path);
            return Err(error);
        }

        let local_generation = registry
            .lock()
            .await
            .client_sessions_for_peer(&peer.node_id)
            .map_err(registry_cli_error)?
            .iter()
            .map(|item| item.local_generation)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| remote_error(ErrorCode::StateConflict, "session generation overflow"))?;
        let client_session = ClientSessionRecord {
            peer_node_id: peer.node_id.clone(),
            session_id: session.session_id.clone(),
            access_credential_ref: Some(access_ref),
            revoke_credential_ref: Some(revoke_ref),
            expires_at: session.expires_at.clone(),
            local_generation,
            disabled: false,
            revocation_state: ClientRevocationState::NotNeeded,
            next_retry_at: None,
            created_at: now.clone(),
            updated_at: now.clone(),
        };
        let retry_at = format_timestamp(OffsetDateTime::now_utc() + time::Duration::seconds(60));
        let replaced = match registry.lock().await.replace_client_session(
            &peer,
            &endpoint,
            &client_session,
            &retry_at,
            &now,
        ) {
            Ok(replaced) => replaced,
            Err(error) => {
                let _ = fs::remove_file(&access_path);
                let _ = fs::remove_file(&revoke_path);
                return Err(registry_cli_error(error));
            }
        };
        drop(credential_publication);
        self.revoke_replaced_sessions(registry, &peer, replaced)
            .await;
        let output_peer = {
            let registry = registry.lock().await;
            remote_peer_output(&registry, &peer.node_id, &now_timestamp())?
        };
        Ok(IpcResult::Document(Box::new(OutputDocument::LoginResult(
            LoginResultEnvelope {
                schema_version: SchemaVersion::V2,
                kind: LoginResultKind::Value,
                data: LoginResultData {
                    peer: output_peer,
                    session_id: session.session_id,
                    created: true,
                    expires_at: session.expires_at,
                },
            },
        ))))
    }

    async fn revoke_replaced_sessions(
        &self,
        registry: &Arc<Mutex<Registry>>,
        peer: &RemotePeerRecord,
        sessions: Vec<ClientSessionRecord>,
    ) {
        if sessions.is_empty() {
            return;
        }
        let endpoints = registry
            .lock()
            .await
            .remote_peer_by_selector(peer.node_id.as_str())
            .ok()
            .flatten()
            .map_or_else(Vec::new, |(_, endpoints)| endpoints);
        for session in sessions {
            if let Some(reference) = session.access_credential_ref.as_deref()
                && let Ok(path) = resolve_credential_ref(&self.home, reference)
            {
                let _ = remove_optional_file(Some(&path));
            }
            let Some(reference) = session.revoke_credential_ref.as_deref() else {
                continue;
            };
            let Ok(path) = resolve_credential_ref(&self.home, reference) else {
                continue;
            };
            let now = now_timestamp();
            if session.expires_at.as_str() <= now.as_str() {
                if registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Expired,
                        None,
                        &now,
                    )
                    .is_ok()
                {
                    let _ = remove_optional_file(Some(&path));
                }
                continue;
            }
            let Ok(revoke_token) = read_credential(&self.home, reference) else {
                continue;
            };
            if revoke_remote_session(peer, &endpoints, &session.session_id, &revoke_token)
                .await
                .is_ok()
                && registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Revoked,
                        None,
                        &now_timestamp(),
                    )
                    .is_ok()
            {
                let _ = remove_optional_file(Some(&path));
            }
        }
        if let Ok(references) = registry.lock().await.client_credential_refs() {
            let _ = cleanup_unreferenced_credentials(&self.home, &references);
        }
    }

    pub async fn retry_pending_revocations(
        &self,
        registry: &Arc<Mutex<Registry>>,
    ) -> Result<usize, CliError> {
        let now = now_timestamp();
        let sessions = registry
            .lock()
            .await
            .due_client_revocations(&now, 16)
            .map_err(registry_cli_error)?;
        let mut completed = 0;
        for session in sessions {
            let (peer, endpoints) = registry
                .lock()
                .await
                .remote_peer_by_selector(session.peer_node_id.as_str())
                .map_err(registry_cli_error)?
                .ok_or_else(|| {
                    remote_error(
                        ErrorCode::InternalError,
                        "pending revocation refers to a missing peer",
                    )
                })?;
            let reference = session.revoke_credential_ref.as_deref();
            let path = reference
                .map(|reference| resolve_credential_ref(&self.home, reference))
                .transpose();
            if session.expires_at.as_str() <= now.as_str() {
                registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Expired,
                        None,
                        &now,
                    )
                    .map_err(registry_cli_error)?;
                if let Ok(Some(path)) = path {
                    remove_optional_file(Some(&path))?;
                }
                completed += 1;
                continue;
            }
            let revoked = match (reference, path.as_ref()) {
                (Some(reference), Ok(Some(_))) => match read_credential(&self.home, reference) {
                    Ok(token) => {
                        revoke_remote_session(&peer, &endpoints, &session.session_id, &token)
                            .await
                            .is_ok()
                    }
                    Err(_) => false,
                },
                _ => false,
            };
            if revoked {
                registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Revoked,
                        None,
                        &now_timestamp(),
                    )
                    .map_err(registry_cli_error)?;
                if let Ok(Some(path)) = path {
                    remove_optional_file(Some(&path))?;
                }
                completed += 1;
            } else {
                let retry_at = next_revocation_retry_at(&session);
                registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Pending,
                        Some(&retry_at),
                        &now_timestamp(),
                    )
                    .map_err(registry_cli_error)?;
            }
        }
        Ok(completed)
    }

    pub async fn logout(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: AuthLogoutParams,
    ) -> Result<IpcResult, CliError> {
        let peers = if params.all {
            registry
                .lock()
                .await
                .remote_peers()
                .map_err(registry_cli_error)?
        } else {
            let selector = params.remote.as_deref().ok_or_else(|| {
                remote_error(
                    ErrorCode::InvalidArgument,
                    "logout requires a remote selector",
                )
            })?;
            let target = {
                let registry = registry.lock().await;
                resolve_existing_peer(&registry, selector)?
            };
            vec![target]
        };
        let mut items = Vec::with_capacity(peers.len());
        for (peer, endpoints) in peers {
            items.push(self.logout_peer(registry, &peer, &endpoints).await?);
        }
        let references = registry
            .lock()
            .await
            .client_credential_refs()
            .map_err(registry_cli_error)?;
        cleanup_unreferenced_credentials(&self.home, &references)?;
        Ok(IpcResult::Document(Box::new(OutputDocument::LogoutResult(
            LogoutResultEnvelope {
                schema_version: SchemaVersion::V2,
                kind: LogoutResultKind::Value,
                data: LogoutResultData { items },
            },
        ))))
    }

    #[allow(clippy::too_many_lines)]
    async fn logout_peer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        peer: &RemotePeerRecord,
        endpoints: &[RemoteEndpointRecord],
    ) -> Result<LogoutResultItem, CliError> {
        let sessions = registry
            .lock()
            .await
            .client_sessions_for_peer(&peer.node_id)
            .map_err(registry_cli_error)?;
        let mut attempted = false;
        let mut pending = false;
        for session in sessions {
            if session.disabled
                && matches!(
                    session.revocation_state,
                    ClientRevocationState::Revoked | ClientRevocationState::Expired
                )
            {
                continue;
            }
            attempted = true;
            let access_path = session
                .access_credential_ref
                .as_deref()
                .map(|reference| resolve_credential_ref(&self.home, reference))
                .transpose()?;
            let revoke_reference = session.revoke_credential_ref.clone();
            let revoke_token = revoke_reference
                .as_deref()
                .map(|reference| read_credential(&self.home, reference))
                .transpose()?;
            let now = now_timestamp();
            if session.expires_at <= now {
                registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Expired,
                        None,
                        &now,
                    )
                    .map_err(registry_cli_error)?;
                remove_optional_file(access_path.as_deref())?;
                if let Some(reference) = revoke_reference.as_deref() {
                    remove_optional_file(Some(&resolve_credential_ref(&self.home, reference)?))?;
                }
                continue;
            }
            if !session.disabled {
                let retry_at =
                    format_timestamp(OffsetDateTime::now_utc() + time::Duration::seconds(60));
                registry
                    .lock()
                    .await
                    .disable_client_session(
                        &peer.node_id,
                        &session.session_id,
                        ClientRevocationState::Pending,
                        Some(&retry_at),
                        &now,
                    )
                    .map_err(registry_cli_error)?;
                remove_optional_file(access_path.as_deref())?;
            }
            let Some(revoke_token) = revoke_token else {
                if session.disabled {
                    let retry_at = next_revocation_retry_at(&session);
                    registry
                        .lock()
                        .await
                        .disable_client_session(
                            &peer.node_id,
                            &session.session_id,
                            ClientRevocationState::Pending,
                            Some(&retry_at),
                            &now_timestamp(),
                        )
                        .map_err(registry_cli_error)?;
                }
                pending = true;
                continue;
            };
            let revoke_result =
                revoke_remote_session(peer, endpoints, &session.session_id, &revoke_token).await;
            if revoke_result.is_err() {
                if session.disabled {
                    let retry_at = next_revocation_retry_at(&session);
                    registry
                        .lock()
                        .await
                        .disable_client_session(
                            &peer.node_id,
                            &session.session_id,
                            ClientRevocationState::Pending,
                            Some(&retry_at),
                            &now_timestamp(),
                        )
                        .map_err(registry_cli_error)?;
                }
                pending = true;
                continue;
            }
            registry
                .lock()
                .await
                .disable_client_session(
                    &peer.node_id,
                    &session.session_id,
                    ClientRevocationState::Revoked,
                    None,
                    &now_timestamp(),
                )
                .map_err(registry_cli_error)?;
            if let Some(reference) = revoke_reference.as_deref() {
                remove_optional_file(Some(&resolve_credential_ref(&self.home, reference)?))?;
            }
        }
        let (result, server_revocation) = if !attempted {
            (
                LogoutItemResult::AlreadyLoggedOut,
                ServerRevocationState::NotNeeded,
            )
        } else if pending {
            (LogoutItemResult::Pending, ServerRevocationState::Pending)
        } else {
            (LogoutItemResult::Revoked, ServerRevocationState::Revoked)
        };
        Ok(LogoutResultItem {
            node_id: peer.node_id.clone(),
            local_credentials_removed: true,
            server_revocation,
            result,
        })
    }

    pub async fn peers_list(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: PageParams,
    ) -> Result<IpcResult, CliError> {
        if !(1..=256).contains(&params.limit) {
            return Err(remote_error(
                ErrorCode::InvalidArgument,
                "remote list limit must be between 1 and 256",
            ));
        }
        let registry = registry.lock().await;
        let peers = registry.remote_peers().map_err(registry_cli_error)?;
        let digest = remote_peer_set_digest(&peers);
        let start = decode_peer_cursor(params.cursor.as_deref(), &digest, &peers)?;
        let end = start
            .saturating_add(usize::from(params.limit))
            .min(peers.len());
        let now = now_timestamp();
        let items = peers[start..end]
            .iter()
            .map(|(peer, _)| remote_peer_output(&registry, &peer.node_id, &now))
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = if end < peers.len() {
            Some(encode_peer_cursor(&PeerPageCursor {
                last_node_id: peers[end - 1].0.node_id.clone(),
                set_digest: digest,
            })?)
        } else {
            None
        };
        Ok(IpcResult::Document(Box::new(OutputDocument::RemoteList(
            RemoteListEnvelope {
                schema_version: SchemaVersion::V2,
                kind: RemoteListKind::Value,
                data: RemoteListData { items, next_cursor },
            },
        ))))
    }

    pub async fn peer_show(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: PeerShowParams,
    ) -> Result<IpcResult, CliError> {
        let registry = registry.lock().await;
        let (peer, _) = resolve_existing_peer(&registry, &params.remote)?;
        let peer = remote_peer_output(&registry, &peer.node_id, &now_timestamp())?;
        Ok(IpcResult::Document(Box::new(OutputDocument::RemoteInfo(
            RemoteInfoEnvelope {
                schema_version: SchemaVersion::V2,
                kind: RemoteInfoKind::Value,
                data: peer,
            },
        ))))
    }

    pub async fn peer_alias(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: PeerAliasParams,
    ) -> Result<IpcResult, CliError> {
        let (node_id, changed) = {
            let mut registry = registry.lock().await;
            let (peer, _) = resolve_existing_peer(&registry, &params.remote)?;
            if let Some(alias) = params.alias.as_deref()
                && let Some((owner, _)) = registry
                    .remote_peer_by_selector(alias)
                    .map_err(registry_cli_error)?
                && owner.node_id != peer.node_id
            {
                return Err(remote_error(
                    ErrorCode::RemoteAliasConflict,
                    "the requested alias belongs to another peer",
                ));
            }
            let changed = registry
                .set_remote_alias(&peer.node_id, params.alias.as_deref(), &now_timestamp())
                .map_err(|error| {
                    if error.to_string().contains("alias") {
                        remote_error(ErrorCode::RemoteAliasConflict, error.to_string())
                    } else {
                        registry_cli_error(error)
                    }
                })?;
            (peer.node_id, changed)
        };
        let registry = registry.lock().await;
        let peer = remote_peer_output(&registry, &node_id, &now_timestamp())?;
        Ok(IpcResult::Document(Box::new(OutputDocument::RemoteAction(
            RemoteActionEnvelope {
                schema_version: SchemaVersion::V2,
                kind: RemoteActionKind::Value,
                data: RemoteActionData {
                    action: if params.alias.is_some() {
                        RemoteAction::AliasSet
                    } else {
                        RemoteAction::AliasCleared
                    },
                    changed,
                    peer,
                },
            },
        ))))
    }

    pub async fn peer_set_url(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: PeerSetUrlParams,
    ) -> Result<IpcResult, CliError> {
        let (peer, endpoints) = {
            let registry = registry.lock().await;
            resolve_existing_peer(&registry, &params.remote)?
        };
        let endpoint = normalize_endpoint(&params.url)?;
        let existing = endpoints
            .iter()
            .find(|item| item.normalized_url == endpoint.url)
            .cloned();
        let trust = client_trust(
            params.fingerprint.as_deref(),
            params.ca_file.as_ref().map(CanonicalPath::as_path),
            existing.as_ref(),
        )?;
        let verified = verify_remote_endpoint(
            &endpoint,
            trust,
            Some(&peer.node_id),
            &["info", "auth", "catalog"],
        )
        .await?;
        let now = now_timestamp();
        let endpoint_record = RemoteEndpointRecord {
            endpoint_id: existing.as_ref().map_or_else(
                || format!("end_{}", Ulid::new()),
                |item| item.endpoint_id.clone(),
            ),
            peer_node_id: peer.node_id.clone(),
            normalized_url: verified.endpoint.url,
            preferred: true,
            trust_mode: verified.trust_mode,
            trust_ref: verified.trust_ref,
            tls_spki_sha256: lower_hex(&verified.tls_spki),
            last_verified_ip: Some(verified.observed_ip.to_string()),
            verified_at: now.clone(),
        };
        let changed = existing.as_ref().is_none_or(|old| {
            !old.preferred
                || old.normalized_url != endpoint_record.normalized_url
                || old.trust_mode != endpoint_record.trust_mode
                || old.trust_ref != endpoint_record.trust_ref
                || old.tls_spki_sha256 != endpoint_record.tls_spki_sha256
        });
        let mut updated_peer = peer.clone();
        updated_peer.last_observed_ip = Some(verified.observed_ip.to_string());
        updated_peer.updated_at = now;
        registry
            .lock()
            .await
            .upsert_remote_peer_endpoint(&updated_peer, &endpoint_record)
            .map_err(registry_cli_error)?;
        let registry = registry.lock().await;
        let output = remote_peer_output(&registry, &peer.node_id, &now_timestamp())?;
        Ok(IpcResult::Document(Box::new(OutputDocument::RemoteAction(
            RemoteActionEnvelope {
                schema_version: SchemaVersion::V2,
                kind: RemoteActionKind::Value,
                data: RemoteActionData {
                    action: RemoteAction::UrlSet,
                    changed,
                    peer: output,
                },
            },
        ))))
    }

    pub async fn remote_models_list(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: RemoteQueryParams,
    ) -> Result<IpcResult, CliError> {
        if params.model_id.is_some()
            || params.content_digest.is_some()
            || params.expected_set_digest.is_some()
            || !(1..=256).contains(&params.limit)
        {
            return Err(remote_error(
                ErrorCode::InvalidArgument,
                "remote model list contains an invalid selector or page limit",
            ));
        }
        let (peer, verified, access_token) =
            self.authenticated_remote(registry, &params.remote).await?;
        let filter_key = params
            .query
            .as_deref()
            .map_or_else(|| "list".to_owned(), |query| format!("query:{query}"));
        let cursor =
            decode_remote_catalog_page_cursor(params.cursor.as_deref(), &peer, &filter_key)?;
        let remote_cursor = cursor.as_ref().map(|cursor| cursor.remote_cursor.clone());
        let expected_set_digest = cursor.as_ref().map(|cursor| cursor.set_digest.clone());
        let page: CatalogPage = if let Some(search) = params.query {
            match remote_json_request(
                &verified,
                Method::POST,
                "/api/v1/models/resolve",
                Some(&ResolveRequest {
                    query: Some(search),
                    model_id: None,
                    content_digest: None,
                    cursor: remote_cursor,
                    limit: params.limit,
                    expected_set_digest: expected_set_digest.clone(),
                }),
                Some(&access_token),
            )
            .await
            {
                Ok(page) => page,
                Err(error) if error.code == ErrorCode::ModelNotFound && cursor.is_none() => {
                    CatalogPage {
                        api_version: "1".to_owned(),
                        items: Vec::new(),
                        next_cursor: None,
                        set_digest: "0".repeat(64),
                    }
                }
                Err(error) => return Err(error),
            }
        } else {
            let path = remote_catalog_list_path(remote_cursor.as_deref(), params.limit);
            remote_json_request::<(), CatalogPage>(
                &verified,
                Method::GET,
                &path,
                None,
                Some(&access_token),
            )
            .await?
        };
        validate_catalog_page(&page, params.limit)?;
        validate_remote_catalog_set(&page, expected_set_digest.as_deref())?;
        let next_cursor = page
            .next_cursor
            .as_deref()
            .map(|remote_cursor| {
                encode_remote_catalog_page_cursor(&RemoteCatalogPageCursor {
                    peer_node_id: peer.node_id.clone(),
                    peer_catalog_generation: peer.catalog_generation,
                    remote_cursor: remote_cursor.to_owned(),
                    set_digest: page.set_digest.clone(),
                    filter_digest: remote_catalog_filter_digest(&filter_key),
                })
            })
            .transpose()?;
        let items = page
            .items
            .into_iter()
            .map(|model| remote_catalog_item(&peer, &verified, model))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(IpcResult::Document(Box::new(OutputDocument::ModelList(
            ModelListEnvelope {
                schema_version: ModelListSchemaVersion::V3,
                kind: ModelListKind::Value,
                data: ModelListData {
                    scope: OutputScope::Remote,
                    remote_peer_id: Some(peer.node_id),
                    items,
                    next_cursor,
                },
            },
        ))))
    }

    #[allow(clippy::too_many_lines)]
    pub async fn remote_models_resolve(
        &self,
        registry: &Arc<Mutex<Registry>>,
        params: RemoteQueryParams,
    ) -> Result<IpcResult, CliError> {
        if !(1..=256).contains(&params.limit) {
            return Err(remote_error(
                ErrorCode::InvalidArgument,
                "remote model resolve limit must be between 1 and 256",
            ));
        }
        let (peer, verified, access_token) =
            self.authenticated_remote(registry, &params.remote).await?;
        let filter_key = remote_resolve_filter_key(&params)?;
        let cursor =
            decode_remote_catalog_page_cursor(params.cursor.as_deref(), &peer, &filter_key)?;
        let cursor_set_digest = cursor.as_ref().map(|cursor| cursor.set_digest.clone());
        if params.expected_set_digest.as_ref().is_some_and(|expected| {
            cursor_set_digest
                .as_ref()
                .is_some_and(|cursor| cursor != expected)
        }) {
            return Err(remote_error(
                ErrorCode::InvalidCursor,
                "the remote catalog cursor does not match the expected result set",
            ));
        }
        let expected_set_digest = params
            .expected_set_digest
            .clone()
            .or_else(|| cursor_set_digest.clone());
        let request = ResolveRequest {
            query: params.query,
            model_id: params.model_id,
            content_digest: params.content_digest.map(|value| value.to_string()),
            cursor: cursor.map(|cursor| cursor.remote_cursor),
            limit: params.limit,
            expected_set_digest: expected_set_digest.clone(),
        };
        let page: CatalogPage = remote_json_request(
            &verified,
            Method::POST,
            "/api/v1/models/resolve",
            Some(&request),
            Some(&access_token),
        )
        .await?;
        validate_catalog_page(&page, params.limit)?;
        validate_remote_catalog_set(&page, expected_set_digest.as_deref())?;
        let [model] = page.items.as_slice() else {
            let mut error = remote_error(
                ErrorCode::TargetAmbiguous,
                "the remote model selector did not resolve to exactly one model",
            );
            error
                .details
                .insert("candidate_count".to_owned(), json!(page.items.len()));
            return Err(error);
        };
        if page.next_cursor.is_some() {
            let mut error = remote_error(
                ErrorCode::TargetAmbiguous,
                "the remote model selector matched more than one page of models",
            );
            error
                .details
                .insert("candidate_count_lower_bound".to_owned(), json!(2));
            return Err(error);
        }
        let item = remote_catalog_item(&peer, &verified, model.clone())?;
        let model_id = item.model_id.clone().ok_or_else(|| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the remote catalog omitted its model ID",
            )
        })?;
        let content_digest =
            item.content_digest
                .clone()
                .map(|value| modelship_core::v1::contract::ContentDigest {
                    algorithm: modelship_core::v1::contract::DigestAlgorithm::Sha256,
                    value,
                });
        let detail = modelship_core::v1::contract::ModelDetail {
            model_id,
            name: item.name,
            source: item.source,
            source_display: item.source_display,
            source_peer_id: item.source_peer_id,
            source_alias: item.source_alias,
            source_ip: item.source_ip,
            source_endpoint: item.source_endpoint,
            remote_origin: item.remote_origin,
            requested_revision: item.requested_revision,
            resolved_revision: item.resolved_revision.unwrap_or_default(),
            label: item.label,
            state: OutputModelState::Ready,
            ownership: item.ownership,
            storage_root: None,
            final_path: None,
            size_bytes: item.size_bytes.unwrap_or(0),
            file_count: item.file_count.unwrap_or(0),
            content_digest,
            latest_task: None,
            created_at: item.created_at,
            updated_at: item.updated_at,
            removed_at: None,
            superseded_at: None,
        };
        Ok(IpcResult::Document(Box::new(OutputDocument::ModelInfo(
            modelship_core::v1::contract::ModelInfoEnvelope {
                schema_version: SchemaVersion::V2,
                kind: modelship_core::v1::contract::ModelInfoKind::Value,
                data: modelship_core::v1::contract::ModelInfoData {
                    scope: OutputScope::Remote,
                    remote_peer_id: Some(peer.node_id),
                    model: detail,
                },
            },
        ))))
    }

    pub(crate) async fn resolve_modelship_pull_target(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        remote_model_id: &ModelId,
        expected_content_digest: Option<&ContentDigest>,
    ) -> Result<ModelshipPullTarget, CliError> {
        let (peer, verified, access_token) = self
            .authenticated_remote_for(registry, remote, &["info", "auth", "catalog"])
            .await?;
        let page: CatalogPage = remote_json_request(
            &verified,
            Method::POST,
            "/api/v1/models/resolve",
            Some(&ResolveRequest {
                query: None,
                model_id: Some(remote_model_id.clone()),
                content_digest: None,
                cursor: None,
                limit: 2,
                expected_set_digest: None,
            }),
            Some(&access_token),
        )
        .await?;
        validate_catalog_page(&page, 2)?;
        let [model] = page.items.as_slice() else {
            return Err(remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the exact remote model lookup did not return one item",
            ));
        };
        if page.next_cursor.is_some() || &model.model_id != remote_model_id {
            return Err(remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer changed the exact remote model selection",
            ));
        }
        let item = remote_catalog_item(&peer, &verified, model.clone())?;
        let content_digest = item.content_digest.ok_or_else(|| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the remote catalog omitted its content digest",
            )
        })?;
        if expected_content_digest.is_some_and(|expected| expected != &content_digest) {
            return Err(remote_error(
                ErrorCode::SourceChanged,
                "the selected remote model no longer has the expected content digest",
            ));
        }
        let name = local_model_name(&item.name).map_err(|error| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                format!("the remote model has an invalid local name: {error}"),
            )
        })?;
        Ok(ModelshipPullTarget {
            remote_peer_id: peer.node_id,
            remote_model_id: remote_model_id.clone(),
            name,
            content_digest,
            source_endpoint: verified.endpoint.url,
            source_ip: verified.observed_ip.to_string(),
            remote_origin: item.remote_origin,
        })
    }

    pub(crate) async fn resolve_modelship_push_peer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
    ) -> Result<NodeId, CliError> {
        let registry = registry.lock().await;
        let (peer, _) = resolve_existing_peer(&registry, remote)?;
        if registry
            .active_client_session(&peer.node_id, &now_timestamp())
            .map_err(registry_cli_error)?
            .is_none()
        {
            return Err(remote_error(
                ErrorCode::AuthRequired,
                "the remote peer has no active local session; run `modelship login`",
            ));
        }
        Ok(peer.node_id)
    }
}

async fn acquire_local_export_permit(
    semaphore: &Arc<Semaphore>,
    stop: &mut watch::Receiver<Option<TaskStatus>>,
) -> Result<Option<OwnedSemaphorePermit>, CliError> {
    if stop.borrow().is_some() {
        return Ok(None);
    }
    tokio::select! {
        permit = Arc::clone(semaphore).acquire_owned() => permit
            .map(Some)
            .map_err(|_| remote_error(ErrorCode::InternalError, "export resource pool was closed")),
        changed = stop.changed() => {
            let _ = changed;
            Ok(None)
        }
    }
}

mod data_client;
mod default_sources;

impl RemoteServer {
    async fn authenticated_remote(
        &self,
        registry: &Arc<Mutex<Registry>>,
        selector: &str,
    ) -> Result<(RemotePeerRecord, VerifiedEndpoint, String), CliError> {
        self.authenticated_remote_for(registry, selector, &["info", "auth", "catalog"])
            .await
    }

    async fn authenticated_remote_for(
        &self,
        registry: &Arc<Mutex<Registry>>,
        selector: &str,
        required_capabilities: &[&str],
    ) -> Result<(RemotePeerRecord, VerifiedEndpoint, String), CliError> {
        let (peer, endpoints, session) = {
            let registry = registry.lock().await;
            let (peer, endpoints) = resolve_existing_peer(&registry, selector)?;
            let session = registry
                .active_client_session(&peer.node_id, &now_timestamp())
                .map_err(registry_cli_error)?
                .ok_or_else(|| {
                    remote_error(
                        ErrorCode::AuthRequired,
                        "the remote peer has no active local session; run `modelship login`",
                    )
                })?;
            (peer, endpoints, session)
        };
        let endpoint_record = preferred_endpoint(&endpoints)?;
        let endpoint = normalize_endpoint(&endpoint_record.normalized_url)?;
        let trust = trust_from_endpoint(endpoint_record)?;
        let verified =
            verify_remote_endpoint(&endpoint, trust, Some(&peer.node_id), required_capabilities)
                .await?;
        let verified_at = now_timestamp();
        let mut refreshed_peer = peer.clone();
        refreshed_peer.last_observed_ip = Some(verified.observed_ip.to_string());
        refreshed_peer.updated_at.clone_from(&verified_at);
        let mut refreshed_endpoint = endpoint_record.clone();
        refreshed_endpoint.trust_mode = verified.trust_mode;
        refreshed_endpoint.trust_ref.clone_from(&verified.trust_ref);
        refreshed_endpoint.tls_spki_sha256 = lower_hex(&verified.tls_spki);
        refreshed_endpoint.last_verified_ip = Some(verified.observed_ip.to_string());
        refreshed_endpoint.verified_at = verified_at;
        registry
            .lock()
            .await
            .upsert_remote_peer_endpoint(&refreshed_peer, &refreshed_endpoint)
            .map_err(registry_cli_error)?;
        let refreshed_peer = registry
            .lock()
            .await
            .remote_peer_by_selector(refreshed_peer.node_id.as_str())
            .map_err(registry_cli_error)?
            .map(|(peer, _)| peer)
            .ok_or_else(|| {
                remote_error(
                    ErrorCode::InternalError,
                    "the authenticated remote peer disappeared after observation update",
                )
            })?;
        let access_ref = session.access_credential_ref.as_deref().ok_or_else(|| {
            remote_error(
                ErrorCode::AuthRequired,
                "the active remote session has no access credential",
            )
        })?;
        let access_token = read_credential(&self.home, access_ref)?;
        Ok((refreshed_peer, verified, access_token))
    }

    pub async fn restore_credentials(
        &self,
        registry: &Arc<Mutex<Registry>>,
    ) -> Result<(), CliError> {
        let initialization = self.identity_initialization.lock().await;
        let loaded = {
            let registry = registry.lock().await;
            Ok::<_, CliError>((
                registry.remote_identity().map_err(registry_cli_error)?,
                registry.server_settings().map_err(registry_cli_error)?,
                registry
                    .client_credential_refs()
                    .map_err(registry_cli_error)?,
            ))
        };
        let (identity, settings, credential_refs) = match loaded {
            Ok(loaded) => loaded,
            Err(error) => {
                drop(initialization);
                self.mark_restore_failed(registry, false, &error).await;
                return Err(error);
            }
        };
        let restored = match (identity.as_ref(), settings.as_ref()) {
            (None, None) => cleanup_unpublished_credentials(&self.home, false, &credential_refs),
            (Some(identity), None) => prepare_remote_directories(&self.home)
                .and_then(|()| prepare_identity(&self.home, Some(identity)).map(drop))
                .and_then(|()| cleanup_unreferenced_credentials(&self.home, &credential_refs)),
            (Some(identity), Some(settings)) => prepare_remote_directories(&self.home)
                .and_then(|()| recover_bootstrap_key_rotation(&self.home, Some(settings)))
                .and_then(|()| prepare_identity(&self.home, Some(identity)).map(drop))
                .and_then(|()| prepare_bootstrap_key(&self.home, Some(settings), None))
                .and_then(|()| load_persisted_tls(&self.home, settings).map(drop))
                .and_then(|()| cleanup_unreferenced_tls(&self.home, Some(settings), None))
                .and_then(|()| cleanup_unreferenced_credentials(&self.home, &credential_refs)),
            _ => Err(server_error(
                ErrorCode::ServerError,
                "persisted server settings are missing their node identity",
            )),
        };
        drop(initialization);
        if let Err(error) = &restored {
            self.mark_restore_failed(registry, settings.is_some(), error)
                .await;
        }
        restored
    }

    pub async fn restore_desired_listener(
        &self,
        registry: &Arc<Mutex<Registry>>,
    ) -> Result<(), CliError> {
        let settings = registry
            .lock()
            .await
            .server_settings()
            .map_err(registry_cli_error)?;
        let Some(settings) = settings else {
            return Ok(());
        };
        if settings.foreground {
            if settings.desired_running || settings.foreground {
                registry
                    .lock()
                    .await
                    .set_server_desired_running(false, false, &now_timestamp())
                    .map_err(registry_cli_error)?;
            }
            return Ok(());
        }
        if !settings.desired_running {
            return Ok(());
        }
        self.start(
            registry,
            ServerStartParams {
                host: Some(settings.host),
                port: Some(settings.port),
                foreground: false,
                bootstrap_key: None,
                tls_cert: None,
                tls_key: None,
            },
            None,
        )
        .await
        .map(|_| ())
    }

    async fn mark_restore_failed(
        &self,
        registry: &Arc<Mutex<Registry>>,
        settings_present: bool,
        error: &CliError,
    ) {
        {
            let mut runtime = self.runtime.lock().await;
            runtime.phase = RuntimePhase::Failed;
            runtime.last_error = Some(error.message.clone());
        }
        if settings_present {
            let _ = registry.lock().await.record_server_error(
                error.code,
                &error.message,
                &now_timestamp(),
            );
        }
    }

    pub async fn shutdown_for_daemon(&self) {
        let mut runtime = self.runtime.lock().await;
        if runtime.running.is_some() {
            runtime.phase = RuntimePhase::Stopping;
            stop_running_listener(&mut runtime).await;
        }
        runtime.phase = RuntimePhase::Stopped;
    }

    pub async fn hold_foreground_lease<R>(
        &self,
        registry: &Arc<Mutex<Registry>>,
        lease_owner: &RequestId,
        reader: &mut R,
    ) -> Result<(), String>
    where
        R: AsyncRead + Unpin,
    {
        let mut lease_cancel = {
            let runtime = self.runtime.lock().await;
            let Some(running) = runtime.running.as_ref() else {
                return Ok(());
            };
            if running.lease_owner.as_ref() != Some(lease_owner) {
                return Ok(());
            }
            running.lease_cancel.subscribe()
        };
        let mut byte = [0_u8; 1];
        tokio::select! {
            _ = lease_cancel.changed() => {}
            _ = reader.read(&mut byte) => {}
        }
        self.release_foreground_lease(registry, lease_owner)
            .await
            .map_err(|error| error.message)
    }

    async fn release_foreground_lease(
        &self,
        registry: &Arc<Mutex<Registry>>,
        lease_owner: &RequestId,
    ) -> Result<(), CliError> {
        let mut runtime = self.runtime.lock().await;
        let owns_running_listener = runtime
            .running
            .as_ref()
            .is_some_and(|running| running.lease_owner.as_ref() == Some(lease_owner));
        if !owns_running_listener {
            return Ok(());
        }
        runtime.phase = RuntimePhase::Stopping;
        stop_running_listener(&mut runtime).await;
        registry
            .lock()
            .await
            .set_server_desired_running(false, false, &now_timestamp())
            .map_err(registry_cli_error)?;
        runtime.phase = RuntimePhase::Stopped;
        runtime.last_error = None;
        Ok(())
    }
}

fn remote_catalog_list_path(cursor: Option<&str>, limit: u16) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    if let Some(cursor) = cursor {
        query.append_pair("cursor", cursor);
    }
    query.append_pair("limit", &limit.to_string());
    format!("/api/v1/models?{}", query.finish())
}

fn normalize_endpoint(value: &str) -> Result<NormalizedEndpoint, CliError> {
    if value.is_empty() || value.len() > 4096 {
        return Err(remote_error(
            ErrorCode::InvalidArgument,
            "remote endpoint must be between 1 and 4096 bytes",
        ));
    }
    let candidate = if value.contains("://") {
        value.to_owned()
    } else {
        format!("https://{value}")
    };
    let url = Url::parse(&candidate).map_err(|error| {
        remote_error(
            ErrorCode::InvalidArgument,
            format!("invalid remote HTTPS endpoint: {error}"),
        )
    })?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/")
    {
        return Err(remote_error(
            ErrorCode::InvalidArgument,
            "remote endpoint must be an https authority without credentials, path, query, or fragment",
        ));
    }
    let host = match url.host() {
        Some(Host::Domain(value)) => {
            let value = value.trim_end_matches('.');
            if value.is_empty() {
                return Err(remote_error(
                    ErrorCode::InvalidArgument,
                    "remote endpoint is missing a host",
                ));
            }
            value.to_ascii_lowercase()
        }
        Some(Host::Ipv4(value)) => value.to_string(),
        Some(Host::Ipv6(value)) => value.to_string(),
        None => {
            return Err(remote_error(
                ErrorCode::InvalidArgument,
                "remote endpoint is missing a host",
            ));
        }
    };
    let port = url.port_or_known_default().ok_or_else(|| {
        remote_error(
            ErrorCode::InvalidArgument,
            "remote endpoint is missing a port",
        )
    })?;
    let authority_host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.clone()
    };
    let normalized = if port == 443 {
        format!("https://{authority_host}")
    } else {
        format!("https://{authority_host}:{port}")
    };
    Ok(NormalizedEndpoint {
        url: normalized,
        host,
        port,
    })
}

fn resolve_remote_target(
    registry: &Registry,
    selector: &str,
) -> Result<ResolvedRemoteTarget, CliError> {
    if let Some((peer, endpoints)) = registry
        .remote_peer_by_selector(selector)
        .map_err(registry_cli_error)?
    {
        let endpoint_record = preferred_endpoint(&endpoints)?.clone();
        let endpoint = normalize_endpoint(&endpoint_record.normalized_url)?;
        return Ok(ResolvedRemoteTarget {
            peer: Some(peer),
            endpoints,
            endpoint_record: Some(endpoint_record),
            endpoint,
        });
    }
    if !selector.contains(['.', ':', '[', ']']) && !selector.starts_with("https://") {
        return Err(remote_error(
            ErrorCode::RemoteNotFound,
            "no configured remote peer matches the requested alias or node ID",
        ));
    }
    let endpoint = normalize_endpoint(selector)?;
    if let Some((peer, endpoints)) = registry
        .remote_peer_by_selector(&endpoint.url)
        .map_err(registry_cli_error)?
    {
        let endpoint_record = endpoints
            .iter()
            .find(|item| item.normalized_url == endpoint.url)
            .cloned()
            .ok_or_else(|| {
                remote_error(
                    ErrorCode::RemoteNotFound,
                    "the configured remote endpoint record is missing",
                )
            })?;
        return Ok(ResolvedRemoteTarget {
            peer: Some(peer),
            endpoints,
            endpoint_record: Some(endpoint_record),
            endpoint,
        });
    }
    Ok(ResolvedRemoteTarget {
        peer: None,
        endpoints: Vec::new(),
        endpoint_record: None,
        endpoint,
    })
}

pub(crate) fn resolve_existing_peer(
    registry: &Registry,
    selector: &str,
) -> Result<(RemotePeerRecord, Vec<RemoteEndpointRecord>), CliError> {
    if let Some(peer) = registry
        .remote_peer_by_selector(selector)
        .map_err(registry_cli_error)?
    {
        return Ok(peer);
    }
    let normalized = normalize_endpoint(selector).ok();
    if let Some(normalized) = normalized
        && let Some(peer) = registry
            .remote_peer_by_selector(&normalized.url)
            .map_err(registry_cli_error)?
    {
        return Ok(peer);
    }
    Err(remote_error(
        ErrorCode::RemoteNotFound,
        "no configured remote peer matches the requested selector",
    ))
}

fn preferred_endpoint(
    endpoints: &[RemoteEndpointRecord],
) -> Result<&RemoteEndpointRecord, CliError> {
    endpoints
        .iter()
        .find(|endpoint| endpoint.preferred)
        .or_else(|| endpoints.first())
        .ok_or_else(|| {
            remote_error(
                ErrorCode::RemoteNotFound,
                "the remote peer has no verified connection endpoint",
            )
        })
}

fn client_trust(
    fingerprint: Option<&str>,
    ca_file: Option<&Path>,
    persisted: Option<&RemoteEndpointRecord>,
) -> Result<ClientTrust, CliError> {
    match (fingerprint, ca_file) {
        (Some(value), None) => decode_lower_hex_32(value)
            .map(ClientTrust::PinnedSpki)
            .ok_or_else(|| {
                remote_error(
                    ErrorCode::InvalidArgument,
                    "TLS fingerprint must be 64 lowercase hexadecimal characters",
                )
            }),
        (None, Some(path)) => Ok(ClientTrust::PrivateCa(path.to_path_buf())),
        (Some(_), Some(_)) => Err(remote_error(
            ErrorCode::InvalidArgument,
            "TLS fingerprint and CA file are mutually exclusive",
        )),
        (None, None) => persisted.map_or(Ok(ClientTrust::Discover), trust_from_endpoint),
    }
}

fn trust_from_endpoint(endpoint: &RemoteEndpointRecord) -> Result<ClientTrust, CliError> {
    match endpoint.trust_mode {
        EndpointTrustMode::PublicPki => Ok(ClientTrust::PublicPki),
        EndpointTrustMode::PrivateCa => endpoint
            .trust_ref
            .as_ref()
            .map(PathBuf::from)
            .map(ClientTrust::PrivateCa)
            .ok_or_else(|| {
                remote_error(
                    ErrorCode::TlsVerificationFailed,
                    "the persisted private CA reference is missing",
                )
            }),
        EndpointTrustMode::PinnedSpki => endpoint
            .trust_ref
            .as_deref()
            .and_then(decode_lower_hex_32)
            .map(ClientTrust::PinnedSpki)
            .ok_or_else(|| {
                remote_error(
                    ErrorCode::TlsVerificationFailed,
                    "the persisted TLS fingerprint is invalid",
                )
            }),
    }
}

fn client_config(trust: &ClientTrust) -> Result<Arc<ClientConfig>, CliError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|error| {
            remote_error(
                ErrorCode::TlsVerificationFailed,
                format!("cannot configure TLS protocol versions: {error}"),
            )
        })?;
    let config = match trust {
        ClientTrust::Discover => {
            return Err(remote_error(
                ErrorCode::InternalError,
                "unresolved TLS discovery mode reached the HTTP client",
            ));
        }
        ClientTrust::PublicPki => {
            let mut roots = RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        ClientTrust::PrivateCa(path) => {
            let bytes = read_regular_file(path, MAX_CERTIFICATE_BYTES, "private CA certificate")?;
            let certificates = CertificateDer::pem_slice_iter(&bytes)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| {
                    remote_error(
                        ErrorCode::TlsVerificationFailed,
                        format!("cannot parse private CA certificate: {error}"),
                    )
                })?;
            if certificates.is_empty() {
                return Err(remote_error(
                    ErrorCode::TlsVerificationFailed,
                    "private CA file contains no certificate",
                ));
            }
            let mut roots = RootCertStore::empty();
            for certificate in certificates {
                roots.add(certificate).map_err(|error| {
                    remote_error(
                        ErrorCode::TlsVerificationFailed,
                        format!("cannot trust private CA certificate: {error}"),
                    )
                })?;
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        ClientTrust::PinnedSpki(expected_spki) => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SpkiServerVerifier {
                expected_spki: Some(*expected_spki),
                provider,
            }))
            .with_no_client_auth(),
        ClientTrust::Probe => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SpkiServerVerifier {
                expected_spki: None,
                provider,
            }))
            .with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

fn certificate_spki(certificate: &CertificateDer<'_>) -> Result<[u8; 32], String> {
    let (_, parsed) =
        parse_x509_certificate(certificate.as_ref()).map_err(|error| error.to_string())?;
    Ok(Sha256::digest(parsed.tbs_certificate.subject_pki.raw).into())
}

async fn verify_remote_endpoint(
    endpoint: &NormalizedEndpoint,
    trust: ClientTrust,
    expected_node_id: Option<&NodeId>,
    required_capabilities: &[&str],
) -> Result<VerifiedEndpoint, CliError> {
    if matches!(trust, ClientTrust::Discover) {
        match fetch_and_verify_info(
            endpoint,
            ClientTrust::PublicPki,
            expected_node_id,
            required_capabilities,
        )
        .await
        {
            Ok(verified) => return Ok(verified),
            Err(public_error)
                if matches!(
                    public_error.code,
                    ErrorCode::TlsVerificationFailed | ErrorCode::NetworkError
                ) => {}
            Err(error) => return Err(error),
        }
        let probed = fetch_and_verify_info(
            endpoint,
            ClientTrust::Probe,
            expected_node_id,
            required_capabilities,
        )
        .await?;
        let mut error = remote_error(
            ErrorCode::TlsTrustRequired,
            "the endpoint certificate requires an explicit SPKI fingerprint or CA trust",
        );
        error
            .details
            .insert("endpoint".to_owned(), json!(endpoint.url));
        error.details.insert(
            "tls_spki_sha256".to_owned(),
            json!(lower_hex(&probed.tls_spki)),
        );
        error
            .details
            .insert("node_id".to_owned(), json!(probed.info.node_id));
        return Err(error);
    }
    fetch_and_verify_info(endpoint, trust, expected_node_id, required_capabilities).await
}

async fn fetch_and_verify_info(
    endpoint: &NormalizedEndpoint,
    trust: ClientTrust,
    expected_node_id: Option<&NodeId>,
    required_capabilities: &[&str],
) -> Result<VerifiedEndpoint, CliError> {
    let mut nonce = [0_u8; 32];
    getrandom::fill(&mut nonce).map_err(|error| {
        remote_error(
            ErrorCode::InternalError,
            format!("cannot generate an info proof nonce: {error}"),
        )
    })?;
    let nonce_text = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(nonce);
    let path = format!("/api/v1/info?nonce={nonce_text}");
    let (response, observed_ip, actual_spki) =
        remote_control_http(endpoint, &trust, None, Method::GET, &path, None, None).await?;
    let response: InfoResponse = decode_remote_control_response(&response)?;
    verify_info_response(
        &response,
        nonce,
        &nonce_text,
        actual_spki,
        expected_node_id,
        required_capabilities,
    )?;
    let (trust_mode, trust_ref) = match &trust {
        ClientTrust::PublicPki => (EndpointTrustMode::PublicPki, None),
        ClientTrust::PrivateCa(path) => (
            EndpointTrustMode::PrivateCa,
            Some(path.to_string_lossy().into_owned()),
        ),
        ClientTrust::PinnedSpki(value) => (EndpointTrustMode::PinnedSpki, Some(lower_hex(value))),
        ClientTrust::Probe => (EndpointTrustMode::PinnedSpki, Some(lower_hex(&actual_spki))),
        ClientTrust::Discover => unreachable!("discovery is resolved before fetching info"),
    };
    Ok(VerifiedEndpoint {
        endpoint: endpoint.clone(),
        observed_ip,
        tls_spki: actual_spki,
        trust_mode,
        trust_ref,
        trust,
        info: response,
    })
}

mod download_stream;
mod upload_stream;

async fn connect_remote_tcp(endpoint: &NormalizedEndpoint) -> Result<TcpStream, CliError> {
    let connect = TcpStream::connect((endpoint.host.as_str(), endpoint.port));
    let stream = timeout(CONNECT_TIMEOUT, connect)
        .await
        .map_err(|_| remote_error(ErrorCode::NetworkError, "remote connection timed out"))?
        .map_err(|error| {
            remote_error(
                ErrorCode::NetworkError,
                format!("cannot connect to remote endpoint: {error}"),
            )
        })?;
    Ok(stream)
}

async fn connect_remote_tls(
    endpoint: &NormalizedEndpoint,
    stream: TcpStream,
    trust: &ClientTrust,
    expected_spki: Option<[u8; 32]>,
) -> Result<(tokio_rustls::client::TlsStream<TcpStream>, [u8; 32]), CliError> {
    let server_name = ServerName::try_from(endpoint.host.clone()).map_err(|error| {
        remote_error(
            ErrorCode::TlsVerificationFailed,
            format!("invalid TLS server name: {error}"),
        )
    })?;
    let tls = TlsConnector::from(client_config(trust)?).connect(server_name, stream);
    let tls = timeout(TLS_HANDSHAKE_TIMEOUT, tls)
        .await
        .map_err(|_| remote_error(ErrorCode::TlsVerificationFailed, "TLS handshake timed out"))?
        .map_err(|error| {
            remote_error(
                ErrorCode::TlsVerificationFailed,
                format!("TLS verification failed: {error}"),
            )
        })?;
    let certificate = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| {
            remote_error(
                ErrorCode::TlsVerificationFailed,
                "the TLS peer did not provide a leaf certificate",
            )
        })?;
    let actual_spki = certificate_spki(certificate).map_err(|error| {
        remote_error(
            ErrorCode::TlsVerificationFailed,
            format!("cannot inspect the TLS leaf SPKI: {error}"),
        )
    })?;
    if expected_spki.is_some_and(|expected| !bool::from(expected.ct_eq(&actual_spki))) {
        return Err(remote_error(
            ErrorCode::TlsVerificationFailed,
            "the TLS leaf SPKI changed before credentials could be sent",
        ));
    }
    Ok((tls, actual_spki))
}

#[allow(clippy::too_many_lines)]
async fn remote_control_http(
    endpoint: &NormalizedEndpoint,
    trust: &ClientTrust,
    expected_spki: Option<[u8; 32]>,
    method: Method,
    path: &str,
    body: Option<Vec<u8>>,
    authorization: Option<&str>,
) -> Result<(RemoteControlResponse, IpAddr, [u8; 32]), CliError> {
    let stream = connect_remote_tcp(endpoint).await?;
    let observed_ip = stream
        .peer_addr()
        .map_err(|error| {
            remote_error(
                ErrorCode::NetworkError,
                format!("cannot inspect remote connection address: {error}"),
            )
        })?
        .ip();
    let (tls, actual_spki) = connect_remote_tls(endpoint, stream, trust, expected_spki).await?;
    let (mut sender, connection) =
        client_http1::handshake(TokioIo::new(tls))
            .await
            .map_err(|error| {
                remote_error(
                    ErrorCode::NetworkError,
                    format!("cannot start the remote HTTP connection: {error}"),
                )
            })?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let body = body.unwrap_or_default();
    let authority = endpoint.url.trim_start_matches("https://");
    let mut builder = HyperRequest::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, authority)
        .header(header::ACCEPT, "application/json");
    if !body.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    if let Some(token) = authorization {
        let value = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
            remote_error(
                ErrorCode::AuthInvalid,
                "the persisted access token is invalid",
            )
        })?;
        builder = builder.header(header::AUTHORIZATION, value);
    }
    let request = builder
        .body(Full::new(Bytes::from(body)))
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("cannot build remote HTTP request: {error}"),
            )
        })?;
    let response = timeout(CONTROL_REQUEST_TIMEOUT, sender.send_request(request))
        .await
        .map_err(|_| remote_error(ErrorCode::NetworkError, "remote control request timed out"))?
        .map_err(|error| {
            remote_error(
                ErrorCode::NetworkError,
                format!("remote control request failed: {error}"),
            )
        })?;
    let status = response.status();
    let collected = timeout(
        CONTROL_REQUEST_TIMEOUT,
        http_body_util::Limited::new(response.into_body(), 1024 * 1024).collect(),
    )
    .await
    .map_err(|_| remote_error(ErrorCode::NetworkError, "remote response body timed out"))?
    .map_err(|error| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            format!("cannot read bounded remote response: {error}"),
        )
    })?;
    Ok((
        RemoteControlResponse {
            status,
            body: collected.to_bytes(),
        },
        observed_ip,
        actual_spki,
    ))
}

async fn remote_json_request<B: Serialize, R: for<'de> Deserialize<'de>>(
    verified: &VerifiedEndpoint,
    method: Method,
    path: &str,
    body: Option<&B>,
    authorization: Option<&str>,
) -> Result<R, CliError> {
    let body = body.map(serde_json::to_vec).transpose().map_err(|error| {
        remote_error(
            ErrorCode::InternalError,
            format!("cannot encode remote request: {error}"),
        )
    })?;
    let (response, _, _) = remote_control_http(
        &verified.endpoint,
        &verified.trust,
        Some(verified.tls_spki),
        method,
        path,
        body,
        authorization,
    )
    .await?;
    decode_remote_control_response(&response)
}

fn decode_remote_control_response<R: for<'de> Deserialize<'de>>(
    response: &RemoteControlResponse,
) -> Result<R, CliError> {
    if response.status.is_success() {
        return serde_json::from_slice(&response.body).map_err(|error| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                format!("the peer returned invalid JSON: {error}"),
            )
        });
    }
    let decoded = serde_json::from_slice::<RemoteErrorEnvelope>(&response.body).map_err(|_| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            format!(
                "the peer returned HTTP {} without a valid error document",
                response.status
            ),
        )
    })?;
    Err(remote_error_from_envelope(decoded))
}

fn remote_error_from_envelope(decoded: RemoteErrorEnvelope) -> CliError {
    if decoded.api_version != "1"
        || decoded.error.message.is_empty()
        || decoded.error.retry_after_seconds == Some(0)
        || decoded.error.retryable != decoded.error.code.default_retryable()
    {
        return remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid remote error document",
        );
    }
    let mut details = decoded.error.details;
    if let Some(seconds) = decoded.error.retry_after_seconds {
        details.insert("retry_after_seconds".to_owned(), json!(seconds));
    }
    CliError {
        code: decoded.error.code,
        message: decoded.error.message,
        retryable: decoded.error.retryable,
        action: None,
        details,
    }
}

fn decode_embedded_remote_error(
    document: Option<&Value>,
    operation: &str,
) -> Result<CliError, CliError> {
    let document = document.ok_or_else(|| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            format!("the failed {operation} omitted its error document"),
        )
    })?;
    Ok(serde_json::from_value(document.clone()).map_or_else(
        |_| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                format!(
                    "the peer returned HTTP {} without a valid error document",
                    StatusCode::UNPROCESSABLE_ENTITY
                ),
            )
        },
        remote_error_from_envelope,
    ))
}

fn verify_info_response(
    response: &InfoResponse,
    nonce: [u8; 32],
    nonce_text: &str,
    actual_spki: [u8; 32],
    expected_node_id: Option<&NodeId>,
    required_capabilities: &[&str],
) -> Result<(), CliError> {
    let public_key = decode_lower_hex_32(&response.node_public_key).ok_or_else(|| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid node public key",
        )
    })?;
    let known_capabilities = ["info", "auth", "catalog", "export", "download", "upload"];
    let unique_capabilities = response.capabilities.iter().collect::<BTreeSet<_>>();
    if response.api_version != "1"
        || response.nonce != nonce_text
        || response.tls_spki_sha256 != lower_hex(&actual_spki)
        || node_id_for_public_key(public_key) != response.node_id
        || response.key_generation == 0
        || unique_capabilities.len() != response.capabilities.len()
        || response
            .capabilities
            .iter()
            .any(|value| !known_capabilities.contains(&value.as_str()))
        || required_capabilities
            .iter()
            .any(|required| !response.capabilities.iter().any(|value| value == required))
    {
        return Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer info document does not match the frozen remote API",
        ));
    }
    if expected_node_id.is_some_and(|expected| expected != &response.node_id) {
        return Err(remote_error(
            ErrorCode::RemoteIdentityChanged,
            "the endpoint proof identifies a different ModelShip node",
        ));
    }
    let expires = parse_timestamp(&response.expires_at, "info proof expiry")?;
    let now = OffsetDateTime::now_utc();
    if expires < now - time::Duration::seconds(30)
        || expires > now + time::Duration::seconds(INFO_PROOF_TTL_SECONDS + 30)
    {
        return Err(remote_error(
            ErrorCode::TlsVerificationFailed,
            "the peer info proof is expired or has an invalid lifetime",
        ));
    }
    let expires_seconds = u64::try_from(expires.unix_timestamp()).map_err(|_| {
        remote_error(
            ErrorCode::TlsVerificationFailed,
            "the peer info proof expiry is invalid",
        )
    })?;
    let proof = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(&response.proof)
        .ok()
        .and_then(|bytes| Signature::from_slice(&bytes).ok())
        .ok_or_else(|| {
            remote_error(
                ErrorCode::TlsVerificationFailed,
                "the peer info signature is invalid",
            )
        })?;
    let verifying_key = VerifyingKey::from_bytes(&public_key).map_err(|_| {
        remote_error(
            ErrorCode::TlsVerificationFailed,
            "the peer node public key is invalid",
        )
    })?;
    let message = info_proof_message(
        public_key,
        actual_spki,
        nonce,
        response.key_generation,
        expires_seconds,
    );
    verifying_key.verify(&message, &proof).map_err(|_| {
        remote_error(
            ErrorCode::TlsVerificationFailed,
            "the peer info proof signature did not verify",
        )
    })
}

fn info_proof_message(
    server_public_key: [u8; 32],
    tls_spki: [u8; 32],
    nonce: [u8; 32],
    key_generation: u64,
    expires_seconds: u64,
) -> Vec<u8> {
    let node_digest: [u8; 32] = Sha256::digest(server_public_key).into();
    let mut message = Vec::with_capacity(256);
    message.extend_from_slice(b"MSRP");
    message.push(1);
    message.push(1);
    message.extend_from_slice(&8_u16.to_be_bytes());
    append_proof_field(&mut message, 1, b"modelship.remote.info");
    append_proof_field(&mut message, 2, &1_u16.to_be_bytes());
    append_proof_field(&mut message, 3, &nonce);
    append_proof_field(&mut message, 4, &node_digest);
    append_proof_field(&mut message, 5, &server_public_key);
    append_proof_field(&mut message, 6, &tls_spki);
    append_proof_field(&mut message, 7, &key_generation.to_be_bytes());
    append_proof_field(&mut message, 8, &expires_seconds.to_be_bytes());
    message
}

fn validate_challenge(
    verified: &VerifiedEndpoint,
    challenge: &ChallengeResponse,
) -> Result<(), CliError> {
    let expires = parse_timestamp(&challenge.expires_at, "challenge expiry")?;
    let now = OffsetDateTime::now_utc();
    if challenge.api_version != "1"
        || challenge.server_node_id != verified.info.node_id
        || challenge.tls_spki_sha256 != lower_hex(&verified.tls_spki)
        || challenge.key_generation != verified.info.key_generation
        || !valid_remote_ulid(&challenge.challenge_id, "chl_")
        || expires < now - time::Duration::seconds(30)
        || expires > now + time::Duration::seconds(AUTH_CHALLENGE_TTL_SECONDS + 30)
    {
        return Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid authentication challenge",
        ));
    }
    decode_base64_32(&challenge.nonce, "challenge nonce").map(drop)
}

fn valid_remote_ulid(value: &str, prefix: &str) -> bool {
    let Some(suffix) = value.strip_prefix(prefix) else {
        return false;
    };
    suffix.len() == 26
        && suffix
            .as_bytes()
            .first()
            .is_some_and(|character| matches!(character, b'0'..=b'7'))
        && suffix.bytes().all(|character| {
            matches!(
                character,
                b'0'..=b'9'
                    | b'A'..=b'H'
                    | b'J'..=b'K'
                    | b'M'..=b'N'
                    | b'P'..=b'T'
                    | b'V'..=b'Z'
            )
        })
        && Ulid::from_string(suffix).is_ok()
}

fn validate_catalog_page(page: &CatalogPage, requested_limit: u16) -> Result<(), CliError> {
    let invalid = || {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid remote catalog page",
        )
    };
    if page.api_version != "1"
        || page.items.len() > usize::from(requested_limit.min(256))
        || decode_lower_hex_32(&page.set_digest).is_none()
        || page.next_cursor.as_deref().is_some_and(str::is_empty)
    {
        return Err(invalid());
    }
    let mut previous = None;
    for model in &page.items {
        if previous.is_some_and(|previous: &modelship_core::v1::domain::ModelId| {
            previous >= &model.model_id
        }) || model.name.is_empty()
            || model.name.chars().count() > 128
            || decode_lower_hex_32(&model.content_digest).is_none()
            || model.resolved_revision.is_empty()
            || !(1..=100_000).contains(&model.file_count)
        {
            return Err(invalid());
        }
        if let Some(origin) = model.origin.as_ref() {
            let Value::Object(fields) = origin else {
                return Err(invalid());
            };
            let encoded = serde_json::to_vec(origin).map_err(|_| invalid())?;
            if fields.len() > 8 || encoded.len() > 4 * 1024 {
                return Err(invalid());
            }
        }
        previous = Some(&model.model_id);
    }
    Ok(())
}

mod export_validation;

pub(crate) use data_client::transfer_status_failure;
pub(crate) use export_validation::export_status_failure;

fn remote_catalog_filter_digest(filter_key: &str) -> String {
    lower_hex(&Sha256::digest(filter_key.as_bytes()))
}

fn decode_remote_catalog_page_cursor(
    cursor: Option<&str>,
    peer: &RemotePeerRecord,
    filter_key: &str,
) -> Result<Option<RemoteCatalogPageCursor>, CliError> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<RemoteCatalogPageCursor>(&bytes).ok())
        .filter(|decoded| {
            decoded.peer_node_id == peer.node_id
                && decoded.peer_catalog_generation == peer.catalog_generation
                && !decoded.remote_cursor.is_empty()
                && decode_lower_hex_32(&decoded.set_digest).is_some()
                && decoded.filter_digest == remote_catalog_filter_digest(filter_key)
        })
        .ok_or_else(|| {
            remote_error(
                ErrorCode::InvalidCursor,
                "the remote catalog cursor no longer matches the peer display context",
            )
        })?;
    Ok(Some(decoded))
}

fn encode_remote_catalog_page_cursor(cursor: &RemoteCatalogPageCursor) -> Result<String, CliError> {
    serde_json::to_vec(cursor)
        .map(|bytes| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("cannot encode remote catalog cursor: {error}"),
            )
        })
}

fn validate_remote_catalog_set(
    page: &CatalogPage,
    expected_set_digest: Option<&str>,
) -> Result<(), CliError> {
    if expected_set_digest.is_some_and(|expected| expected != page.set_digest) {
        return Err(remote_error(
            ErrorCode::InvalidCursor,
            "the remote catalog result set changed while paging",
        ));
    }
    Ok(())
}

fn remote_resolve_filter_key(params: &RemoteQueryParams) -> Result<String, CliError> {
    match (
        params.query.as_deref(),
        params.model_id.as_ref(),
        params.content_digest.as_ref(),
    ) {
        (Some(query), None, None) if !query.is_empty() => Ok(format!("query:{query}")),
        (None, Some(model_id), None) => Ok(format!("model_id:{model_id}")),
        (None, None, Some(content_digest)) => Ok(format!("content_digest:{content_digest}")),
        _ => Err(remote_error(
            ErrorCode::InvalidArgument,
            "remote model resolve requires exactly one non-empty selector",
        )),
    }
}

fn decode_base64_32(value: &str, label: &str) -> Result<[u8; 32], CliError> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                format!("the peer returned an invalid {label}"),
            )
        })
}

fn parse_timestamp(value: &str, label: &str) -> Result<OffsetDateTime, CliError> {
    OffsetDateTime::parse(value, &Rfc3339).map_err(|error| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            format!("the peer returned an invalid {label}: {error}"),
        )
    })
}

fn resolve_credential_ref(home: &Path, reference: &str) -> Result<PathBuf, CliError> {
    let suffix = reference
        .strip_prefix(&format!("{CREDENTIAL_DIRECTORY}/"))
        .filter(|suffix| !suffix.is_empty() && !suffix.contains('/'))
        .ok_or_else(|| {
            remote_error(
                ErrorCode::ServerError,
                "persisted remote credential reference is invalid",
            )
        })?;
    if !(suffix.ends_with(".access") || suffix.ends_with(".revoke")) {
        return Err(remote_error(
            ErrorCode::ServerError,
            "persisted remote credential type is invalid",
        ));
    }
    resolve_safe_ref(home, reference)
}

fn read_credential(home: &Path, reference: &str) -> Result<String, CliError> {
    let path = resolve_credential_ref(home, reference)?;
    let bytes = read_private_file(&path, 1024, "remote credential")?;
    String::from_utf8(bytes).map_err(|_| {
        remote_error(
            ErrorCode::ServerError,
            "persisted remote credential is not UTF-8",
        )
    })
}

fn remove_optional_file(path: Option<&Path>) -> Result<(), CliError> {
    let Some(path) = path else {
        return Ok(());
    };
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(file_error("remove remote credential", path, error)),
    }
}

async fn revoke_remote_session(
    peer: &RemotePeerRecord,
    endpoints: &[RemoteEndpointRecord],
    session_id: &str,
    revoke_token: &str,
) -> Result<(), CliError> {
    let endpoint_record = preferred_endpoint(endpoints)?;
    let endpoint = normalize_endpoint(&endpoint_record.normalized_url)?;
    let trust = trust_from_endpoint(endpoint_record)?;
    let verified = verify_remote_endpoint(
        &endpoint,
        trust,
        Some(&peer.node_id),
        &["info", "auth", "catalog"],
    )
    .await?;
    let response: RevokeResponse = remote_json_request(
        &verified,
        Method::POST,
        "/api/v1/auth/revoke",
        Some(&RevokeRequest {
            session_id: session_id.to_owned(),
            revoke_token: revoke_token.to_owned(),
        }),
        None,
    )
    .await?;
    if response.api_version != "1"
        || response.session_id != session_id
        || !matches!(
            response.result.as_str(),
            "revoked" | "already_revoked" | "expired"
        )
    {
        return Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid revocation result",
        ));
    }
    Ok(())
}

fn remote_peer_output(
    registry: &Registry,
    node_id: &NodeId,
    now: &str,
) -> Result<RemotePeer, CliError> {
    let (peer, endpoints) = registry
        .remote_peer_by_selector(node_id.as_str())
        .map_err(registry_cli_error)?
        .ok_or_else(|| {
            remote_error(
                ErrorCode::RemoteNotFound,
                "the configured remote peer no longer exists",
            )
        })?;
    let sessions = registry
        .client_sessions_for_peer(&peer.node_id)
        .map_err(registry_cli_error)?;
    let active = sessions
        .iter()
        .rev()
        .find(|session| !session.disabled && session.expires_at.as_str() > now);
    let pending = sessions
        .iter()
        .rev()
        .find(|session| session.revocation_state == ClientRevocationState::Pending);
    let last = sessions.last();
    let (session_state, session_expires_at, server_revocation) = if let Some(session) = active {
        (
            RemoteSessionState::Active,
            Some(session.expires_at.clone()),
            ServerRevocationState::NotNeeded,
        )
    } else if let Some(session) = pending {
        (
            RemoteSessionState::PendingRevocation,
            Some(session.expires_at.clone()),
            ServerRevocationState::Pending,
        )
    } else if let Some(session) = last {
        let expired = session.expires_at.as_str() <= now
            || session.revocation_state == ClientRevocationState::Expired;
        (
            if expired {
                RemoteSessionState::Expired
            } else {
                RemoteSessionState::Revoked
            },
            Some(session.expires_at.clone()),
            ServerRevocationState::Revoked,
        )
    } else {
        (
            RemoteSessionState::None,
            None,
            ServerRevocationState::NotNeeded,
        )
    };
    let display = peer
        .alias
        .clone()
        .or_else(|| peer.last_observed_ip.clone())
        .unwrap_or_else(|| {
            let suffix = peer
                .node_id
                .as_str()
                .strip_prefix("node_")
                .unwrap_or(peer.node_id.as_str());
            format!("unknown({})", &suffix[..suffix.len().min(12)])
        });
    Ok(RemotePeer {
        node_id: peer.node_id,
        alias: peer.alias,
        display,
        session_state,
        session_expires_at,
        server_revocation,
        catalog_generation: peer.catalog_generation,
        endpoints: endpoints
            .into_iter()
            .map(|endpoint| RemoteEndpoint {
                url: endpoint.normalized_url,
                preferred: endpoint.preferred,
                trust_mode: endpoint.trust_mode,
                tls_spki_sha256: endpoint.tls_spki_sha256,
                last_verified_ip: endpoint.last_verified_ip,
                verified_at: endpoint.verified_at,
            })
            .collect(),
    })
}

fn remote_peer_set_digest(peers: &[(RemotePeerRecord, Vec<RemoteEndpointRecord>)]) -> String {
    let mut digest = Sha256::new();
    for (peer, endpoints) in peers {
        digest.update(peer.node_id.as_str().as_bytes());
        digest.update([0]);
        digest.update(peer.alias.as_deref().unwrap_or_default().as_bytes());
        digest.update([0]);
        digest.update(
            peer.last_observed_ip
                .as_deref()
                .unwrap_or_default()
                .as_bytes(),
        );
        digest.update([0]);
        digest.update(peer.catalog_generation.to_be_bytes());
        for endpoint in endpoints {
            digest.update(endpoint.normalized_url.as_bytes());
            digest.update([u8::from(endpoint.preferred)]);
            digest.update(endpoint.tls_spki_sha256.as_bytes());
        }
    }
    lower_hex(&digest.finalize())
}

fn decode_peer_cursor(
    cursor: Option<&str>,
    digest: &str,
    peers: &[(RemotePeerRecord, Vec<RemoteEndpointRecord>)],
) -> Result<usize, CliError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<PeerPageCursor>(&bytes).ok())
        .ok_or_else(|| remote_error(ErrorCode::InvalidCursor, "remote list cursor is invalid"))?;
    if decoded.set_digest != digest {
        return Err(remote_error(
            ErrorCode::InvalidCursor,
            "remote list cursor no longer matches the peer display generation",
        ));
    }
    peers
        .iter()
        .position(|(peer, _)| peer.node_id == decoded.last_node_id)
        .map(|position| position + 1)
        .ok_or_else(|| {
            remote_error(
                ErrorCode::InvalidCursor,
                "remote list cursor position no longer exists",
            )
        })
}

fn encode_peer_cursor(cursor: &PeerPageCursor) -> Result<String, CliError> {
    serde_json::to_vec(cursor)
        .map(|bytes| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("cannot encode remote list cursor: {error}"),
            )
        })
}

#[allow(clippy::too_many_lines)]
fn remote_catalog_item(
    peer: &RemotePeerRecord,
    verified: &VerifiedEndpoint,
    model: CatalogModel,
) -> Result<ModelListItem, CliError> {
    let display = peer
        .alias
        .clone()
        .unwrap_or_else(|| verified.observed_ip.to_string());
    let origin = model.origin.as_ref();
    let latest_task_id = origin
        .and_then(|value| value.get("latest_task_id"))
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<modelship_core::v1::domain::TaskId>().ok())
        .or_else(|| {
            model
                .model_id
                .as_str()
                .strip_prefix("mdl_")
                .and_then(|suffix| format!("tsk_{suffix}").parse().ok())
        })
        .ok_or_else(|| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the remote catalog item cannot provide a stable task identity",
            )
        })?;
    let timestamp = remote_model_timestamp(&model.model_id)?;
    let created_at = origin
        .and_then(|value| value.get("created_at"))
        .and_then(Value::as_str)
        .unwrap_or(&timestamp)
        .to_owned();
    let updated_at = origin
        .and_then(|value| value.get("updated_at"))
        .and_then(Value::as_str)
        .unwrap_or(&created_at)
        .to_owned();
    parse_timestamp(&created_at, "remote model creation timestamp")?;
    parse_timestamp(&updated_at, "remote model update timestamp")?;
    let remote_origin = origin.and_then(|value| {
        let source = value
            .get("source")
            .cloned()
            .and_then(|value| serde_json::from_value::<ModelSource>(value).ok())?;
        let name = value
            .get("name")
            .or_else(|| value.get("repo"))
            .and_then(Value::as_str)
            .unwrap_or(&model.name)
            .to_owned();
        let resolved_revision = value
            .get("resolved_revision")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let source_peer_id = value
            .get("source_peer_id")
            .cloned()
            .and_then(|value| serde_json::from_value::<Option<NodeId>>(value).ok())
            .flatten();
        let description = value
            .get("description")
            .and_then(Value::as_str)
            .map_or_else(
                || format!("direct source reported by {display}"),
                str::to_owned,
            );
        Some(RemoteOrigin {
            source,
            name,
            resolved_revision,
            source_peer_id,
            description,
        })
    });
    let content_digest = model
        .content_digest
        .parse::<ContentDigest>()
        .map_err(|error| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                format!("the remote catalog returned an invalid content digest: {error}"),
            )
        })?;
    Ok(ModelListItem {
        model_id: Some(model.model_id),
        latest_task_id,
        name: model.name,
        source: ModelSource::Modelship,
        source_display: display,
        source_peer_id: Some(peer.node_id.clone()),
        source_alias: peer.alias.clone(),
        source_ip: Some(verified.observed_ip.to_string()),
        source_endpoint: Some(verified.endpoint.url.clone()),
        remote_origin,
        requested_revision: None,
        resolved_revision: Some(model.resolved_revision),
        content_digest: Some(content_digest),
        label: None,
        state: ModelAvailability::Ready,
        ownership: modelship_core::v1::domain::Ownership::Managed,
        storage_root: None,
        final_path: None,
        size_bytes: Some(model.size_bytes),
        file_count: Some(model.file_count),
        progress: Progress {
            bytes_total: Some(model.size_bytes),
            bytes_completed: model.size_bytes,
            files_total: Some(model.file_count),
            files_completed: model.file_count,
            speed_bytes_per_second: None,
            eta_seconds: None,
            percent: Some(100.0),
            current_file: None,
        },
        created_at,
        updated_at,
        removed_at: None,
        superseded_at: None,
    })
}

fn remote_model_timestamp(
    model_id: &modelship_core::v1::domain::ModelId,
) -> Result<String, CliError> {
    let suffix = model_id.as_str().strip_prefix("mdl_").ok_or_else(|| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the remote catalog returned an invalid model ID",
        )
    })?;
    let ulid = Ulid::from_string(suffix).map_err(|_| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the remote catalog returned an invalid model ID",
        )
    })?;
    let milliseconds = ulid.timestamp_ms();
    let seconds = i64::try_from(milliseconds / 1_000).map_err(|_| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the remote model timestamp is out of range",
        )
    })?;
    let timestamp = OffsetDateTime::from_unix_timestamp(seconds)
        .and_then(|value| value.replace_millisecond((milliseconds % 1_000) as u16))
        .map_err(|_| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the remote model timestamp is out of range",
            )
        })?;
    Ok(format_timestamp(timestamp))
}

async fn stop_running_listener(runtime: &mut RemoteRuntime) {
    let Some(running) = runtime.running.take() else {
        return;
    };
    running.export_cancel.store(true, Ordering::Release);
    running.active_export_streams.cancel_all();
    running.receive_cancel.store(true, Ordering::Release);
    running.active_receive_streams.cancel_all();
    let _ = running.lease_cancel.send(true);
    let _ = running.shutdown.send(true);
    let _ = timeout(Duration::from_secs(10), running.task).await;
}

fn refresh_finished_listener(runtime: &mut RemoteRuntime) {
    if runtime
        .running
        .as_ref()
        .is_some_and(|running| running.task.is_finished())
    {
        runtime.running = None;
        runtime.phase = RuntimePhase::Failed;
        runtime.last_error = Some("HTTPS listener stopped unexpectedly".to_owned());
    }
}

fn ensure_running_request_matches(
    home: &Path,
    running: &RunningListener,
    params: &ServerStartParams,
    lease_owner: Option<&RequestId>,
) -> Result<(), CliError> {
    let expected_host = canonical_host(
        params
            .host
            .as_deref()
            .unwrap_or(running.settings.host.as_str()),
    )?;
    let expected_port = params.port.unwrap_or(running.settings.port);
    let foreground_matches = params.foreground == running.settings.foreground
        && (!params.foreground || running.lease_owner.as_ref() == lease_owner);
    let address_matches = expected_host.to_string() == running.settings.host
        && expected_port == running.settings.port;
    let tls_matches = requested_tls_matches(home, &running.settings, params)?;
    let key_matches = match params.bootstrap_key.as_deref() {
        Some(requested) => {
            validate_bootstrap_key(requested)?;
            let current = read_bootstrap_key(home, &running.settings.bootstrap_key_ref)?;
            bool::from(current.as_bytes().ct_eq(requested.as_bytes()))
        }
        None => true,
    };
    if address_matches && foreground_matches && tls_matches && key_matches {
        return Ok(());
    }
    Err(server_error(
        ErrorCode::ServerAlreadyRunning,
        "server is already running with different settings; stop it before changing configuration",
    ))
}

fn requested_tls_matches(
    home: &Path,
    settings: &ServerSettingsRecord,
    params: &ServerStartParams,
) -> Result<bool, CliError> {
    match (params.tls_cert.as_ref(), params.tls_key.as_ref()) {
        (None, None) => Ok(true),
        (Some(cert), Some(key)) => {
            let material = tls_material_from_bytes(
                home,
                TlsMode::Provided,
                &read_regular_file(cert.as_path(), MAX_CERTIFICATE_BYTES, "TLS certificate")?,
                &read_regular_file(key.as_path(), MAX_PRIVATE_KEY_BYTES, "TLS private key")?,
                false,
            )?;
            Ok(settings.tls_mode == material.mode
                && settings.tls_cert_ref == material.cert_ref
                && settings.tls_key_ref == material.key_ref)
        }
        _ => Err(server_error(
            ErrorCode::InvalidArgument,
            "--tls-cert and --tls-key must be provided together",
        )),
    }
}

fn server_status(
    identity: Option<&RemoteIdentityRecord>,
    settings: Option<&ServerSettingsRecord>,
    phase: RuntimePhase,
    runtime_error: Option<&str>,
) -> Result<ServerStatusData, CliError> {
    let identity = identity
        .ok_or_else(|| server_error(ErrorCode::StateConflict, "server has not been initialized"))?;
    let settings = settings
        .ok_or_else(|| server_error(ErrorCode::StateConflict, "server has not been initialized"))?;
    let last_error = runtime_error.map(str::to_owned).or_else(|| {
        settings
            .last_error_code
            .as_ref()
            .zip(settings.last_error_message.as_ref())
            .map(|(code, message)| format!("{code}: {message}"))
    });
    Ok(ServerStatusData {
        node_id: identity.node_id.clone(),
        desired_running: settings.desired_running,
        runtime_state: phase.into(),
        host: settings.host.clone(),
        port: settings.port,
        foreground: settings.foreground,
        key_generation: settings.key_generation,
        tls_mode: settings.tls_mode,
        tls_spki_sha256: settings.tls_spki_sha256.clone(),
        connect_endpoints: connect_endpoints(settings, phase),
        last_error,
        staging_bytes_used: 0,
        staging_bytes_limit: STAGING_BYTES_LIMIT,
        reclaimable_operations: 0,
    })
}

impl From<RuntimePhase> for ServerRuntimeState {
    fn from(value: RuntimePhase) -> Self {
        match value {
            RuntimePhase::Stopped => Self::Stopped,
            RuntimePhase::Starting => Self::Starting,
            RuntimePhase::Running => Self::Running,
            RuntimePhase::Stopping => Self::Stopping,
            RuntimePhase::Failed => Self::Failed,
        }
    }
}

fn connect_endpoints(settings: &ServerSettingsRecord, phase: RuntimePhase) -> Vec<String> {
    if phase != RuntimePhase::Running {
        return Vec::new();
    }
    let Ok(host) = settings.host.parse::<IpAddr>() else {
        return Vec::new();
    };
    let addresses = if host.is_unspecified() {
        wildcard_connect_addresses(host)
    } else {
        vec![host]
    };
    addresses
        .into_iter()
        .map(|address| {
            let authority = match address {
                IpAddr::V4(address) => format!("{address}:{}", settings.port),
                IpAddr::V6(address) => format!("[{address}]:{}", settings.port),
            };
            format!("https://{authority}")
        })
        .collect()
}

fn wildcard_connect_addresses(host: IpAddr) -> Vec<IpAddr> {
    let (probe, loopback) = match host {
        IpAddr::V4(_) => (
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 9),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
        ),
        IpAddr::V6(_) => (
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
                9,
            ),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ),
    };
    let mut addresses = Vec::with_capacity(2);
    if let Ok(socket) = UdpSocket::bind(SocketAddr::new(host, 0))
        && socket.connect(probe).is_ok()
        && let Ok(address) = socket.local_addr()
        && !address.ip().is_unspecified()
    {
        addresses.push(address.ip());
    }
    if !addresses.contains(&loopback) {
        addresses.push(loopback);
    }
    addresses
}

fn server_action_result(
    action: ServerAction,
    changed: bool,
    server: ServerStatusData,
) -> IpcResult {
    IpcResult::Document(Box::new(OutputDocument::ServerAction(
        ServerActionEnvelope {
            schema_version: SchemaVersion::V2,
            kind: ServerActionKind::Value,
            data: ServerActionData {
                action,
                changed,
                server,
            },
        },
    )))
}

fn canonical_host(value: &str) -> Result<IpAddr, CliError> {
    value.parse::<IpAddr>().map_err(|_| {
        server_error(
            ErrorCode::InvalidArgument,
            format!("server host must be an IPv4 or IPv6 address: {value}"),
        )
    })
}

fn requested_address(
    params: &ServerStartParams,
    persisted: Option<&ServerSettingsRecord>,
) -> Result<SocketAddr, CliError> {
    let host = canonical_host(
        params
            .host
            .as_deref()
            .or_else(|| persisted.map(|settings| settings.host.as_str()))
            .unwrap_or("0.0.0.0"),
    )?;
    let port = params
        .port
        .unwrap_or_else(|| persisted.map_or(0, |settings| settings.port));
    Ok(SocketAddr::new(host, port))
}

fn prepare_remote_directories(home: &Path) -> Result<(), CliError> {
    create_private_directory(&home.join(REMOTE_DIRECTORY))?;
    create_private_directory(&home.join(TLS_DIRECTORY))?;
    create_private_directory(&home.join(CREDENTIAL_DIRECTORY))
}

fn create_private_directory(path: &Path) -> Result<(), CliError> {
    let created = match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(server_error(
                    ErrorCode::ServerError,
                    format!("private server path is not a directory: {}", path.display()),
                ));
            }
            false
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir(path)
                .map_err(|error| file_error("create private directory", path, error))?;
            true
        }
        Err(error) => {
            return Err(file_error("read private directory metadata", path, error));
        }
    };
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .map_err(|error| file_error("set private directory permissions", path, error))?;
    sync_directory(path, "sync private directory")?;
    if created {
        let parent = path.parent().ok_or_else(|| {
            server_error(
                ErrorCode::ServerError,
                "private directory has no parent directory",
            )
        })?;
        sync_directory(parent, "sync private directory parent")?;
    }
    Ok(())
}

fn sync_directory(path: &Path, operation: &str) -> Result<(), CliError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| file_error(operation, path, error))
}

fn prepare_identity(
    home: &Path,
    persisted: Option<&RemoteIdentityRecord>,
) -> Result<PreparedIdentity, CliError> {
    let path = resolve_exact_ref(home, IDENTITY_KEY_REF, IDENTITY_KEY_REF)?;
    let seed = if path.exists() {
        let bytes = read_private_file(&path, 32, "node identity key")?;
        bytes.try_into().map_err(|_| {
            server_error(
                ErrorCode::ServerError,
                "node identity key must contain exactly 32 bytes",
            )
        })?
    } else {
        if persisted.is_some() {
            return Err(server_error(
                ErrorCode::ServerError,
                "persisted node identity key is missing",
            ));
        }
        let mut seed = [0_u8; 32];
        getrandom::fill(&mut seed).map_err(|error| {
            server_error(
                ErrorCode::ServerError,
                format!("cannot generate node identity: {error}"),
            )
        })?;
        atomic_write_private(&path, &seed)?;
        seed
    };
    let signing_key = SigningKey::from_bytes(&seed);
    let public_key = signing_key.verifying_key().to_bytes();
    let public_key_hex = lower_hex(&public_key);
    let node_id: NodeId = format!("node_{}", lower_hex(&Sha256::digest(public_key)))
        .parse()
        .map_err(|error: modelship_core::v1::domain::DomainError| {
            server_error(ErrorCode::ServerError, error.to_string())
        })?;
    let record = match persisted {
        Some(record)
            if record.node_id == node_id
                && record.node_public_key == public_key_hex
                && record.private_key_ref == IDENTITY_KEY_REF =>
        {
            record.clone()
        }
        Some(_) => {
            return Err(server_error(
                ErrorCode::RemoteIdentityChanged,
                "persisted node identity does not match the private key",
            ));
        }
        None => RemoteIdentityRecord {
            node_id,
            node_public_key: public_key_hex,
            private_key_ref: IDENTITY_KEY_REF.to_owned(),
            created_at: now_timestamp(),
        },
    };
    Ok(PreparedIdentity {
        record,
        signing_key,
        public_key,
    })
}

fn prepare_bootstrap_key(
    home: &Path,
    persisted: Option<&ServerSettingsRecord>,
    requested: Option<&str>,
) -> Result<(), CliError> {
    let key_ref = persisted.map_or(BOOTSTRAP_KEY_REF, |settings| {
        settings.bootstrap_key_ref.as_str()
    });
    let path = resolve_exact_ref(home, key_ref, BOOTSTRAP_KEY_REF)?;
    if path.exists() {
        let current = read_bootstrap_key(home, key_ref)?;
        if let Some(requested) = requested {
            validate_bootstrap_key(requested)?;
            if !bool::from(current.as_bytes().ct_eq(requested.as_bytes())) {
                return Err(server_error(
                    ErrorCode::StateConflict,
                    "bootstrap key differs from the persisted key; use server key rotate",
                ));
            }
        }
        return Ok(());
    }
    if persisted.is_some() {
        return Err(server_error(
            ErrorCode::ServerError,
            "persisted bootstrap key is missing",
        ));
    }
    let value = match requested {
        Some(value) => {
            validate_bootstrap_key(value)?;
            value.to_owned()
        }
        None => generate_bootstrap_key()?,
    };
    atomic_write_private(&path, value.as_bytes())
}

fn generate_bootstrap_key() -> Result<String, CliError> {
    let mut bytes = [0_u8; BOOTSTRAP_KEY_BYTES];
    getrandom::fill(&mut bytes).map_err(|error| {
        server_error(
            ErrorCode::ServerError,
            format!("cannot generate bootstrap key: {error}"),
        )
    })?;
    Ok(format!(
        "msk_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    ))
}

fn validate_bootstrap_key(value: &str) -> Result<(), CliError> {
    let encoded = value.strip_prefix("msk_").ok_or_else(|| {
        server_error(
            ErrorCode::InvalidArgument,
            "bootstrap key must use the msk_ prefix",
        )
    })?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| {
            server_error(
                ErrorCode::InvalidArgument,
                "bootstrap key must contain 32 base64url bytes without padding",
            )
        })?;
    if encoded.len() != 43 || decoded.len() != BOOTSTRAP_KEY_BYTES {
        return Err(server_error(
            ErrorCode::InvalidArgument,
            "bootstrap key must contain 32 base64url bytes without padding",
        ));
    }
    Ok(())
}

fn read_bootstrap_key(home: &Path, key_ref: &str) -> Result<String, CliError> {
    let path = resolve_exact_ref(home, key_ref, BOOTSTRAP_KEY_REF)?;
    let bytes = read_private_file(&path, 128, "bootstrap key")?;
    let value = String::from_utf8(bytes).map_err(|_| {
        server_error(
            ErrorCode::ServerError,
            "persisted bootstrap key is not UTF-8",
        )
    })?;
    validate_bootstrap_key(&value)
        .map_err(|_| server_error(ErrorCode::ServerError, "persisted bootstrap key is invalid"))?;
    Ok(value)
}

fn write_bootstrap_key_rotation(
    home: &Path,
    journal: &BootstrapKeyRotationJournal,
) -> Result<(), CliError> {
    let path = resolve_exact_ref(home, BOOTSTRAP_KEY_ROTATION_REF, BOOTSTRAP_KEY_ROTATION_REF)?;
    let encoded = serde_json::to_vec(journal).map_err(|error| {
        server_error(
            ErrorCode::ServerError,
            format!("cannot encode bootstrap key rotation journal: {error}"),
        )
    })?;
    atomic_write_private(&path, &encoded)
}

fn recover_bootstrap_key_rotation(
    home: &Path,
    settings: Option<&ServerSettingsRecord>,
) -> Result<(), CliError> {
    let journal_path =
        resolve_exact_ref(home, BOOTSTRAP_KEY_ROTATION_REF, BOOTSTRAP_KEY_ROTATION_REF)?;
    if !journal_path.exists() {
        return Ok(());
    }
    let encoded = read_private_file(&journal_path, 1024, "bootstrap key rotation journal")?;
    let journal: BootstrapKeyRotationJournal =
        serde_json::from_slice(&encoded).map_err(|error| {
            server_error(
                ErrorCode::ServerError,
                format!("cannot decode bootstrap key rotation journal: {error}"),
            )
        })?;
    let valid_generation = journal
        .previous_generation
        .checked_add(1)
        .is_some_and(|next| next == journal.next_generation);
    let valid_hash = journal.next_key_sha256.len() == 64
        && journal
            .next_key_sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if journal.format_version != 1
        || !valid_generation
        || !valid_hash
        || validate_bootstrap_key(&journal.previous_key).is_err()
    {
        return Err(server_error(
            ErrorCode::ServerError,
            "persisted bootstrap key rotation journal is invalid",
        ));
    }
    let settings = settings.ok_or_else(|| {
        server_error(
            ErrorCode::ServerError,
            "bootstrap key rotation journal exists without server settings",
        )
    })?;
    let key_path = resolve_exact_ref(home, &settings.bootstrap_key_ref, BOOTSTRAP_KEY_REF)?;
    match settings.key_generation {
        generation if generation == journal.previous_generation => {
            atomic_write_private(&key_path, journal.previous_key.as_bytes())?;
        }
        generation if generation == journal.next_generation => {
            let current = read_bootstrap_key(home, &settings.bootstrap_key_ref)?;
            let current_sha256 = lower_hex(&Sha256::digest(current.as_bytes()));
            if !bool::from(
                current_sha256
                    .as_bytes()
                    .ct_eq(journal.next_key_sha256.as_bytes()),
            ) {
                return Err(server_error(
                    ErrorCode::ServerError,
                    "bootstrap key does not match its committed rotation journal",
                ));
            }
        }
        _ => {
            return Err(server_error(
                ErrorCode::ServerError,
                "bootstrap key rotation journal does not match the persisted generation",
            ));
        }
    }
    remove_bootstrap_key_rotation(home)
}

fn remove_bootstrap_key_rotation(home: &Path) -> Result<(), CliError> {
    let path = resolve_exact_ref(home, BOOTSTRAP_KEY_ROTATION_REF, BOOTSTRAP_KEY_ROTATION_REF)?;
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(file_error(
                "remove bootstrap key rotation journal",
                &path,
                error,
            ));
        }
    }
    let parent = path.parent().ok_or_else(|| {
        server_error(
            ErrorCode::ServerError,
            "bootstrap key rotation journal has no parent directory",
        )
    })?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| file_error("sync bootstrap key directory", parent, error))
}

fn prepare_tls(
    home: &Path,
    persisted: Option<&ServerSettingsRecord>,
    cert_path: Option<&Path>,
    key_path: Option<&Path>,
) -> Result<TlsMaterial, CliError> {
    match (cert_path, key_path) {
        (Some(cert_path), Some(key_path)) => tls_material_from_bytes(
            home,
            TlsMode::Provided,
            &read_regular_file(cert_path, MAX_CERTIFICATE_BYTES, "TLS certificate")?,
            &read_regular_file(key_path, MAX_PRIVATE_KEY_BYTES, "TLS private key")?,
            true,
        ),
        (None, None) => {
            if let Some(settings) = persisted {
                return load_persisted_tls(home, settings);
            }
            let certified =
                generate_simple_self_signed(vec!["localhost".to_owned()]).map_err(|error| {
                    server_error(
                        ErrorCode::ServerError,
                        format!("cannot generate self-signed TLS certificate: {error}"),
                    )
                })?;
            tls_material_from_der(
                home,
                TlsMode::SelfSigned,
                certified.cert.der().as_ref(),
                &certified.signing_key.serialize_der(),
                true,
            )
        }
        _ => Err(server_error(
            ErrorCode::InvalidArgument,
            "--tls-cert and --tls-key must be provided together",
        )),
    }
}

fn load_persisted_tls(
    home: &Path,
    settings: &ServerSettingsRecord,
) -> Result<TlsMaterial, CliError> {
    let cert = read_tls_ref(home, &settings.tls_cert_ref, MAX_CERTIFICATE_BYTES)?;
    let key = read_tls_ref(home, &settings.tls_key_ref, MAX_PRIVATE_KEY_BYTES)?;
    let material = if settings.tls_cert_ref.ends_with(".cert.der")
        && settings.tls_key_ref.ends_with(".key.der")
    {
        tls_material_from_der(home, settings.tls_mode, &cert, &key, false)?
    } else {
        tls_material_from_bytes(home, settings.tls_mode, &cert, &key, false)?
    };
    if material.cert_ref != settings.tls_cert_ref
        || material.key_ref != settings.tls_key_ref
        || material.spki_hex != settings.tls_spki_sha256
    {
        return Err(server_error(
            ErrorCode::TlsVerificationFailed,
            "persisted TLS material does not match server settings",
        ));
    }
    Ok(material)
}

fn tls_material_from_bytes(
    home: &Path,
    mode: TlsMode,
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    persist: bool,
) -> Result<TlsMaterial, CliError> {
    let certificates = CertificateDer::pem_slice_iter(certificate_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| tls_error(format!("cannot parse TLS certificate: {error}")))?;
    let private_key = PrivateKeyDer::from_pem_slice(private_key_pem)
        .map_err(|error| tls_error(format!("cannot parse TLS private key: {error}")))?;
    finish_tls_material(
        home,
        mode,
        certificate_pem,
        private_key_pem,
        certificates,
        private_key,
        ("cert.pem", "key.pem"),
        persist,
    )
}

fn tls_material_from_der(
    home: &Path,
    mode: TlsMode,
    certificate_der: &[u8],
    private_key_der: &[u8],
    persist: bool,
) -> Result<TlsMaterial, CliError> {
    let certificate = CertificateDer::from(certificate_der.to_vec());
    let private_key = PrivatePkcs8KeyDer::from(private_key_der.to_vec()).into();
    finish_tls_material(
        home,
        mode,
        certificate_der,
        private_key_der,
        vec![certificate],
        private_key,
        ("cert.der", "key.der"),
        persist,
    )
}

#[allow(clippy::too_many_arguments)]
fn finish_tls_material(
    home: &Path,
    mode: TlsMode,
    certificate_bytes: &[u8],
    private_key_bytes: &[u8],
    certificates: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
    suffixes: (&str, &str),
    persist: bool,
) -> Result<TlsMaterial, CliError> {
    let leaf = certificates
        .first()
        .ok_or_else(|| tls_error("TLS certificate file contains no certificate"))?;
    let (_, parsed) = parse_x509_certificate(leaf.as_ref())
        .map_err(|error| tls_error(format!("cannot parse TLS leaf certificate: {error}")))?;
    let spki: [u8; 32] = Sha256::digest(parsed.tbs_certificate.subject_pki.raw).into();
    let spki_hex = lower_hex(&spki);
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates, private_key)
        .map_err(|error| {
            tls_error(format!(
                "TLS certificate and private key are invalid: {error}"
            ))
        })?;
    let mut pair_hasher = Sha256::new();
    pair_hasher.update((certificate_bytes.len() as u64).to_be_bytes());
    pair_hasher.update(certificate_bytes);
    pair_hasher.update((private_key_bytes.len() as u64).to_be_bytes());
    pair_hasher.update(private_key_bytes);
    let pair_id = lower_hex(&pair_hasher.finalize());
    let cert_ref = format!("{TLS_DIRECTORY}/{pair_id}.{}", suffixes.0);
    let key_ref = format!("{TLS_DIRECTORY}/{pair_id}.{}", suffixes.1);
    if persist {
        write_content_addressed_private(home, &cert_ref, certificate_bytes)?;
        write_content_addressed_private(home, &key_ref, private_key_bytes)?;
    }
    Ok(TlsMaterial {
        mode,
        cert_ref,
        key_ref,
        spki,
        spki_hex,
        config: Arc::new(config),
    })
}

fn read_tls_ref(home: &Path, reference: &str, limit: u64) -> Result<Vec<u8>, CliError> {
    let path = resolve_tls_ref(home, reference)?;
    read_private_file(&path, limit, "TLS material")
}

fn write_content_addressed_private(
    home: &Path,
    reference: &str,
    bytes: &[u8],
) -> Result<(), CliError> {
    let path = resolve_tls_ref(home, reference)?;
    if path.exists() {
        let existing = read_private_file(&path, bytes.len() as u64, "TLS material")?;
        if existing != bytes {
            return Err(server_error(
                ErrorCode::ServerError,
                "content-addressed TLS file does not match its expected content",
            ));
        }
        return Ok(());
    }
    atomic_write_private(&path, bytes)
}

fn cleanup_unpublished_credentials(
    home: &Path,
    identity_published: bool,
    credential_refs: &BTreeSet<String>,
) -> Result<(), CliError> {
    let remote_directory = home.join(REMOTE_DIRECTORY);
    let remote_metadata = match fs::symlink_metadata(&remote_directory) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(file_error(
                "read unpublished credential directory metadata",
                &remote_directory,
                error,
            ));
        }
    };
    if remote_metadata.file_type().is_symlink() || !remote_metadata.is_dir() {
        return Err(server_error(
            ErrorCode::ServerError,
            "unpublished credential directory is not a private directory",
        ));
    }

    let mut removed = false;
    for reference in [
        IDENTITY_KEY_REF,
        BOOTSTRAP_KEY_REF,
        BOOTSTRAP_KEY_ROTATION_REF,
    ] {
        if identity_published && reference == IDENTITY_KEY_REF {
            continue;
        }
        let path = home.join(reference);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_dir() => {
                return Err(server_error(
                    ErrorCode::ServerError,
                    format!(
                        "unpublished credential path is unexpectedly a directory: {}",
                        path.display()
                    ),
                ));
            }
            Ok(_) => {
                fs::remove_file(&path)
                    .map_err(|error| file_error("remove unpublished credential", &path, error))?;
                removed = true;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(file_error(
                    "read unpublished credential metadata",
                    &path,
                    error,
                ));
            }
        }
    }

    let tls_directory = home.join(TLS_DIRECTORY);
    match fs::symlink_metadata(&tls_directory) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(server_error(
                ErrorCode::ServerError,
                "unpublished TLS credential path is not a private directory",
            ));
        }
        Ok(_) => cleanup_unreferenced_tls(home, None, None)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(file_error(
                "read unpublished TLS credential directory metadata",
                &tls_directory,
                error,
            ));
        }
    }
    cleanup_unreferenced_credentials(home, credential_refs)?;
    if removed {
        File::open(&remote_directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| {
                file_error(
                    "sync unpublished credential directory",
                    &remote_directory,
                    error,
                )
            })?;
    }
    Ok(())
}

fn cleanup_unreferenced_tls(
    home: &Path,
    persisted: Option<&ServerSettingsRecord>,
    candidate: Option<&TlsMaterial>,
) -> Result<(), CliError> {
    let directory = home.join(TLS_DIRECTORY);
    if !directory.exists() {
        return Ok(());
    }
    let mut referenced = BTreeSet::new();
    if let Some(settings) = persisted {
        referenced.insert(settings.tls_cert_ref.clone());
        referenced.insert(settings.tls_key_ref.clone());
    }
    if let Some(material) = candidate {
        referenced.insert(material.cert_ref.clone());
        referenced.insert(material.key_ref.clone());
    }
    let mut removed = false;
    for entry in fs::read_dir(&directory)
        .map_err(|error| file_error("read TLS credential directory", &directory, error))?
    {
        let entry = entry.map_err(|error| {
            file_error("read TLS credential directory entry", &directory, error)
        })?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let reference = format!("{TLS_DIRECTORY}/{name}");
        if referenced.contains(&reference) || !is_managed_tls_file_name(name) {
            continue;
        }
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| file_error("read stale TLS credential metadata", &path, error))?;
        if metadata.is_dir() {
            return Err(server_error(
                ErrorCode::ServerError,
                "managed TLS credential path is unexpectedly a directory",
            ));
        }
        fs::remove_file(&path)
            .map_err(|error| file_error("remove stale TLS credential", &path, error))?;
        removed = true;
    }
    if removed {
        File::open(&directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| file_error("sync TLS credential directory", &directory, error))?;
    }
    Ok(())
}

fn cleanup_unreferenced_credentials(
    home: &Path,
    referenced: &BTreeSet<String>,
) -> Result<(), CliError> {
    let directory = home.join(CREDENTIAL_DIRECTORY);
    if !directory.exists() {
        return Ok(());
    }
    let metadata = fs::symlink_metadata(&directory)
        .map_err(|error| file_error("read credential directory metadata", &directory, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(server_error(
            ErrorCode::ServerError,
            "remote credential path is not a private directory",
        ));
    }
    let mut removed = false;
    for entry in fs::read_dir(&directory)
        .map_err(|error| file_error("read credential directory", &directory, error))?
    {
        let entry = entry
            .map_err(|error| file_error("read credential directory entry", &directory, error))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let reference = format!("{CREDENTIAL_DIRECTORY}/{name}");
        if referenced.contains(&reference) {
            continue;
        }
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| file_error("read stale credential metadata", &path, error))?;
        if metadata.is_dir() {
            return Err(server_error(
                ErrorCode::ServerError,
                "managed remote credential path is unexpectedly a directory",
            ));
        }
        fs::remove_file(&path)
            .map_err(|error| file_error("remove stale remote credential", &path, error))?;
        removed = true;
    }
    if removed {
        File::open(&directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| file_error("sync credential directory", &directory, error))?;
    }
    Ok(())
}

fn is_managed_tls_file_name(name: &str) -> bool {
    const SUFFIXES: [&str; 4] = [".cert.der", ".key.der", ".cert.pem", ".key.pem"];
    SUFFIXES.iter().any(|suffix| {
        name.strip_suffix(suffix).is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
    })
}

fn resolve_exact_ref(home: &Path, reference: &str, expected: &str) -> Result<PathBuf, CliError> {
    if reference != expected {
        return Err(server_error(
            ErrorCode::ServerError,
            "persisted credential reference is invalid",
        ));
    }
    resolve_safe_ref(home, reference)
}

fn resolve_tls_ref(home: &Path, reference: &str) -> Result<PathBuf, CliError> {
    if !reference.starts_with("remote/tls/") {
        return Err(server_error(
            ErrorCode::ServerError,
            "persisted TLS reference is invalid",
        ));
    }
    resolve_safe_ref(home, reference)
}

fn resolve_safe_ref(home: &Path, reference: &str) -> Result<PathBuf, CliError> {
    let path = Path::new(reference);
    if path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(server_error(
            ErrorCode::ServerError,
            "persisted credential reference escapes the ModelShip home",
        ));
    }
    Ok(home.join(path))
}

fn read_private_file(path: &Path, limit: u64, label: &str) -> Result<Vec<u8>, CliError> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| file_error("read private file metadata", path, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() > limit {
        return Err(server_error(
            ErrorCode::ServerError,
            format!("{label} is not a bounded regular file"),
        ));
    }
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(server_error(
            ErrorCode::ServerError,
            format!("{label} permissions must not grant group or other access"),
        ));
    }
    let file = File::open(path).map_err(|error| file_error("open private file", path, error))?;
    let mut bytes = Vec::with_capacity(usize::try_from(metadata.len()).unwrap_or(0));
    file.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| file_error("read private file", path, error))?;
    if bytes.len() as u64 > limit {
        return Err(server_error(
            ErrorCode::ServerError,
            format!("{label} exceeds its size limit"),
        ));
    }
    Ok(bytes)
}

fn read_regular_file(path: &Path, limit: u64, label: &str) -> Result<Vec<u8>, CliError> {
    let metadata =
        fs::metadata(path).map_err(|error| file_error("read input file metadata", path, error))?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(server_error(
            ErrorCode::InvalidArgument,
            format!("{label} must be a bounded regular file"),
        ));
    }
    let file = File::open(path).map_err(|error| file_error("open input file", path, error))?;
    let mut bytes = Vec::with_capacity(usize::try_from(metadata.len()).unwrap_or(0));
    file.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| file_error("read input file", path, error))?;
    if bytes.len() as u64 > limit {
        return Err(server_error(
            ErrorCode::InvalidArgument,
            format!("{label} exceeds its size limit"),
        ));
    }
    Ok(bytes)
}

fn atomic_write_private(path: &Path, bytes: &[u8]) -> Result<(), CliError> {
    let parent = path.parent().ok_or_else(|| {
        server_error(
            ErrorCode::ServerError,
            "private file path has no parent directory",
        )
    })?;
    let temp = parent.join(format!(".modelship-{}.tmp", Ulid::new()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)
            .map_err(|error| file_error("create private temporary file", &temp, error))?;
        file.write_all(bytes)
            .map_err(|error| file_error("write private temporary file", &temp, error))?;
        file.sync_all()
            .map_err(|error| file_error("sync private temporary file", &temp, error))?;
        fs::rename(&temp, path).map_err(|error| file_error("publish private file", path, error))?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(|error| file_error("set private file permissions", path, error))?;
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| file_error("sync private directory", parent, error))
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}

async fn run_listener(
    listener: TcpListener,
    tls_config: Arc<ServerConfig>,
    state: Arc<HttpState>,
    mut shutdown: watch::Receiver<bool>,
) {
    data_server::reconcile_export_lifecycle(&state).await;
    let mut receive_recovery = JoinSet::new();
    let recovery_state = Arc::clone(&state);
    receive_recovery.spawn(async move {
        transfer_server::reconcile_transfer_lifecycle(&recovery_state).await;
    });
    let connection_slots = Arc::new(Semaphore::new(CONNECTION_LIMIT));
    let handshake_slots = Arc::new(Semaphore::new(TLS_HANDSHAKE_LIMIT));
    let mut export_sweep = tokio::time::interval(Duration::from_secs(60));
    export_sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    export_sweep.tick().await;
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, peer)) = accepted else {
                    break;
                };
                let Ok(connection_permit) = Arc::clone(&connection_slots).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let tls_config = Arc::clone(&tls_config);
                let state = Arc::clone(&state);
                let handshake_slots = Arc::clone(&handshake_slots);
                connections.spawn(async move {
                    let _connection_permit = connection_permit;
                    serve_connection(stream, peer.ip(), tls_config, state, handshake_slots).await;
                });
            }
            joined = connections.join_next(), if !connections.is_empty() => {
                let _ = joined;
            }
            joined = receive_recovery.join_next(), if !receive_recovery.is_empty() => { let _ = joined; },
            _ = export_sweep.tick() => {
                data_server::reconcile_export_lifecycle(&state).await;
                if receive_recovery.is_empty() {
                    let recovery_state = Arc::clone(&state);
                    receive_recovery.spawn(async move { transfer_server::reconcile_transfer_lifecycle(&recovery_state).await; });
                }
            }
        }
    }
    connections.abort_all();
    receive_recovery.abort_all();
    while connections.join_next().await.is_some() {}
    while receive_recovery.join_next().await.is_some() {}
}

async fn serve_connection(
    stream: TcpStream,
    observed_ip: IpAddr,
    tls_config: Arc<ServerConfig>,
    state: Arc<HttpState>,
    handshake_slots: Arc<Semaphore>,
) {
    let Ok(handshake_permit) = handshake_slots.try_acquire_owned() else {
        return;
    };
    let (export_connection, mut canceled) = export_connection::ExportConnection::new();
    let stream = export_connection::SocketProgress::new(stream, Arc::clone(&export_connection));
    let handshake = TlsAcceptor::from(tls_config).accept(stream);
    let Ok(Ok(tls_stream)) = timeout(TLS_HANDSHAKE_TIMEOUT, handshake).await else {
        return;
    };
    drop(handshake_permit);
    let router = Router::new()
        .route("/api/v1/info", get(info_handler))
        .route("/api/v1/auth/challenges", post(challenge_handler))
        .route("/api/v1/auth/sessions", post(session_handler))
        .route("/api/v1/auth/revoke", post(revoke_handler))
        .route("/api/v1/models", get(models_handler))
        .route("/api/v1/models/resolve", post(models_resolve_handler))
        .merge(data_server::router())
        .merge(transfer_server::router())
        .fallback(future_route_handler)
        .with_state(state)
        .layer(Extension(observed_ip))
        .layer(Extension(ConnectionAbort(Arc::clone(&export_connection))));
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(HTTP_IDLE_TIMEOUT);
    {
        let connection =
            builder.serve_connection(TokioIo::new(tls_stream), TowerToHyperService::new(router));
        tokio::select! {
            _ = connection => {},
            changed = canceled.changed() => { let _ = changed; },
            () = export_connection.stalled() => {},
        }
    }
    // The connection has flushed or closed before its stream permits/lifetime are released.
    export_connection.release();
}

pub(crate) use data_client::validate_transfer_status;

mod data_server;
mod export_connection;
pub(crate) mod hash_pool;
mod transfer_server;

#[cfg(test)]
use data_server::{acquire_export_peer_slot, acquire_status_control_slot};

async fn info_handler(State(state): State<Arc<HttpState>>, uri: Uri) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return http_error(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "too many concurrent control requests",
            true,
            Some(1),
            BTreeMap::new(),
        );
    };
    let Some(nonce_text) = parse_nonce_query(uri.query()) else {
        return invalid_nonce_response();
    };
    let Ok(nonce) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(nonce_text) else {
        return invalid_nonce_response();
    };
    let Ok(nonce) = <Vec<u8> as TryInto<[u8; 32]>>::try_into(nonce) else {
        return invalid_nonce_response();
    };
    if nonce_text.len() != 43 {
        return invalid_nonce_response();
    }
    match info_document(&state, nonce_text, nonce) {
        Ok(document) => (StatusCode::OK, Json(document)).into_response(),
        Err(message) => http_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::ServerError,
            &message,
            true,
            None,
            BTreeMap::new(),
        ),
    }
}

fn parse_nonce_query(query: Option<&str>) -> Option<&str> {
    let query = query?;
    if query.contains('&') {
        return None;
    }
    let nonce = query.strip_prefix("nonce=")?;
    (!nonce.is_empty()).then_some(nonce)
}

async fn challenge_handler(
    State(state): State<Arc<HttpState>>,
    Extension(observed_ip): Extension<IpAddr>,
    request: Request,
) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        if let Err(response) = check_auth_rate(&state, observed_ip).await {
            return response;
        }
        let request: ChallengeRequest =
            match decode_control_json(request, "authentication challenge request").await {
                Ok(request) => request,
                Err(response) => return response,
            };
        let Some(public_key) = decode_lower_hex_32(&request.client_public_key) else {
            return invalid_auth_identity_response();
        };
        if node_id_for_public_key(public_key) != request.client_node_id {
            return invalid_auth_identity_response();
        }
        let mut nonce = [0_u8; 32];
        if getrandom::fill(&mut nonce).is_err() {
            return http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::ServerError,
                "cannot generate an authentication challenge",
                true,
                None,
                BTreeMap::new(),
            );
        }
        let now = OffsetDateTime::now_utc();
        let expires_at = now + time::Duration::seconds(AUTH_CHALLENGE_TTL_SECONDS);
        let generation = state.key_generation.load(Ordering::Acquire);
        let challenge_id = format!("chl_{}", Ulid::new());
        let mut challenges = state.challenges.lock().await;
        challenges
            .records
            .retain(|_, challenge| challenge.expires_at > now);
        if challenges.records.len() >= AUTH_CHALLENGE_LIMIT {
            let mut details = BTreeMap::new();
            details.insert("scope".to_owned(), json!("challenge_cache"));
            details.insert("limit".to_owned(), json!(AUTH_CHALLENGE_LIMIT));
            details.insert(
                "window_seconds".to_owned(),
                json!(AUTH_CHALLENGE_TTL_SECONDS),
            );
            return http_error(
                StatusCode::TOO_MANY_REQUESTS,
                ErrorCode::RateLimited,
                "The authentication challenge cache is full.",
                true,
                Some(1),
                details,
            );
        }
        challenges.records.insert(
            challenge_id.clone(),
            ChallengeRecord {
                client_node_id: request.client_node_id,
                client_public_key: public_key,
                nonce,
                key_generation: generation,
                expires_at,
                used: false,
            },
        );
        drop(challenges);
        (
            StatusCode::CREATED,
            Json(ChallengeResponse {
                api_version: "1".to_owned(),
                challenge_id,
                nonce: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(nonce),
                key_generation: generation,
                expires_at: format_timestamp(expires_at),
                server_node_id: state.node_id.clone(),
                tls_spki_sha256: state.tls_spki_hex.clone(),
            }),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

#[allow(clippy::too_many_lines)]
async fn session_handler(
    State(state): State<Arc<HttpState>>,
    Extension(observed_ip): Extension<IpAddr>,
    request: Request,
) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        if let Err(response) = check_auth_rate(&state, observed_ip).await {
            return response;
        }
        let request: SessionRequest =
            match decode_control_json(request, "authentication session request").await {
                Ok(request) => request,
                Err(response) => return response,
            };
        if !valid_remote_ulid(&request.challenge_id, "chl_")
            || validate_bootstrap_key(&request.bootstrap_key).is_err()
        {
            return invalid_json_response("authentication session request");
        }
        let _auth_epoch = state.auth_epoch.lock().await;
        let now = OffsetDateTime::now_utc();
        let challenge = {
            let mut challenges = state.challenges.lock().await;
            let Some(challenge) = challenges.records.get_mut(&request.challenge_id) else {
                return challenge_error_response(
                    ErrorCode::AuthInvalid,
                    "The authentication challenge is invalid.",
                    &request.challenge_id,
                );
            };
            if challenge.expires_at <= now {
                challenges.records.remove(&request.challenge_id);
                return challenge_error_response(
                    ErrorCode::AuthExpired,
                    "The authentication challenge has expired.",
                    &request.challenge_id,
                );
            }
            if challenge.used {
                return challenge_error_response(
                    ErrorCode::AuthInvalid,
                    "The authentication challenge has already been used.",
                    &request.challenge_id,
                );
            }
            challenge.used = true;
            challenge.clone()
        };
        let Some(public_key) = decode_lower_hex_32(&request.client_public_key) else {
            return invalid_auth_identity_response();
        };
        if request.client_node_id != challenge.client_node_id
            || public_key != challenge.client_public_key
            || node_id_for_public_key(public_key) != request.client_node_id
        {
            return invalid_auth_identity_response();
        }
        let generation = state.key_generation.load(Ordering::Acquire);
        if generation != challenge.key_generation {
            return http_error(
                StatusCode::UNAUTHORIZED,
                ErrorCode::AuthRevoked,
                "The bootstrap key generation changed before the session was created.",
                false,
                None,
                BTreeMap::new(),
            );
        }
        let settings = match state.registry.lock().await.server_settings() {
            Ok(Some(settings)) => settings,
            Ok(None) => {
                return http_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ErrorCode::ServerError,
                    "server settings are unavailable",
                    true,
                    None,
                    BTreeMap::new(),
                );
            }
            Err(error) => return registry_http_error(&error),
        };
        let bootstrap_key = match read_bootstrap_key(&state.home, &settings.bootstrap_key_ref) {
            Ok(value) => value,
            Err(error) => return cli_http_error(&error),
        };
        if !bool::from(
            bootstrap_key
                .as_bytes()
                .ct_eq(request.bootstrap_key.as_bytes()),
        ) {
            return http_error(
                StatusCode::UNAUTHORIZED,
                ErrorCode::AuthInvalid,
                "The bootstrap key is invalid.",
                false,
                None,
                BTreeMap::new(),
            );
        }
        let Some(proof) = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&request.client_proof)
            .ok()
            .and_then(|bytes| Signature::from_slice(&bytes).ok())
        else {
            return http_error(
                StatusCode::UNAUTHORIZED,
                ErrorCode::AuthInvalid,
                "The client identity proof is invalid.",
                false,
                None,
                BTreeMap::new(),
            );
        };
        let Ok(expires_seconds) = u64::try_from(challenge.expires_at.unix_timestamp()) else {
            return http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::ServerError,
                "cannot encode authentication challenge expiry",
                true,
                None,
                BTreeMap::new(),
            );
        };
        let message = login_proof_message(
            public_key,
            state.public_key,
            state.tls_spki,
            challenge.nonce,
            challenge.key_generation,
            expires_seconds,
        );
        let Ok(verifying_key) = VerifyingKey::from_bytes(&public_key) else {
            return invalid_auth_identity_response();
        };
        if verifying_key.verify(&message, &proof).is_err() {
            return http_error(
                StatusCode::UNAUTHORIZED,
                ErrorCode::AuthInvalid,
                "The client identity proof is invalid.",
                false,
                None,
                BTreeMap::new(),
            );
        }
        let access_token = match generate_opaque_token() {
            Ok(value) => value,
            Err(error) => return cli_http_error(&error),
        };
        let revoke_token = match generate_opaque_token() {
            Ok(value) => value,
            Err(error) => return cli_http_error(&error),
        };
        let session_id = format!("ses_{}", Ulid::new());
        let session_expires = now + time::Duration::days(AUTH_SESSION_TTL_DAYS);
        let created_at = format_timestamp(now);
        let peer = RemotePeerRecord {
            node_id: request.client_node_id,
            node_public_key: request.client_public_key,
            alias: None,
            last_observed_ip: Some(observed_ip.to_string()),
            catalog_generation: 0,
            created_at: created_at.clone(),
            updated_at: created_at.clone(),
        };
        let session = ServerSessionRecord {
            session_id: session_id.clone(),
            client_node_id: peer.node_id.clone(),
            access_token_digest: token_digest(&access_token),
            revoke_token_digest: token_digest(&revoke_token),
            key_generation: generation,
            expires_at: format_timestamp(session_expires),
            revoked_at: None,
            created_at,
        };
        if let Err(error) = state
            .registry
            .lock()
            .await
            .create_server_session(&peer, &session, generation)
        {
            return registry_http_error(&error);
        }
        (
            StatusCode::CREATED,
            Json(SessionResponse {
                api_version: "1".to_owned(),
                session_id,
                access_token,
                revoke_token,
                expires_at: session.expires_at,
                key_generation: generation,
            }),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn revoke_handler(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Ok(_permit) = Arc::clone(&state.reserved_control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        let request: RevokeRequest =
            match decode_control_json(request, "authentication revoke request").await {
                Ok(request) => request,
                Err(response) => return response,
            };
        if !valid_remote_ulid(&request.session_id, "ses_") || request.revoke_token.len() < 43 {
            return invalid_json_response("authentication revoke request");
        }
        let _auth_epoch = state.auth_epoch.lock().await;
        let result = match state.registry.lock().await.revoke_server_session(
            &request.session_id,
            &token_digest(&request.revoke_token),
            &now_timestamp(),
        ) {
            Ok(result) => result,
            Err(error) => return registry_http_error(&error),
        };
        if result != ServerSessionRevokeResult::Invalid {
            state
                .active_export_streams
                .cancel_session(&request.session_id);
            state
                .active_receive_streams
                .cancel_session(&request.session_id);
        }
        let result = match result {
            ServerSessionRevokeResult::Revoked => "revoked",
            ServerSessionRevokeResult::AlreadyRevoked => "already_revoked",
            ServerSessionRevokeResult::Expired => "expired",
            ServerSessionRevokeResult::Invalid => {
                return http_error(
                    StatusCode::UNAUTHORIZED,
                    ErrorCode::AuthInvalid,
                    "The revoke token is invalid.",
                    false,
                    None,
                    BTreeMap::new(),
                );
            }
        };
        (
            StatusCode::OK,
            Json(RevokeResponse {
                api_version: "1".to_owned(),
                session_id: request.session_id,
                result: result.to_owned(),
            }),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn check_auth_rate(state: &HttpState, observed_ip: IpAddr) -> Result<(), Response> {
    let now = Instant::now();
    let cutoff = now.checked_sub(AUTH_RATE_WINDOW).unwrap_or(now);
    let mut rate = state.auth_rate.lock().await;
    while rate.global.front().is_some_and(|seen| *seen <= cutoff) {
        rate.global.pop_front();
    }
    for entries in rate.per_ip.values_mut() {
        while entries.front().is_some_and(|seen| *seen <= cutoff) {
            entries.pop_front();
        }
    }
    rate.per_ip.retain(|_, entries| !entries.is_empty());
    let per_ip_count = rate.per_ip.get(&observed_ip).map_or(0, VecDeque::len);
    let scope = if per_ip_count >= AUTH_PER_IP_LIMIT {
        Some(("observed_ip", AUTH_PER_IP_LIMIT))
    } else if rate.global.len() >= AUTH_GLOBAL_LIMIT {
        Some(("global", AUTH_GLOBAL_LIMIT))
    } else {
        None
    };
    if let Some((scope, limit)) = scope {
        let mut details = BTreeMap::new();
        details.insert("scope".to_owned(), json!(scope));
        details.insert("limit".to_owned(), json!(limit));
        details.insert(
            "window_seconds".to_owned(),
            json!(AUTH_RATE_WINDOW.as_secs()),
        );
        return Err(http_error(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "The authentication request rate limit was exceeded.",
            true,
            Some(AUTH_RATE_WINDOW.as_secs()),
            details,
        ));
    }
    rate.global.push_back(now);
    rate.per_ip.entry(observed_ip).or_default().push_back(now);
    Ok(())
}

fn login_proof_message(
    client_public_key: [u8; 32],
    server_public_key: [u8; 32],
    tls_spki: [u8; 32],
    nonce: [u8; 32],
    generation: u64,
    expires_seconds: u64,
) -> Vec<u8> {
    let client_digest: [u8; 32] = Sha256::digest(client_public_key).into();
    let server_digest: [u8; 32] = Sha256::digest(server_public_key).into();
    let mut message = Vec::with_capacity(256);
    message.extend_from_slice(b"MSRP");
    message.push(1);
    message.push(2);
    message.extend_from_slice(&8_u16.to_be_bytes());
    append_proof_field(&mut message, 1, b"modelship.remote.login");
    append_proof_field(&mut message, 2, &1_u16.to_be_bytes());
    append_proof_field(&mut message, 3, &client_digest);
    append_proof_field(&mut message, 4, &server_digest);
    append_proof_field(&mut message, 5, &tls_spki);
    append_proof_field(&mut message, 6, &nonce);
    append_proof_field(&mut message, 7, &generation.to_be_bytes());
    append_proof_field(&mut message, 8, &expires_seconds.to_be_bytes());
    message
}

fn generate_opaque_token() -> Result<String, CliError> {
    let mut token = [0_u8; 32];
    getrandom::fill(&mut token).map_err(|_| {
        remote_error(
            ErrorCode::ServerError,
            "cannot generate an authentication token",
        )
    })?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(token))
}

fn token_digest(token: &str) -> String {
    lower_hex(&Sha256::digest(token.as_bytes()))
}

fn node_id_for_public_key(public_key: [u8; 32]) -> NodeId {
    format!("node_{}", lower_hex(&Sha256::digest(public_key)))
        .parse()
        .expect("SHA-256 node IDs are valid")
}

fn decode_lower_hex_32(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut decoded = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let text = std::str::from_utf8(pair).ok()?;
        decoded[index] = u8::from_str_radix(text, 16).ok()?;
    }
    (lower_hex(&decoded) == value).then_some(decoded)
}

fn invalid_auth_identity_response() -> Response {
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidArgument,
        "client_node_id must match client_public_key",
        false,
        None,
        BTreeMap::new(),
    )
}

fn challenge_error_response(code: ErrorCode, message: &str, challenge_id: &str) -> Response {
    let mut details = BTreeMap::new();
    details.insert("challenge_id".to_owned(), json!(challenge_id));
    http_error(
        StatusCode::UNAUTHORIZED,
        code,
        message,
        false,
        None,
        details,
    )
}

async fn decode_control_json<T: for<'de> Deserialize<'de>>(
    request: Request,
    label: &str,
) -> Result<T, Response> {
    let valid_content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !valid_content_type {
        return Err(invalid_json_response(label));
    }
    let bytes = to_bytes(request.into_body(), CONTROL_JSON_LIMIT)
        .await
        .map_err(|_| invalid_json_response(label))?;
    serde_json::from_slice(&bytes).map_err(|_| invalid_json_response(label))
}

fn invalid_json_response(label: &str) -> Response {
    let mut details = BTreeMap::new();
    details.insert("request".to_owned(), json!(label));
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidArgument,
        &format!("invalid {label}"),
        false,
        None,
        details,
    )
}

fn control_capacity_response() -> Response {
    http_error(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::RateLimited,
        "too many concurrent control requests",
        true,
        Some(1),
        BTreeMap::new(),
    )
}

fn control_timeout_response() -> Response {
    http_error(
        StatusCode::GATEWAY_TIMEOUT,
        ErrorCode::NetworkError,
        "control request timed out",
        true,
        None,
        BTreeMap::new(),
    )
}

fn registry_http_error(error: &RegistryError) -> Response {
    if let RegistryError::StorageLimit {
        resource,
        required,
        available,
    } = error
    {
        let mut details = BTreeMap::new();
        details.insert("resource".to_owned(), json!(resource));
        details.insert("required_bytes".to_owned(), json!(required));
        details.insert("available_bytes".to_owned(), json!(available));
        return http_error(
            StatusCode::INSUFFICIENT_STORAGE,
            ErrorCode::TransferStorageLimit,
            "The transfer does not have enough storage space.",
            false,
            None,
            details,
        );
    }
    http_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        error.code(),
        "the remote Registry operation failed",
        error.code().default_retryable(),
        None,
        BTreeMap::new(),
    )
}

fn cli_http_error(error: &CliError) -> Response {
    http_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        error.code,
        &error.message,
        error.retryable,
        None,
        BTreeMap::new(),
    )
}

async fn models_handler(
    State(state): State<Arc<HttpState>>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async {
        if let Err(response) = authorize_catalog_request(&state, &headers).await {
            return response;
        }
        let Some((cursor, limit)) = parse_models_query(uri.query()) else {
            return invalid_catalog_request_response();
        };
        catalog_page_response(
            &state,
            RemoteCatalogFilter::All,
            cursor.as_deref(),
            limit,
            None,
            "list",
        )
        .await
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn models_resolve_handler(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        let headers = request.headers().clone();
        if let Err(response) = authorize_catalog_request(&state, &headers).await {
            return response;
        }
        let request: ResolveRequest =
            match decode_control_json(request, "catalog resolve request").await {
                Ok(request) => request,
                Err(response) => return response,
            };
        if !(1..=256).contains(&request.limit)
            || request
                .content_digest
                .as_deref()
                .is_some_and(|digest| decode_lower_hex_32(digest).is_none())
            || request
                .expected_set_digest
                .as_deref()
                .is_some_and(|digest| decode_lower_hex_32(digest).is_none())
        {
            return invalid_catalog_request_response();
        }
        let selector_count = usize::from(request.query.is_some())
            + usize::from(request.model_id.is_some())
            + usize::from(request.content_digest.is_some());
        if selector_count != 1 || request.query.as_deref().is_some_and(str::is_empty) {
            return invalid_catalog_request_response();
        }
        let (filter, filter_key) = if let Some(query) = request.query {
            (
                RemoteCatalogFilter::Query(query.clone()),
                format!("query:{query}"),
            )
        } else if let Some(model_id) = request.model_id {
            (
                RemoteCatalogFilter::ModelId(model_id.clone()),
                format!("model_id:{model_id}"),
            )
        } else if let Some(content_digest) = request.content_digest {
            let Ok(content_digest) = content_digest.parse::<ContentDigest>() else {
                return invalid_catalog_request_response();
            };
            (
                RemoteCatalogFilter::ContentDigest(content_digest.clone()),
                format!("content_digest:{content_digest}"),
            )
        } else {
            unreachable!("selector count checked above")
        };
        let response = catalog_page_response(
            &state,
            filter,
            request.cursor.as_deref(),
            request.limit,
            request.expected_set_digest.as_deref(),
            &filter_key,
        )
        .await;
        if response.status() == StatusCode::OK {
            return response;
        }
        if response.status() != StatusCode::NOT_FOUND {
            return response;
        }
        if request.cursor.is_none() {
            return http_error(
                StatusCode::NOT_FOUND,
                ErrorCode::ModelNotFound,
                "No exportable remote model matches the requested selector.",
                false,
                None,
                BTreeMap::new(),
            );
        }
        response
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn authorize_catalog_request(
    state: &HttpState,
    headers: &HeaderMap,
) -> Result<ServerSessionRecord, Response> {
    let _auth_epoch = state.auth_epoch.lock().await;
    authorize_catalog_request_without_epoch(state, headers).await
}

async fn authorize_catalog_request_without_epoch(
    state: &HttpState,
    headers: &HeaderMap,
) -> Result<ServerSessionRecord, Response> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Err(http_error(
            StatusCode::UNAUTHORIZED,
            ErrorCode::AuthRequired,
            "Authorization: Bearer is required.",
            false,
            None,
            BTreeMap::new(),
        ));
    };
    let Ok(value) = value.to_str() else {
        return Err(auth_revoked_response());
    };
    let Some(token) = value
        .strip_prefix("Bearer ")
        .filter(|token| !token.is_empty())
    else {
        return Err(auth_revoked_response());
    };
    match state
        .registry
        .lock()
        .await
        .authorize_server_session(&token_digest(token), &now_timestamp())
    {
        Ok(ServerSessionAuthorization::Authorized(session)) => Ok(session),
        Ok(ServerSessionAuthorization::Expired) => Err(auth_session_error_response(
            ErrorCode::AuthExpired,
            "The authentication session has expired.",
        )),
        Ok(ServerSessionAuthorization::Revoked | ServerSessionAuthorization::Invalid) => {
            Err(auth_revoked_response())
        }
        Err(error) => Err(registry_http_error(&error)),
    }
}

fn auth_revoked_response() -> Response {
    auth_session_error_response(
        ErrorCode::AuthRevoked,
        "The authentication session was revoked or belongs to an old key generation.",
    )
}

fn auth_session_error_response(code: ErrorCode, message: &str) -> Response {
    http_error(
        StatusCode::UNAUTHORIZED,
        code,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}

fn parse_models_query(query: Option<&str>) -> Option<(Option<String>, u16)> {
    let mut cursor = None;
    let mut limit = 100_u16;
    let mut limit_seen = false;
    let Some(query) = query else {
        return Some((cursor, limit));
    };
    if query.is_empty() {
        return Some((cursor, limit));
    }
    for item in query.split('&') {
        let (name, value) = item.split_once('=')?;
        match name {
            "cursor" if cursor.is_none() && !value.is_empty() => cursor = Some(value.to_owned()),
            "limit" if !limit_seen => {
                limit = value
                    .parse::<u16>()
                    .ok()
                    .filter(|value| (1..=256).contains(value))?;
                limit_seen = true;
            }
            _ => return None,
        }
    }
    Some((cursor, limit))
}

async fn catalog_page_response(
    state: &HttpState,
    filter: RemoteCatalogFilter,
    cursor: Option<&str>,
    limit: u16,
    expected_set_digest: Option<&str>,
    filter_key: &str,
) -> Response {
    let list_request = matches!(filter, RemoteCatalogFilter::All);
    let filter_digest = lower_hex(&Sha256::digest(filter_key.as_bytes()));
    let decoded = if let Some(cursor) = cursor {
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(cursor)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<CatalogCursor>(&bytes).ok());
        let Some(decoded) = decoded else {
            return invalid_catalog_cursor_response("malformed");
        };
        if decoded.filter_digest != filter_digest {
            return invalid_catalog_cursor_response("filter_mismatch");
        }
        Some(decoded)
    } else {
        None
    };
    let page = match state.registry.lock().await.remote_catalog_page(
        &filter,
        decoded.as_ref().map(|cursor| &cursor.last_model_id),
        usize::from(limit),
    ) {
        Ok(page) => page,
        Err(error) => return registry_http_error(&error),
    };
    if !page.cursor_found {
        return invalid_catalog_cursor_response("position_missing");
    }
    if decoded
        .as_ref()
        .is_some_and(|cursor| cursor.set_digest != page.set_digest)
        || expected_set_digest.is_some_and(|expected| expected != page.set_digest)
    {
        return invalid_catalog_cursor_response("set_digest_mismatch");
    }
    if page.models.is_empty() && !list_request {
        if cursor.is_some() {
            return invalid_catalog_cursor_response("position_not_issued");
        }
        return http_error(
            StatusCode::NOT_FOUND,
            ErrorCode::ModelNotFound,
            "No exportable remote model matches the requested selector.",
            false,
            None,
            BTreeMap::new(),
        );
    }
    let items = match page
        .models
        .into_iter()
        .map(catalog_model)
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(items) => items,
        Err(error) => return registry_http_error(&error),
    };
    let next_cursor = if page.has_more {
        let Some(last_model_id) = items.last().map(|model| model.model_id.clone()) else {
            return registry_http_error(&RegistryError::InvalidData(
                "remote catalog produced an empty non-final page".to_owned(),
            ));
        };
        let cursor = CatalogCursor {
            last_model_id,
            set_digest: page.set_digest.clone(),
            filter_digest,
        };
        match serde_json::to_vec(&cursor) {
            Ok(bytes) => Some(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)),
            Err(_) => {
                return registry_http_error(&RegistryError::InvalidData(
                    "cannot encode remote catalog cursor".to_owned(),
                ));
            }
        }
    } else {
        None
    };
    (
        StatusCode::OK,
        Json(CatalogPage {
            api_version: "1".to_owned(),
            items,
            next_cursor,
            set_digest: page.set_digest,
        }),
    )
        .into_response()
}

fn catalog_model(
    catalog_model: modelship_core::v1::registry::RemoteCatalogModel,
) -> Result<CatalogModel, RegistryError> {
    let model = catalog_model.model;
    let content_digest = catalog_model.content_digest;
    let name = remote_catalog_model_name(&model)?;
    let file_count = model.file_count.ok_or_else(|| {
        RegistryError::InvalidData("catalog model is missing its file count".to_owned())
    })?;
    let size_bytes = model.size_bytes.ok_or_else(|| {
        RegistryError::InvalidData("catalog model is missing its byte size".to_owned())
    })?;
    let latest_task_id = model.latest_task_id.ok_or_else(|| {
        RegistryError::InvalidData("catalog model is missing its latest task".to_owned())
    })?;
    let resolved_revision = model.resolved_revision;
    let origin = json!({
        "source": model.source,
        "name": name,
        "resolved_revision": resolved_revision,
        "source_peer_id": model.source_peer_id,
        "description": "direct source reported by this peer",
        "latest_task_id": latest_task_id,
        "created_at": model.created_at,
        "updated_at": model.updated_at,
    });
    if serde_json::to_vec(&origin).map_or(true, |encoded| encoded.len() > 4 * 1024) {
        return Err(RegistryError::InvalidData(
            "catalog model origin exceeds the remote provenance limit".to_owned(),
        ));
    }
    Ok(CatalogModel {
        model_id: model.model_id,
        name: origin["name"].as_str().unwrap_or_default().to_owned(),
        content_digest: content_digest.to_string(),
        resolved_revision: origin["resolved_revision"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        size_bytes,
        file_count,
        origin: Some(origin),
    })
}

fn invalid_catalog_request_response() -> Response {
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidArgument,
        "invalid catalog query",
        false,
        None,
        BTreeMap::new(),
    )
}

fn invalid_catalog_cursor_response(reason: &str) -> Response {
    let mut details = BTreeMap::new();
    details.insert("reason".to_owned(), json!(reason));
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidCursor,
        "The catalog cursor does not match the current result set.",
        false,
        None,
        details,
    )
}

async fn future_route_handler(State(state): State<Arc<HttpState>>, uri: Uri) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return http_error(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "too many concurrent control requests",
            true,
            Some(1),
            BTreeMap::new(),
        );
    };
    let capability = capability_for_path(uri.path());
    let mut details = BTreeMap::new();
    details.insert("required_capability".to_owned(), json!(capability));
    http_error(
        StatusCode::NOT_IMPLEMENTED,
        ErrorCode::RemoteCapabilityUnavailable,
        &format!("the {capability} capability is not enabled by this peer version"),
        false,
        None,
        details,
    )
}

fn capability_for_path(path: &str) -> &'static str {
    if path.starts_with("/api/v1/auth/") {
        "auth"
    } else if path.starts_with("/api/v1/models") {
        "catalog"
    } else if path.starts_with("/api/v1/exports/") && path.contains("/files/") {
        "download"
    } else if path.starts_with("/api/v1/exports") {
        "export"
    } else if path.starts_with("/api/v1/transfers") {
        "upload"
    } else {
        "unknown"
    }
}

fn info_document(
    state: &HttpState,
    nonce_text: &str,
    nonce: [u8; 32],
) -> Result<InfoResponse, String> {
    let expires = OffsetDateTime::now_utc() + time::Duration::seconds(INFO_PROOF_TTL_SECONDS);
    info_document_at(state, nonce_text, nonce, expires)
}

fn info_document_at(
    state: &HttpState,
    nonce_text: &str,
    nonce: [u8; 32],
    expires: OffsetDateTime,
) -> Result<InfoResponse, String> {
    let expires_seconds = u64::try_from(expires.unix_timestamp())
        .map_err(|error| format!("cannot encode info proof expiry: {error}"))?;
    let generation = state.key_generation.load(Ordering::Acquire);
    let message = info_proof_message(
        state.public_key,
        state.tls_spki,
        nonce,
        generation,
        expires_seconds,
    );
    let signature = state.signing_key.sign(&message).to_bytes();
    Ok(InfoResponse {
        api_version: "1".to_owned(),
        capabilities: vec![
            "info".to_owned(),
            "auth".to_owned(),
            "catalog".to_owned(),
            "export".to_owned(),
            "download".to_owned(),
            "upload".to_owned(),
        ],
        node_id: state.node_id.clone(),
        node_public_key: state.public_key_hex.clone(),
        tls_spki_sha256: state.tls_spki_hex.clone(),
        key_generation: generation,
        expires_at: format_timestamp(expires),
        nonce: nonce_text.to_owned(),
        proof: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signature),
    })
}

fn append_proof_field(message: &mut Vec<u8>, tag: u16, value: &[u8]) {
    message.extend_from_slice(&tag.to_be_bytes());
    message.extend_from_slice(&u32::try_from(value.len()).unwrap_or(u32::MAX).to_be_bytes());
    message.extend_from_slice(value);
}

fn invalid_nonce_response() -> Response {
    let mut details = BTreeMap::new();
    details.insert("parameter".to_owned(), json!("nonce"));
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidArgument,
        "nonce must be exactly 32 bytes encoded as unpadded base64url",
        false,
        None,
        details,
    )
}

fn http_error(
    status: StatusCode,
    code: ErrorCode,
    message: &str,
    retryable: bool,
    retry_after_seconds: Option<u64>,
    details: BTreeMap<String, Value>,
) -> Response {
    let mut response = (
        status,
        Json(HttpErrorEnvelope {
            api_version: "1",
            error: HttpError {
                code: code.as_str(),
                message: message.to_owned(),
                retryable,
                retry_after_seconds,
                details,
            },
        }),
    )
        .into_response();
    if let Some(seconds) = retry_after_seconds
        && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
    {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

fn lower_hex(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(result, "{byte:02x}");
    }
    result
}

fn now_timestamp() -> String {
    format_timestamp(OffsetDateTime::now_utc())
}

fn next_revocation_retry_at(session: &ClientSessionRecord) -> String {
    let previous_seconds = session
        .next_retry_at
        .as_deref()
        .and_then(|next| OffsetDateTime::parse(next, &Rfc3339).ok())
        .zip(OffsetDateTime::parse(&session.updated_at, &Rfc3339).ok())
        .map_or(60, |(next, updated)| (next - updated).whole_seconds());
    let delay = previous_seconds.saturating_mul(2).clamp(60, 60 * 60);
    format_timestamp(OffsetDateTime::now_utc() + time::Duration::seconds(delay))
}

fn format_timestamp(value: OffsetDateTime) -> String {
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

fn is_runtime_failure(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::ServerError
            | ErrorCode::ServerPortInUse
            | ErrorCode::TlsVerificationFailed
            | ErrorCode::RegistryOpenFailed
    )
}

fn tls_error(message: impl Into<String>) -> CliError {
    server_error(ErrorCode::TlsVerificationFailed, message)
}

#[allow(clippy::needless_pass_by_value)]
fn file_error(operation: &str, path: &Path, error: io::Error) -> CliError {
    server_error(
        ErrorCode::ServerError,
        format!("{operation} {}: {error}", path.display()),
    )
}

#[allow(clippy::needless_pass_by_value)]
fn registry_cli_error(error: RegistryError) -> CliError {
    server_error(error.code(), error.to_string())
}

fn server_error(code: ErrorCode, message: impl Into<String>) -> CliError {
    CliError {
        code,
        message: message.into(),
        retryable: code.default_retryable(),
        action: None,
        details: BTreeMap::new(),
    }
}

fn remote_error(code: ErrorCode, message: impl Into<String>) -> CliError {
    CliError {
        code,
        message: message.into(),
        retryable: code.default_retryable(),
        action: None,
        details: BTreeMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use base64::Engine as _;
    use ed25519_dalek::SigningKey;
    use http_body_util::BodyExt as _;
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn remote_error_payloads_keep_fields_across_http_and_embedded_statuses() {
        let examples: Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/remote-api-v1.examples.json"
        ))
        .unwrap();
        let mut checked = 0;
        for example in examples["examples"].as_array().unwrap() {
            let document = &example["document"];
            if !document["error"].is_object() {
                continue;
            }
            let mut expected_details = document["error"]["details"].clone();
            if !document["error"]["retry_after_seconds"].is_null() {
                expected_details["retry_after_seconds"] =
                    document["error"]["retry_after_seconds"].clone();
            }
            let http = RemoteControlResponse {
                status: StatusCode::from_u16(
                    u16::try_from(example["status"].as_u64().unwrap()).unwrap(),
                )
                .unwrap(),
                body: Bytes::from(serde_json::to_vec(document).unwrap()),
            };
            for error in [
                decode_remote_control_response::<Value>(&http).unwrap_err(),
                decode_embedded_remote_error(Some(document), "export").unwrap(),
                decode_embedded_remote_error(Some(document), "transfer").unwrap(),
            ] {
                assert_eq!(
                    error.code.as_str(),
                    document["error"]["code"].as_str().unwrap()
                );
                assert_eq!(
                    error.message,
                    document["error"]["message"].as_str().unwrap()
                );
                assert_eq!(
                    error.retryable,
                    document["error"]["retryable"].as_bool().unwrap()
                );
                assert!(error.action.is_none());
                assert_eq!(
                    serde_json::to_value(error.details).unwrap(),
                    expected_details
                );
            }
            checked += 1;
        }
        assert!(checked > 0);
    }

    #[test]
    fn embedded_remote_errors_reject_missing_and_invalid_documents() {
        let valid = json!({
            "api_version": "1",
            "error": {
                "code": "RATE_LIMITED", "message": "wait", "retryable": true,
                "retry_after_seconds": 2, "details": {}
            }
        });
        let mut malformed = vec![json!({}), json!({"success": true})];
        for (pointer, value) in [
            ("/api_version", json!("2")),
            ("/error/code", json!("UNKNOWN_CODE")),
            ("/error/message", json!("")),
            ("/error/retryable", json!(false)),
            ("/error/retry_after_seconds", json!(0)),
        ] {
            let mut document = valid.clone();
            *document.pointer_mut(pointer).unwrap() = value;
            malformed.push(document);
        }
        let mut unknown_field = valid;
        unknown_field["error"]["extra"] = Value::Null;
        malformed.push(unknown_field);
        for operation in ["export", "transfer"] {
            let missing = decode_embedded_remote_error(None, operation).unwrap_err();
            assert_eq!(missing.code, ErrorCode::RemoteProtocolMismatch);
            assert_eq!(
                missing.message,
                format!("the failed {operation} omitted its error document")
            );
            for document in &malformed {
                let error = decode_embedded_remote_error(Some(document), operation).unwrap();
                assert_eq!(error.code, ErrorCode::RemoteProtocolMismatch, "{document}");
                assert!(!error.retryable);
            }
        }
    }

    fn decode_hex<const N: usize>(value: &str) -> [u8; N] {
        let decoded = value
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| {
                let pair = std::str::from_utf8(pair).unwrap();
                u8::from_str_radix(pair, 16).unwrap()
            })
            .collect::<Vec<_>>();
        decoded.try_into().unwrap()
    }

    fn settings(key_generation: u64, cert_ref: &str, key_ref: &str) -> ServerSettingsRecord {
        ServerSettingsRecord {
            desired_running: false,
            host: "127.0.0.1".to_owned(),
            port: 42137,
            foreground: false,
            key_generation,
            bootstrap_key_ref: BOOTSTRAP_KEY_REF.to_owned(),
            tls_mode: TlsMode::SelfSigned,
            tls_cert_ref: cert_ref.to_owned(),
            tls_key_ref: key_ref.to_owned(),
            tls_spki_sha256: "a".repeat(64),
            last_error_code: None,
            last_error_message: None,
            updated_at: "2026-10-29T00:00:00.000Z".to_owned(),
        }
    }

    #[test]
    fn active_export_stream_revocation_is_session_scoped_and_self_cleaning() {
        let active = Arc::new(ActiveExportStreams::default());
        let first = active.register("ses_first");
        let second = active.register("ses_second");

        active.cancel_session("ses_first");
        assert!(first.cancellation.canceled.load(Ordering::Acquire));
        assert!(!second.cancellation.canceled.load(Ordering::Acquire));
        assert_eq!(
            active
                .streams
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            2
        );

        drop(first);
        drop(second);
        assert!(
            active
                .streams
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );
    }

    #[tokio::test]
    async fn p36_export_close_is_scoped_and_waits_for_the_actual_stream_owner() {
        let active = Arc::new(ActiveExportStreams::default());
        let export_id = ExportId::new();
        let other_id = ExportId::new();
        let first = active.register_export("same-session", Some(export_id.clone()), None);
        let reader_owner = first.clone();
        let other = active.register_export("same-session", Some(other_id), None);
        let closing = {
            let active = Arc::clone(&active);
            tokio::spawn(async move {
                active.cancel_export_and_wait(&export_id).await;
            })
        };
        first.canceled().await;
        assert!(!other.cancellation.canceled.load(Ordering::Acquire));
        drop(first);
        assert!(!closing.is_finished());
        drop(reader_owner);
        timeout(Duration::from_secs(1), closing)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(active.matching(|_, _| true).len(), 1);
        drop(other);
        assert!(active.matching(|_, _| true).is_empty());
    }

    #[tokio::test]
    async fn revoked_export_body_aborts_before_emitting_another_frame() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("model.bin");
        fs::write(&path, vec![7_u8; STREAM_BUFFER_SIZE + 1]).unwrap();
        let active = Arc::new(ActiveExportStreams::default());
        let cancellation = active.register("ses_stream");
        let global = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        let peer = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        let mut body = ExportFileBody {
            reader: Some(File::open(path).unwrap()),
            pending_read: None,
            remaining: u64::try_from(STREAM_BUFFER_SIZE + 1).unwrap(),
            buffer: vec![0_u8; STREAM_BUFFER_SIZE],
            cancellation,
            global_permit: Arc::new(global),
            peer_permit: Arc::new(peer),
        };

        active.cancel_session("ses_stream");
        let error = body
            .frame()
            .await
            .expect("revoked body must yield an error frame")
            .expect_err("revoked body must not yield file bytes");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
        assert!(hyper::body::Body::is_end_stream(&body));
    }

    #[test]
    fn bootstrap_key_rotation_recovers_both_transaction_sides() {
        let directory = TempDir::new().unwrap();
        prepare_remote_directories(directory.path()).unwrap();
        let old_key = format!(
            "msk_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([1_u8; 32])
        );
        let new_key = format!(
            "msk_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([2_u8; 32])
        );
        let key_path = directory.path().join(BOOTSTRAP_KEY_REF);
        let journal = BootstrapKeyRotationJournal {
            format_version: 1,
            previous_generation: 1,
            next_generation: 2,
            previous_key: old_key.clone(),
            next_key_sha256: lower_hex(&Sha256::digest(new_key.as_bytes())),
        };

        atomic_write_private(&key_path, new_key.as_bytes()).unwrap();
        write_bootstrap_key_rotation(directory.path(), &journal).unwrap();
        recover_bootstrap_key_rotation(
            directory.path(),
            Some(&settings(1, "unused.cert.der", "unused.key.der")),
        )
        .unwrap();
        assert_eq!(fs::read_to_string(&key_path).unwrap(), old_key);
        assert!(!directory.path().join(BOOTSTRAP_KEY_ROTATION_REF).exists());

        atomic_write_private(&key_path, new_key.as_bytes()).unwrap();
        write_bootstrap_key_rotation(directory.path(), &journal).unwrap();
        recover_bootstrap_key_rotation(
            directory.path(),
            Some(&settings(2, "unused.cert.der", "unused.key.der")),
        )
        .unwrap();
        assert_eq!(fs::read_to_string(&key_path).unwrap(), new_key);
        assert!(!directory.path().join(BOOTSTRAP_KEY_ROTATION_REF).exists());
    }

    #[test]
    fn unreferenced_managed_tls_files_are_removed_without_touching_unknown_files() {
        let directory = TempDir::new().unwrap();
        prepare_remote_directories(directory.path()).unwrap();
        let kept_cert = format!("{TLS_DIRECTORY}/{}.cert.der", "a".repeat(64));
        let kept_key = format!("{TLS_DIRECTORY}/{}.key.der", "a".repeat(64));
        let stale = format!("{TLS_DIRECTORY}/{}.cert.pem", "b".repeat(64));
        let unknown = directory.path().join(TLS_DIRECTORY).join("operator-note");
        for reference in [&kept_cert, &kept_key, &stale] {
            atomic_write_private(&directory.path().join(reference), b"fixture").unwrap();
        }
        atomic_write_private(&unknown, b"keep").unwrap();

        cleanup_unreferenced_tls(
            directory.path(),
            Some(&settings(1, &kept_cert, &kept_key)),
            None,
        )
        .unwrap();

        assert!(directory.path().join(kept_cert).is_file());
        assert!(directory.path().join(kept_key).is_file());
        assert!(!directory.path().join(stale).exists());
        assert!(unknown.is_file());
    }

    #[test]
    fn disabled_http_paths_report_their_frozen_capability() {
        for (path, capability) in [
            ("/api/v1/auth/challenges", "auth"),
            ("/api/v1/models", "catalog"),
            ("/api/v1/models/resolve", "catalog"),
            ("/api/v1/exports", "export"),
            ("/api/v1/exports/exp_example", "export"),
            ("/api/v1/exports/exp_example/manifest", "export"),
            ("/api/v1/exports/exp_example/files/0", "download"),
            ("/api/v1/transfers", "upload"),
            ("/api/v1/transfers/xfr_example/commit", "upload"),
            ("/api/v1/not-a-frozen-operation", "unknown"),
        ] {
            assert_eq!(capability_for_path(path), capability, "{path}");
        }
    }

    #[test]
    fn info_proof_matches_the_frozen_p23_vector() {
        let directory = TempDir::new().unwrap();
        let registry = Registry::open(&directory.path().join("registry-v2.db")).unwrap();
        let seed =
            decode_hex::<32>("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
        let public_key =
            decode_hex::<32>("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
        let tls_spki =
            decode_hex::<32>("a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf");
        let state = HttpState {
            home: directory.path().to_path_buf(),
            registry: Arc::new(Mutex::new(registry)),
            node_id: "node_21fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b9"
                .parse()
                .unwrap(),
            public_key,
            public_key_hex: lower_hex(&public_key),
            signing_key: SigningKey::from_bytes(&seed),
            tls_spki,
            tls_spki_hex: lower_hex(&tls_spki),
            key_generation: Arc::new(AtomicU64::new(7)),
            control_slots: Arc::new(Semaphore::new(CONTROL_REQUEST_LIMIT)),
            reserved_control_slots: Arc::new(Semaphore::new(RESERVED_CONTROL_REQUEST_LIMIT)),
            export_stream_slots: Arc::new(Semaphore::new(EXPORT_STREAM_LIMIT)),
            export_peer_slots: Mutex::new(BTreeMap::new()),
            receive_stream_slots: Arc::new(Semaphore::new(RECEIVE_STREAM_LIMIT)),
            receive_peer_slots: Mutex::new(BTreeMap::new()),
            export_job_slots: Arc::new(Semaphore::new(EXPORT_JOB_LIMIT)),
            export_queue_slots: Arc::new(Semaphore::new(EXPORT_JOB_QUEUE_LIMIT)),
            hash_job_slots: Arc::new(Semaphore::new(HASH_JOB_LIMIT)),
            preparing_exports: Mutex::new(BTreeMap::new()),
            closing_exports: Mutex::new(BTreeMap::new()),
            export_cancel: Arc::new(AtomicBool::new(false)),
            active_export_streams: Arc::new(ActiveExportStreams::default()),
            receive_cancel: Arc::new(AtomicBool::new(false)),
            active_receive_streams: Arc::new(ActiveExportStreams::default()),
            operation_locks: Mutex::new(BTreeMap::new()),
            committing_transfers: Mutex::new(BTreeSet::new()),
            managed_object_locks: Arc::new(Mutex::new(BTreeMap::new())),
            staging_locks: Arc::new(Mutex::new(BTreeMap::new())),
            changed: Arc::new(tokio::sync::Notify::new()),
            auth_epoch: Arc::new(Mutex::new(())),
            challenges: Mutex::new(ChallengeCache::default()),
            auth_rate: Mutex::new(AuthRateState::default()),
        };
        let nonce = std::array::from_fn::<_, 32, _>(|index| u8::try_from(index).unwrap());
        let nonce_text = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(nonce);
        let expires = OffsetDateTime::from_unix_timestamp(0x6b36_ec80).unwrap();

        let response = info_document_at(&state, &nonce_text, nonce, expires).unwrap();

        assert_eq!(response.api_version, "1");
        assert_eq!(
            response.capabilities,
            ["info", "auth", "catalog", "export", "download", "upload"]
        );
        assert_eq!(response.key_generation, 7);
        assert_eq!(response.nonce, nonce_text);
        assert_eq!(
            response.proof,
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(decode_hex::<64>(
                "77b016cb315e194da4c589c558d0c1455e64033f1c9916dde5ff03594c65d6af24c149f8ca1ec6a0135aa1cabf0a09b42079c8fce252f375bfdb1c497beccd03"
            ))
        );
    }

    #[test]
    fn nonce_query_is_closed_and_unambiguous() {
        assert_eq!(parse_nonce_query(Some("nonce=abc")), Some("abc"));
        assert_eq!(parse_nonce_query(None), None);
        assert_eq!(parse_nonce_query(Some("")), None);
        assert_eq!(parse_nonce_query(Some("nonce=")), None);
        assert_eq!(parse_nonce_query(Some("nonce=a&nonce=b")), None);
        assert_eq!(parse_nonce_query(Some("other=a")), None);
    }

    fn catalog_page() -> CatalogPage {
        CatalogPage {
            api_version: "1".to_owned(),
            items: vec![CatalogModel {
                model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
                name: "Acme/Fixture".to_owned(),
                content_digest: "a".repeat(64),
                resolved_revision: "fixture-commit".to_owned(),
                size_bytes: 42,
                file_count: 2,
                origin: Some(json!({
                    "source": "huggingface",
                    "name": "Acme/Fixture",
                })),
            }],
            next_cursor: Some("opaque-cursor".to_owned()),
            set_digest: "b".repeat(64),
        }
    }

    #[test]
    fn remote_protocol_ids_and_catalog_pages_are_strictly_bounded() {
        assert!(valid_remote_ulid("ses_01ARZ3NDEKTSV4RRFFQ69G5FAV", "ses_"));
        assert!(!valid_remote_ulid("ses_01arz3ndektsv4rrffq69g5fav", "ses_"));
        assert!(!valid_remote_ulid("ses_81ARZ3NDEKTSV4RRFFQ69G5FAV", "ses_"));
        assert!(validate_catalog_page(&catalog_page(), 1).is_ok());

        let mut page = catalog_page();
        page.items[0].origin = Some(json!({
            "a": 1, "b": 2, "c": 3, "d": 4, "e": 5,
            "f": 6, "g": 7, "h": 8, "i": 9,
        }));
        assert_eq!(
            validate_catalog_page(&page, 1).unwrap_err().code,
            ErrorCode::RemoteProtocolMismatch
        );

        let mut page = catalog_page();
        page.items.push(page.items[0].clone());
        assert_eq!(
            validate_catalog_page(&page, 2).unwrap_err().code,
            ErrorCode::RemoteProtocolMismatch
        );

        let mut page = catalog_page();
        page.set_digest = "A".repeat(64);
        assert_eq!(
            validate_catalog_page(&page, 1).unwrap_err().code,
            ErrorCode::RemoteProtocolMismatch
        );
    }

    #[test]
    fn remote_catalog_cursor_binds_peer_generation_and_filter() {
        let peer = RemotePeerRecord {
            node_id: format!("node_{}", "a".repeat(64)).parse().unwrap(),
            node_public_key: "b".repeat(64),
            alias: Some("gpu-b".to_owned()),
            last_observed_ip: Some("127.0.0.1".to_owned()),
            catalog_generation: 7,
            created_at: "2026-10-30T00:00:00.000Z".to_owned(),
            updated_at: "2026-10-30T00:00:00.000Z".to_owned(),
        };
        let cursor = RemoteCatalogPageCursor {
            peer_node_id: peer.node_id.clone(),
            peer_catalog_generation: peer.catalog_generation,
            remote_cursor: "server-cursor".to_owned(),
            set_digest: "c".repeat(64),
            filter_digest: remote_catalog_filter_digest("list"),
        };
        let encoded = encode_remote_catalog_page_cursor(&cursor).unwrap();
        assert_eq!(
            decode_remote_catalog_page_cursor(Some(&encoded), &peer, "list")
                .unwrap()
                .unwrap()
                .remote_cursor,
            "server-cursor"
        );
        assert_eq!(
            decode_remote_catalog_page_cursor(Some(&encoded), &peer, "query:other")
                .unwrap_err()
                .code,
            ErrorCode::InvalidCursor
        );
        let mut changed = peer;
        changed.catalog_generation += 1;
        assert_eq!(
            decode_remote_catalog_page_cursor(Some(&encoded), &changed, "list")
                .unwrap_err()
                .code,
            ErrorCode::InvalidCursor
        );
    }

    #[test]
    fn peer_page_digest_tracks_observed_ip_changes() {
        let peer = RemotePeerRecord {
            node_id: format!("node_{}", "a".repeat(64)).parse().unwrap(),
            node_public_key: "b".repeat(64),
            alias: Some("gpu-b".to_owned()),
            last_observed_ip: Some("10.0.0.8".to_owned()),
            catalog_generation: 7,
            created_at: "2026-10-30T00:00:00.000Z".to_owned(),
            updated_at: "2026-10-30T00:00:00.000Z".to_owned(),
        };
        let mut peers = vec![(peer, Vec::new())];
        let original = remote_peer_set_digest(&peers);
        peers[0].0.last_observed_ip = Some("10.0.0.9".to_owned());
        assert_ne!(remote_peer_set_digest(&peers), original);
    }

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn p27_data_control_and_reserved_revoke_limits_are_exact_and_independent() {
        let directory = TempDir::new().unwrap();
        let public_key = SigningKey::from_bytes(&[3_u8; 32])
            .verifying_key()
            .to_bytes();
        let state = Arc::new(HttpState {
            home: directory.path().to_path_buf(),
            registry: Arc::new(Mutex::new(
                Registry::open(&directory.path().join("registry-v2.db")).unwrap(),
            )),
            node_id: node_id_for_public_key(public_key),
            public_key,
            public_key_hex: lower_hex(&public_key),
            signing_key: SigningKey::from_bytes(&[3_u8; 32]),
            tls_spki: [4_u8; 32],
            tls_spki_hex: lower_hex(&[4_u8; 32]),
            key_generation: Arc::new(AtomicU64::new(1)),
            control_slots: Arc::new(Semaphore::new(CONTROL_REQUEST_LIMIT)),
            reserved_control_slots: Arc::new(Semaphore::new(RESERVED_CONTROL_REQUEST_LIMIT)),
            export_stream_slots: Arc::new(Semaphore::new(EXPORT_STREAM_LIMIT)),
            export_peer_slots: Mutex::new(BTreeMap::new()),
            receive_stream_slots: Arc::new(Semaphore::new(RECEIVE_STREAM_LIMIT)),
            receive_peer_slots: Mutex::new(BTreeMap::new()),
            export_job_slots: Arc::new(Semaphore::new(EXPORT_JOB_LIMIT)),
            export_queue_slots: Arc::new(Semaphore::new(EXPORT_JOB_QUEUE_LIMIT)),
            hash_job_slots: Arc::new(Semaphore::new(HASH_JOB_LIMIT)),
            preparing_exports: Mutex::new(BTreeMap::new()),
            closing_exports: Mutex::new(BTreeMap::new()),
            export_cancel: Arc::new(AtomicBool::new(false)),
            active_export_streams: Arc::new(ActiveExportStreams::default()),
            receive_cancel: Arc::new(AtomicBool::new(false)),
            active_receive_streams: Arc::new(ActiveExportStreams::default()),
            operation_locks: Mutex::new(BTreeMap::new()),
            committing_transfers: Mutex::new(BTreeSet::new()),
            managed_object_locks: Arc::new(Mutex::new(BTreeMap::new())),
            staging_locks: Arc::new(Mutex::new(BTreeMap::new())),
            changed: Arc::new(tokio::sync::Notify::new()),
            auth_epoch: Arc::new(Mutex::new(())),
            challenges: Mutex::new(ChallengeCache::default()),
            auth_rate: Mutex::new(AuthRateState::default()),
        });

        let remote = RemoteServer::new(directory.path().join("client"));
        let download_permits = Arc::clone(&remote.download_slots)
            .acquire_many_owned(u32::try_from(DOWNLOAD_STREAM_LIMIT).unwrap())
            .await
            .unwrap();
        assert!(remote.download_slots.try_acquire().is_err());
        let upload_permits = Arc::clone(&remote.upload_slots)
            .acquire_many_owned(u32::try_from(UPLOAD_STREAM_LIMIT).unwrap())
            .await
            .unwrap();
        assert!(remote.upload_slots.try_acquire().is_err());
        let export_stream_permits = Arc::clone(&state.export_stream_slots)
            .acquire_many_owned(u32::try_from(EXPORT_STREAM_LIMIT).unwrap())
            .await
            .unwrap();
        let export_job_permits = Arc::clone(&state.export_job_slots)
            .acquire_many_owned(u32::try_from(EXPORT_JOB_LIMIT).unwrap())
            .await
            .unwrap();
        let export_queue_permits = Arc::clone(&state.export_queue_slots)
            .acquire_many_owned(u32::try_from(EXPORT_JOB_QUEUE_LIMIT).unwrap())
            .await
            .unwrap();
        let hash_permits = Arc::clone(&state.hash_job_slots)
            .acquire_many_owned(u32::try_from(HASH_JOB_LIMIT).unwrap())
            .await
            .unwrap();
        assert!(state.export_stream_slots.try_acquire().is_err());
        assert!(state.export_job_slots.try_acquire().is_err());
        assert!(state.export_queue_slots.try_acquire().is_err());
        assert!(state.hash_job_slots.try_acquire().is_err());
        let receive_stream_permits = Arc::clone(&state.receive_stream_slots)
            .acquire_many_owned(u32::try_from(RECEIVE_STREAM_LIMIT).unwrap())
            .await
            .unwrap();
        assert!(state.receive_stream_slots.try_acquire().is_err());
        let peer_permit = acquire_export_peer_slot(&state, &state.node_id)
            .await
            .unwrap();
        assert!(
            acquire_export_peer_slot(&state, &state.node_id)
                .await
                .is_none()
        );
        let receive_peer_permit =
            transfer_server::acquire_receive_peer_slot(&state, &state.node_id)
                .await
                .unwrap();
        assert!(
            transfer_server::acquire_receive_peer_slot(&state, &state.node_id)
                .await
                .is_none()
        );
        assert!(
            acquire_status_control_slot(&state).is_some(),
            "saturated data pools must not consume a control slot"
        );

        let prefix = b"{\"padding\":\"";
        let suffix = b"\"}";
        let mut exact = Vec::with_capacity(CONTROL_JSON_LIMIT);
        exact.extend_from_slice(prefix);
        exact.resize(CONTROL_JSON_LIMIT - suffix.len(), b'a');
        exact.extend_from_slice(suffix);
        assert_eq!(exact.len(), CONTROL_JSON_LIMIT);
        let exact_request = Request::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(exact.clone()))
            .unwrap();
        assert!(
            decode_control_json::<Value>(exact_request, "boundary request")
                .await
                .is_ok()
        );
        exact.push(b' ');
        let oversized_request = Request::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(exact))
            .unwrap();
        assert!(
            decode_control_json::<Value>(oversized_request, "oversized request")
                .await
                .is_err()
        );

        let ordinary_permits = Arc::clone(&state.control_slots)
            .acquire_many_owned(u32::try_from(CONTROL_REQUEST_LIMIT).unwrap())
            .await
            .unwrap();
        let saturated = info_handler(
            State(Arc::clone(&state)),
            Uri::from_static("/api/v1/info?nonce=invalid"),
        )
        .await;
        assert_eq!(saturated.status(), StatusCode::TOO_MANY_REQUESTS);

        let invalid_revoke = Request::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let reserved_response = revoke_handler(State(Arc::clone(&state)), invalid_revoke).await;
        assert_eq!(reserved_response.status(), StatusCode::BAD_REQUEST);

        let reserved_permits = Arc::clone(&state.reserved_control_slots)
            .acquire_many_owned(u32::try_from(RESERVED_CONTROL_REQUEST_LIMIT).unwrap())
            .await
            .unwrap();
        let saturated_revoke = Request::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let saturated_response = revoke_handler(State(Arc::clone(&state)), saturated_revoke).await;
        assert_eq!(saturated_response.status(), StatusCode::TOO_MANY_REQUESTS);
        drop(reserved_permits);
        drop(ordinary_permits);
        drop(receive_peer_permit);
        drop(peer_permit);
        drop(receive_stream_permits);
        drop(hash_permits);
        drop(export_queue_permits);
        drop(export_job_permits);
        drop(export_stream_permits);
        drop(upload_permits);
        drop(download_permits);
    }

    #[test]
    fn public_pki_client_uses_the_frozen_webpki_root_set() {
        assert!(client_config(&ClientTrust::PublicPki).is_ok());
        assert!(!webpki_roots::TLS_SERVER_ROOTS.is_empty());
    }

    #[test]
    fn remote_model_time_fallback_is_stable_and_derived_from_the_model_id() {
        let model_id = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap();
        let first = remote_model_timestamp(&model_id).unwrap();
        let second = remote_model_timestamp(&model_id).unwrap();
        assert_eq!(first, second);
        assert!(OffsetDateTime::parse(&first, &Rfc3339).is_ok());
        assert_ne!(first, now_timestamp());
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn offline_logout_keeps_only_revoke_capability_and_retry_finishes_it() {
        let home_a = TempDir::new().unwrap();
        let home_b = TempDir::new().unwrap();
        let registry_a = Arc::new(Mutex::new(
            Registry::open(&home_a.path().join("registry-v2.db")).unwrap(),
        ));
        let registry_b = Arc::new(Mutex::new(
            Registry::open(&home_b.path().join("registry-v2.db")).unwrap(),
        ));
        let remote_a = RemoteServer::new(home_a.path().to_path_buf());
        let remote_b = RemoteServer::new(home_b.path().to_path_buf());
        let started = remote_b
            .start(
                &registry_b,
                ServerStartParams {
                    host: Some("127.0.0.1".to_owned()),
                    port: Some(0),
                    foreground: false,
                    bootstrap_key: None,
                    tls_cert: None,
                    tls_key: None,
                },
                None,
            )
            .await
            .unwrap();
        let IpcResult::Document(document) = started else {
            panic!("expected server action");
        };
        let OutputDocument::ServerAction(action) = *document else {
            panic!("expected server action");
        };
        let endpoint = action.data.server.connect_endpoints[0].clone();
        let fingerprint = action.data.server.tls_spki_sha256;
        let key = remote_b.key_show(&registry_b).await.unwrap();
        let IpcResult::Secret(key) = key else {
            panic!("expected bootstrap key");
        };
        let login = remote_a
            .login(
                &registry_a,
                AuthLoginParams {
                    remote: endpoint,
                    alias: Some("peer-b".to_owned()),
                    bootstrap_key: key.value,
                    fingerprint: Some(fingerprint),
                    ca_file: None,
                },
            )
            .await
            .unwrap();
        let IpcResult::Document(document) = login else {
            panic!("expected login document");
        };
        let OutputDocument::LoginResult(login) = *document else {
            panic!("expected login result");
        };
        let session_id = login.data.session_id;
        let node_id = login.data.peer.node_id;
        let revoke_reference = registry_a
            .lock()
            .await
            .client_sessions_for_peer(&node_id)
            .unwrap()[0]
            .revoke_credential_ref
            .clone()
            .unwrap();
        let revoke_token = read_credential(home_a.path(), &revoke_reference).unwrap();

        remote_b.stop(&registry_b).await.unwrap();
        let logout = remote_a
            .logout(
                &registry_a,
                AuthLogoutParams {
                    remote: Some("peer-b".to_owned()),
                    all: false,
                },
            )
            .await
            .unwrap();
        let IpcResult::Document(document) = logout else {
            panic!("expected logout document");
        };
        let OutputDocument::LogoutResult(logout) = *document else {
            panic!("expected logout result");
        };
        assert_eq!(logout.data.items[0].result, LogoutItemResult::Pending);
        let pending = registry_a
            .lock()
            .await
            .client_sessions_for_peer(&node_id)
            .unwrap()
            .into_iter()
            .find(|session| session.session_id == session_id)
            .unwrap();
        assert!(pending.disabled);
        assert!(pending.access_credential_ref.is_none());
        assert!(pending.revoke_credential_ref.is_some());
        assert_eq!(pending.revocation_state, ClientRevocationState::Pending);

        remote_b
            .start(
                &registry_b,
                ServerStartParams {
                    host: None,
                    port: None,
                    foreground: false,
                    bootstrap_key: None,
                    tls_cert: None,
                    tls_key: None,
                },
                None,
            )
            .await
            .unwrap();
        registry_a
            .lock()
            .await
            .disable_client_session(
                &node_id,
                &session_id,
                ClientRevocationState::Pending,
                Some("1970-01-01T00:00:00.000Z"),
                &now_timestamp(),
            )
            .unwrap();
        assert_eq!(
            remote_a
                .retry_pending_revocations(&registry_a)
                .await
                .unwrap(),
            1
        );
        let revoked = registry_a
            .lock()
            .await
            .client_sessions_for_peer(&node_id)
            .unwrap()
            .into_iter()
            .find(|session| session.session_id == session_id)
            .unwrap();
        assert!(revoked.access_credential_ref.is_none());
        assert!(revoked.revoke_credential_ref.is_none());
        assert_eq!(revoked.revocation_state, ClientRevocationState::Revoked);
        assert_eq!(
            registry_b
                .lock()
                .await
                .revoke_server_session(&session_id, &token_digest(&revoke_token), &now_timestamp(),)
                .unwrap(),
            ServerSessionRevokeResult::AlreadyRevoked
        );
        remote_b.stop(&registry_b).await.unwrap();
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn auth_rate_and_challenge_cache_are_bounded_and_prune_expired_state() {
        let directory = TempDir::new().unwrap();
        let public_key = SigningKey::from_bytes(&[7_u8; 32])
            .verifying_key()
            .to_bytes();
        let state = Arc::new(HttpState {
            home: directory.path().to_path_buf(),
            registry: Arc::new(Mutex::new(
                Registry::open(&directory.path().join("registry-v2.db")).unwrap(),
            )),
            node_id: node_id_for_public_key(public_key),
            public_key,
            public_key_hex: lower_hex(&public_key),
            signing_key: SigningKey::from_bytes(&[7_u8; 32]),
            tls_spki: [8_u8; 32],
            tls_spki_hex: lower_hex(&[8_u8; 32]),
            key_generation: Arc::new(AtomicU64::new(1)),
            control_slots: Arc::new(Semaphore::new(CONTROL_REQUEST_LIMIT)),
            reserved_control_slots: Arc::new(Semaphore::new(RESERVED_CONTROL_REQUEST_LIMIT)),
            export_stream_slots: Arc::new(Semaphore::new(EXPORT_STREAM_LIMIT)),
            export_peer_slots: Mutex::new(BTreeMap::new()),
            receive_stream_slots: Arc::new(Semaphore::new(RECEIVE_STREAM_LIMIT)),
            receive_peer_slots: Mutex::new(BTreeMap::new()),
            export_job_slots: Arc::new(Semaphore::new(EXPORT_JOB_LIMIT)),
            export_queue_slots: Arc::new(Semaphore::new(EXPORT_JOB_QUEUE_LIMIT)),
            hash_job_slots: Arc::new(Semaphore::new(HASH_JOB_LIMIT)),
            preparing_exports: Mutex::new(BTreeMap::new()),
            closing_exports: Mutex::new(BTreeMap::new()),
            export_cancel: Arc::new(AtomicBool::new(false)),
            active_export_streams: Arc::new(ActiveExportStreams::default()),
            receive_cancel: Arc::new(AtomicBool::new(false)),
            active_receive_streams: Arc::new(ActiveExportStreams::default()),
            operation_locks: Mutex::new(BTreeMap::new()),
            committing_transfers: Mutex::new(BTreeSet::new()),
            managed_object_locks: Arc::new(Mutex::new(BTreeMap::new())),
            staging_locks: Arc::new(Mutex::new(BTreeMap::new())),
            changed: Arc::new(tokio::sync::Notify::new()),
            auth_epoch: Arc::new(Mutex::new(())),
            challenges: Mutex::new(ChallengeCache::default()),
            auth_rate: Mutex::new(AuthRateState::default()),
        });

        for last_octet in 1..=100 {
            check_auth_rate(&state, IpAddr::V4(Ipv4Addr::new(10, 0, 0, last_octet)))
                .await
                .unwrap();
        }
        let limited = check_auth_rate(&state, IpAddr::V4(Ipv4Addr::new(10, 0, 1, 1)))
            .await
            .unwrap_err();
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            limited
                .headers()
                .get(header::RETRY_AFTER)
                .unwrap()
                .to_str()
                .unwrap(),
            "60"
        );

        let expired = Instant::now() - AUTH_RATE_WINDOW - Duration::from_secs(1);
        {
            let mut rate = state.auth_rate.lock().await;
            rate.global = VecDeque::from(vec![expired; AUTH_GLOBAL_LIMIT]);
            rate.per_ip.clear();
            for last_octet in 1..=100 {
                rate.per_ip.insert(
                    IpAddr::V4(Ipv4Addr::new(10, 1, 0, last_octet)),
                    VecDeque::from([expired]),
                );
            }
        }
        check_auth_rate(&state, IpAddr::V4(Ipv4Addr::new(10, 2, 0, 1)))
            .await
            .unwrap();
        let rate = state.auth_rate.lock().await;
        assert_eq!(rate.global.len(), 1);
        assert_eq!(rate.per_ip.len(), 1);
        drop(rate);

        let client_key = SigningKey::from_bytes(&[9_u8; 32]);
        let client_public_key = client_key.verifying_key().to_bytes();
        let client_node_id = node_id_for_public_key(client_public_key);
        let future = OffsetDateTime::now_utc() + time::Duration::seconds(60);
        {
            let mut challenges = state.challenges.lock().await;
            for _ in 0..AUTH_CHALLENGE_LIMIT {
                challenges.records.insert(
                    format!("chl_{}", Ulid::new()),
                    ChallengeRecord {
                        client_node_id: client_node_id.clone(),
                        client_public_key,
                        nonce: [1_u8; 32],
                        key_generation: 1,
                        expires_at: future,
                        used: false,
                    },
                );
            }
        }
        state.auth_rate.lock().await.global.clear();
        state.auth_rate.lock().await.per_ip.clear();
        let request_body = serde_json::to_vec(&ChallengeRequest {
            client_node_id,
            client_public_key: lower_hex(&client_public_key),
        })
        .unwrap();
        let request = Request::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(request_body.clone()))
            .unwrap();
        let response = challenge_handler(
            State(Arc::clone(&state)),
            Extension(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            request,
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);

        {
            let mut challenges = state.challenges.lock().await;
            for challenge in challenges.records.values_mut() {
                challenge.expires_at = OffsetDateTime::now_utc() - time::Duration::seconds(1);
            }
        }
        let request = Request::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(request_body))
            .unwrap();
        let response = challenge_handler(
            State(Arc::clone(&state)),
            Extension(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            request,
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(state.challenges.lock().await.records.len(), 1);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn authentication_challenge_is_single_use_and_expiry_is_deterministic() {
        let directory = TempDir::new().unwrap();
        prepare_remote_directories(directory.path()).unwrap();
        let bootstrap_key = format!(
            "msk_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([4_u8; 32])
        );
        atomic_write_private(
            &directory.path().join(BOOTSTRAP_KEY_REF),
            bootstrap_key.as_bytes(),
        )
        .unwrap();
        let server_seed =
            decode_hex::<32>("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
        let server_signing_key = SigningKey::from_bytes(&server_seed);
        let server_public_key = server_signing_key.verifying_key().to_bytes();
        let server_node_id = node_id_for_public_key(server_public_key);
        let identity = RemoteIdentityRecord {
            node_id: server_node_id.clone(),
            node_public_key: lower_hex(&server_public_key),
            private_key_ref: IDENTITY_KEY_REF.to_owned(),
            created_at: "2026-10-30T00:00:00.000Z".to_owned(),
        };
        let server_settings = settings(
            1,
            "remote/tls/fixture.cert.der",
            "remote/tls/fixture.key.der",
        );
        let mut registry = Registry::open(&directory.path().join("registry-v2.db")).unwrap();
        registry
            .publish_server_settings(&identity, &server_settings)
            .unwrap();
        let registry = Arc::new(Mutex::new(registry));
        let tls_spki = [5_u8; 32];
        let state = Arc::new(HttpState {
            home: directory.path().to_path_buf(),
            registry: Arc::clone(&registry),
            node_id: server_node_id,
            public_key: server_public_key,
            public_key_hex: lower_hex(&server_public_key),
            signing_key: server_signing_key,
            tls_spki,
            tls_spki_hex: lower_hex(&tls_spki),
            key_generation: Arc::new(AtomicU64::new(1)),
            control_slots: Arc::new(Semaphore::new(CONTROL_REQUEST_LIMIT)),
            reserved_control_slots: Arc::new(Semaphore::new(RESERVED_CONTROL_REQUEST_LIMIT)),
            export_stream_slots: Arc::new(Semaphore::new(EXPORT_STREAM_LIMIT)),
            export_peer_slots: Mutex::new(BTreeMap::new()),
            receive_stream_slots: Arc::new(Semaphore::new(RECEIVE_STREAM_LIMIT)),
            receive_peer_slots: Mutex::new(BTreeMap::new()),
            export_job_slots: Arc::new(Semaphore::new(EXPORT_JOB_LIMIT)),
            export_queue_slots: Arc::new(Semaphore::new(EXPORT_JOB_QUEUE_LIMIT)),
            hash_job_slots: Arc::new(Semaphore::new(HASH_JOB_LIMIT)),
            preparing_exports: Mutex::new(BTreeMap::new()),
            closing_exports: Mutex::new(BTreeMap::new()),
            export_cancel: Arc::new(AtomicBool::new(false)),
            active_export_streams: Arc::new(ActiveExportStreams::default()),
            receive_cancel: Arc::new(AtomicBool::new(false)),
            active_receive_streams: Arc::new(ActiveExportStreams::default()),
            operation_locks: Mutex::new(BTreeMap::new()),
            committing_transfers: Mutex::new(BTreeSet::new()),
            managed_object_locks: Arc::new(Mutex::new(BTreeMap::new())),
            staging_locks: Arc::new(Mutex::new(BTreeMap::new())),
            changed: Arc::new(tokio::sync::Notify::new()),
            auth_epoch: Arc::new(Mutex::new(())),
            challenges: Mutex::new(ChallengeCache::default()),
            auth_rate: Mutex::new(AuthRateState::default()),
        });
        let client_signing_key = SigningKey::from_bytes(&[6_u8; 32]);
        let client_public_key = client_signing_key.verifying_key().to_bytes();
        let client_node_id = node_id_for_public_key(client_public_key);
        let challenge_id = format!("chl_{}", Ulid::new());
        let nonce = [7_u8; 32];
        let expires_at = OffsetDateTime::now_utc() + time::Duration::seconds(60);
        state.challenges.lock().await.records.insert(
            challenge_id.clone(),
            ChallengeRecord {
                client_node_id: client_node_id.clone(),
                client_public_key,
                nonce,
                key_generation: 1,
                expires_at,
                used: false,
            },
        );
        let proof = client_signing_key
            .sign(&login_proof_message(
                client_public_key,
                server_public_key,
                tls_spki,
                nonce,
                1,
                u64::try_from(expires_at.unix_timestamp()).unwrap(),
            ))
            .to_bytes();
        let session_request = serde_json::to_vec(&SessionRequest {
            challenge_id: challenge_id.clone(),
            bootstrap_key: bootstrap_key.clone(),
            client_node_id: client_node_id.clone(),
            client_public_key: lower_hex(&client_public_key),
            client_proof: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(proof),
        })
        .unwrap();
        let make_request = |body: Vec<u8>| {
            Request::builder()
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap()
        };
        let response = session_handler(
            State(Arc::clone(&state)),
            Extension(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            make_request(session_request.clone()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), CONTROL_JSON_LIMIT)
            .await
            .unwrap();
        let session: SessionResponse = serde_json::from_slice(&body).unwrap();
        assert!(matches!(
            registry
                .lock()
                .await
                .authorize_server_session(&token_digest(&session.access_token), &now_timestamp())
                .unwrap(),
            ServerSessionAuthorization::Authorized(_)
        ));

        let replay = session_handler(
            State(Arc::clone(&state)),
            Extension(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            make_request(session_request),
        )
        .await;
        assert_eq!(replay.status(), StatusCode::UNAUTHORIZED);
        let body = to_bytes(replay.into_body(), CONTROL_JSON_LIMIT)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], ErrorCode::AuthInvalid.as_str());

        let expired_id = format!("chl_{}", Ulid::new());
        state.challenges.lock().await.records.insert(
            expired_id.clone(),
            ChallengeRecord {
                client_node_id: client_node_id.clone(),
                client_public_key,
                nonce,
                key_generation: 1,
                expires_at: OffsetDateTime::now_utc() - time::Duration::seconds(1),
                used: false,
            },
        );
        let expired_request = serde_json::to_vec(&SessionRequest {
            challenge_id: expired_id,
            bootstrap_key,
            client_node_id,
            client_public_key: lower_hex(&client_public_key),
            client_proof: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(proof),
        })
        .unwrap();
        let expired = session_handler(
            State(Arc::clone(&state)),
            Extension(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            make_request(expired_request),
        )
        .await;
        assert_eq!(expired.status(), StatusCode::UNAUTHORIZED);
        let body = to_bytes(expired.into_body(), CONTROL_JSON_LIMIT)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], ErrorCode::AuthExpired.as_str());
    }

    #[test]
    fn server_status_never_presents_a_wildcard_as_a_connect_endpoint() {
        let mut ipv4 = settings(1, "unused.cert.der", "unused.key.der");
        ipv4.host = "0.0.0.0".to_owned();
        let ipv4_endpoints = connect_endpoints(&ipv4, RuntimePhase::Running);
        assert!(
            ipv4_endpoints.contains(&"https://127.0.0.1:42137".to_owned()),
            "{ipv4_endpoints:?}"
        );
        assert!(
            ipv4_endpoints
                .iter()
                .all(|endpoint| endpoint != "https://0.0.0.0:42137")
        );

        let mut ipv6 = ipv4.clone();
        ipv6.host = "::".to_owned();
        let ipv6_endpoints = connect_endpoints(&ipv6, RuntimePhase::Running);
        assert!(
            ipv6_endpoints.contains(&"https://[::1]:42137".to_owned()),
            "{ipv6_endpoints:?}"
        );
        assert!(connect_endpoints(&ipv6, RuntimePhase::Stopped).is_empty());
    }
}
