use std::fmt::Write as _;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use ed25519_dalek::{Signature, Verifier as _, VerifyingKey};
use http_body_util::{BodyExt as _, Full};
use hyper::body::{Bytes, Incoming};
use hyper::client::conn::http1 as client_http1;
use hyper::http::{HeaderValue, Method, StatusCode, header};
use hyper::{Request as HyperRequest, Response as HyperResponse};
use hyper_util::rt::TokioIo;
use modelship_cli::v1::client::V1Client;
use modelship_core::v1::config::{ConfigStore, ConfigUpdate};
use modelship_core::v1::contract::{
    EndpointTrustMode, LoginResultData, LogoutResultData, ModelListData, ModelListSchemaVersion,
    OutputDocument, RemoteActionData, RemoteListData, ServerActionData, ServerRevocationState,
    ServerRuntimeState, ServerStatusData, TaskDeletePlanData, TaskDetail, TlsMode,
};
use modelship_core::v1::domain::{
    CanonicalPath, ContentDigest, ErrorCode, ModelSource, ModelState, OperationId,
    TaskDeleteBlockingReason, TaskId, TaskKind, TaskStatus,
};
use modelship_core::v1::ipc::{
    AuthLoginParams, AuthLogoutParams, EmptyParams, ExactRetryParams, ExactTaskParams,
    IPC_PROTOCOL_VERSION, IpcMethod, IpcRequest, IpcResponse, IpcResponseBody, IpcResult,
    MAX_FRAME_LENGTH, MAX_PAGE_SIZE, PageParams, PeerAliasParams, PeerSetUrlParams,
    PushSubmitParams, RemotePullSubmitParams, RemoteQueryParams, ResolveAction, ResolveParams,
    ServerKeyRotateParams, ServerStartParams, TaskDeleteParams, read_json_frame, write_json_frame,
};
use modelship_core::v1::registry::{
    Registry, ServerSessionAuthorization, TaskInput, TransferLifecycleState, TransferRecord,
};
use modelship_core::v1::remote_manifest::{
    ContentDigestBuilder, RemoteManifestFile, RemoteManifestPage, page_digest,
};
use modelship_core::v1::request::{
    ImportRequest, ListRequest, ModelListState, PullRequest, TargetQuery, local_model_name,
};
use modelship_daemon::DaemonShutdownOutcome;
use modelship_daemon::v1::shutdown_v1_daemon;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use rcgen::generate_simple_self_signed;
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::{CertificateDer, ServerName};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio::time::{Instant, sleep, timeout};
use tokio_rustls::TlsConnector;
use x509_parser::parse_x509_certificate;

#[path = "support/p36_export_streams.rs"]
mod p36_export_streams;
#[path = "support/p36_export_timeout.rs"]
mod p36_export_timeout;
#[path = "support/p36_hash_pool.rs"]
mod p36_hash_pool;
#[path = "support/p36_push_pages.rs"]
mod p36_push_pages;

const WAIT: Duration = Duration::from_secs(10);
const P24_ISOLATED_LOOPBACK: &str = "127.0.0.24";
const P28_MIXED_REMOTE_DOWNLOADS: usize = 3;
const P28_MIXED_EXPORT_STREAM_PERMITS: usize = 2;
const P28_MIXED_CONTROL_LIMIT: Duration = Duration::from_secs(2);
const P28_MIXED_PROGRESS_LIMIT: Duration = Duration::from_secs(10);
const P28_MIXED_TOTAL_LIMIT: Duration = Duration::from_secs(60);
const P28_MIXED_RSS_LIMIT_KIB: u64 = 256 * 1024;
const _: () = assert!(P28_MIXED_REMOTE_DOWNLOADS > P28_MIXED_EXPORT_STREAM_PERMITS);

#[derive(Default)]
struct ProcessGuard(Mutex<Vec<u32>>);

impl ProcessGuard {
    fn track(&self, pid: u32) {
        self.0.lock().unwrap().push(pid);
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        for pid in self.0.get_mut().unwrap().drain(..) {
            let _ = kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL);
        }
    }
}

fn daemon_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_modelshipd"))
}

fn process_rss_kib(pid: u32) -> u64 {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    status
        .lines()
        .find_map(|line| {
            line.strip_prefix("VmRSS:")
                .and_then(|value| value.split_whitespace().next())
                .and_then(|value| value.parse().ok())
        })
        .expect("daemon VmRSS is present")
}

fn sample_process_rss(pids: &[u32], maximums: &mut [u64]) {
    assert_eq!(pids.len(), maximums.len());
    for (index, pid) in pids.iter().enumerate() {
        let rss_kib = process_rss_kib(*pid);
        maximums[index] = maximums[index].max(rss_kib);
        assert!(
            rss_kib <= P28_MIXED_RSS_LIMIT_KIB,
            "mixed-load daemon {pid} RSS exceeded {P28_MIXED_RSS_LIMIT_KIB} KiB"
        );
    }
}

fn v1_client(home: &TempDir) -> V1Client {
    let fixture = home.path().join("fixture.json");
    if !fixture.exists() {
        let fixture_staging = home.path().join("fixture.json.new");
        fs::write(
            &fixture_staging,
            serde_json::to_vec(&json!({
                "huggingface": {
                    "revision": "fixture-commit",
                    "download_release_file": home.path().join("download.release"),
                    "files": [
                        {"relative_path": "config.json", "content": "{}"},
                        {"relative_path": "weights.bin", "content": "verified fixture weights"}
                    ]
                }
            }))
            .unwrap(),
        )
        .unwrap();
        fs::rename(&fixture_staging, &fixture).unwrap();
    }
    V1Client::new(home.path(), daemon_binary())
        .with_daemon_environment("MODELSHIP_ADAPTER_FIXTURE", fixture)
        .with_daemon_environment(
            "MODELSHIP_ADAPTER_FIXTURE_LOG",
            home.path().join("fixture-calls.jsonl"),
        )
        .with_daemon_environment("MODELSHIP_V1_FAKE_STEP_MS", "1")
}

fn release_downloads(home: &TempDir) {
    fs::write(home.path().join("download.release"), "release").unwrap();
}

fn hold_downloads(home: &TempDir) {
    fs::remove_file(home.path().join("download.release")).unwrap();
}

fn pull(index: usize) -> IpcMethod {
    IpcMethod::PullSubmit(PullRequest {
        model: format!("huggingface:Acme/P3Fixture{index}@main")
            .parse()
            .unwrap(),
        storage_root: None,
        background: true,
        replace: false,
    })
}

fn submitted(result: IpcResult) -> TaskId {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::TaskSubmitted(envelope) = *document else {
        panic!("expected task_submitted result");
    };
    envelope.data.task.task_id
}

fn import_submitted(result: IpcResult) -> TaskId {
    let IpcResult::Documents(documents) = result else {
        panic!("expected import document batch");
    };
    assert!(matches!(
        documents.first(),
        Some(OutputDocument::ImportPlan(_))
    ));
    let Some(OutputDocument::ImportSubmitted(envelope)) = documents.get(1) else {
        panic!("expected import_submitted after import_plan");
    };
    assert_eq!(envelope.data.items.len(), 1);
    envelope.data.items[0].task_id.clone()
}

fn target(task_id: &TaskId) -> ExactTaskParams {
    ExactTaskParams {
        task_id: task_id.clone(),
    }
}

fn task_status(result: IpcResult) -> (TaskStatus, u64) {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::TaskInfo(envelope) = *document else {
        panic!("expected task_info result");
    };
    (envelope.data.task.status, envelope.data.task.state_version)
}

fn task_detail(result: IpcResult) -> TaskDetail {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::TaskInfo(envelope) = *document else {
        panic!("expected task_info result");
    };
    envelope.data.task
}

async fn wait_for_download_progress(client: &V1Client, task_id: &TaskId) -> TaskDetail {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let task = task_detail(
            client
                .request(IpcMethod::TaskShow(target(task_id)))
                .await
                .unwrap(),
        );
        if task.status == TaskStatus::Downloading
            && task.progress.bytes_completed > 0
            && task
                .progress
                .bytes_total
                .is_some_and(|total| task.progress.bytes_completed < total)
        {
            return task;
        }
        assert!(
            task.status.is_active(),
            "task ended before an active download could be interrupted: {task:#?}"
        );
        assert!(Instant::now() < deadline, "download did not make progress");
        sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_for_terminal_task(client: &V1Client, task_id: &TaskId) -> TaskDetail {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let task = task_detail(
            client
                .request(IpcMethod::TaskShow(target(task_id)))
                .await
                .unwrap(),
        );
        if !task.status.is_active() {
            return task;
        }
        assert!(
            Instant::now() < deadline,
            "task did not reach a terminal state"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

fn server_action(result: IpcResult) -> ServerActionData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::ServerAction(envelope) = *document else {
        panic!("expected server_action result");
    };
    envelope.data
}

fn server_status(result: IpcResult) -> ServerStatusData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::ServerStatus(envelope) = *document else {
        panic!("expected server_status result");
    };
    envelope.data
}

fn secret(result: IpcResult) -> String {
    let IpcResult::Secret(secret) = result else {
        panic!("expected secret result");
    };
    secret.value
}

fn login_result(result: IpcResult) -> LoginResultData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::LoginResult(envelope) = *document else {
        panic!("expected login_result document");
    };
    envelope.data
}

fn logout_result(result: IpcResult) -> LogoutResultData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::LogoutResult(envelope) = *document else {
        panic!("expected logout_result document");
    };
    envelope.data
}

fn model_list(result: IpcResult) -> ModelListData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::ModelList(envelope) = *document else {
        panic!("expected model_list document");
    };
    envelope.data
}

fn remote_list(result: IpcResult) -> RemoteListData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::RemoteList(envelope) = *document else {
        panic!("expected remote_list document");
    };
    envelope.data
}

fn remote_action(result: IpcResult) -> RemoteActionData {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::RemoteAction(envelope) = *document else {
        panic!("expected remote_action document");
    };
    envelope.data
}

fn remote_models(remote: &str, cursor: Option<String>, limit: u16) -> IpcMethod {
    IpcMethod::RemoteModelsList(RemoteQueryParams {
        remote: remote.to_owned(),
        query: None,
        model_id: None,
        content_digest: None,
        cursor,
        limit,
        expected_set_digest: None,
    })
}

fn login(remote: &str, alias: Option<&str>, key: &str, fingerprint: Option<&str>) -> IpcMethod {
    IpcMethod::AuthLogin(AuthLoginParams {
        remote: remote.to_owned(),
        alias: alias.map(str::to_owned),
        bootstrap_key: key.to_owned(),
        fingerprint: fingerprint.map(str::to_owned),
        ca_file: None,
    })
}

fn server_start(host: Option<&str>, port: Option<u16>, foreground: bool) -> IpcMethod {
    IpcMethod::ServerStart(ServerStartParams {
        host: host.map(str::to_owned),
        port,
        foreground,
        bootstrap_key: None,
        tls_cert: None,
        tls_key: None,
    })
}

async fn wait_for_server_state(
    client: &V1Client,
    expected: ServerRuntimeState,
) -> ServerStatusData {
    let deadline = Instant::now() + WAIT;
    loop {
        let status = server_status(
            client
                .request(IpcMethod::ServerStatus(EmptyParams::default()))
                .await
                .unwrap(),
        );
        if status.runtime_state == expected {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "server state did not converge to {expected:?}; last status: {status:#?}"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

async fn https_json(
    port: u16,
    certificate: &[u8],
    path: &str,
) -> (u16, serde_json::Value, [u8; 32]) {
    let mut tls = trusted_tls_connection(port, trusted_tls_config(certificate)).await;
    let peer = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .unwrap();
    let (_, parsed) = parse_x509_certificate(peer.as_ref()).unwrap();
    let peer_spki: [u8; 32] = Sha256::digest(parsed.tbs_certificate.subject_pki.raw).into();
    tls.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: localhost:{port}\r\nConnection: close\r\n\r\n")
            .as_bytes(),
    )
    .await
    .unwrap();
    let mut response = Vec::new();
    if let Err(error) = tls.read_to_end(&mut response).await {
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }
    let boundary = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let headers = std::str::from_utf8(&response[..boundary]).unwrap();
    let status = headers
        .lines()
        .next()
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let body = serde_json::from_slice(&response[boundary + 4..]).unwrap();
    (status, body, peer_spki)
}

async fn https_request(
    port: u16,
    certificate: &[u8],
    method: Method,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: Vec<u8>,
) -> HyperResponse<Bytes> {
    let tls = trusted_tls_connection(port, trusted_tls_config(certificate)).await;
    let (mut sender, connection) = client_http1::handshake(TokioIo::new(tls)).await.unwrap();
    tokio::spawn(async move {
        connection.await.unwrap();
    });
    let mut builder = HyperRequest::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, format!("localhost:{port}"))
        .header(header::ACCEPT, "application/json");
    if !body.is_empty()
        && !extra_headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("content-type"))
    {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    for (name, value) in extra_headers {
        builder = builder.header(*name, *value);
    }
    let response: HyperResponse<Incoming> = sender
        .send_request(builder.body(Full::new(Bytes::from(body))).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    HyperResponse::from_parts(parts, body)
}

#[derive(Debug, Clone)]
struct DirectTransfer {
    operation_id: OperationId,
    transfer_id: String,
    content_digest: ContentDigest,
    files: Vec<(RemoteManifestFile, Vec<u8>)>,
}

fn direct_transfer_file(index: u64, path: &str, bytes: &[u8]) -> (RemoteManifestFile, Vec<u8>) {
    (
        RemoteManifestFile {
            file_index: index,
            relative_path: path.to_owned(),
            size_bytes: u64::try_from(bytes.len()).unwrap(),
            sha256: hex_string(&Sha256::digest(bytes)),
        },
        bytes.to_vec(),
    )
}

fn direct_content_digest(files: &[(RemoteManifestFile, Vec<u8>)]) -> ContentDigest {
    let mut builder = ContentDigestBuilder::new();
    let mut total_size = 0_u64;
    for (file, _) in files {
        builder.push(file).unwrap();
        total_size = total_size.checked_add(file.size_bytes).unwrap();
    }
    builder
        .finish(u64::try_from(files.len()).unwrap(), total_size, None)
        .unwrap()
}

fn direct_manifest_page(
    transfer: &DirectTransfer,
    page_index: u32,
    final_page: bool,
    items: Vec<RemoteManifestFile>,
) -> RemoteManifestPage {
    let total_files = u64::try_from(transfer.files.len()).unwrap();
    let total_size_bytes = transfer.files.iter().map(|(file, _)| file.size_bytes).sum();
    let page_digest = page_digest(
        &transfer.transfer_id,
        page_index,
        final_page,
        total_files,
        total_size_bytes,
        &transfer.content_digest,
        &items,
    )
    .unwrap();
    RemoteManifestPage {
        schema_version: "1".to_owned(),
        operation_id: transfer.transfer_id.clone(),
        page_index,
        final_page,
        total_files,
        total_size_bytes,
        content_digest: transfer.content_digest.clone(),
        page_digest,
        items,
    }
}

async fn create_direct_transfer(
    port: u16,
    certificate: &[u8],
    token: &str,
    name: &str,
    files: Vec<(RemoteManifestFile, Vec<u8>)>,
) -> DirectTransfer {
    create_direct_transfer_with_digest(port, certificate, token, name, files, None).await
}

async fn create_direct_transfer_with_digest(
    port: u16,
    certificate: &[u8],
    token: &str,
    name: &str,
    files: Vec<(RemoteManifestFile, Vec<u8>)>,
    declared_digest: Option<ContentDigest>,
) -> DirectTransfer {
    let operation_id = OperationId::new();
    let content_digest = declared_digest.unwrap_or_else(|| direct_content_digest(&files));
    let total_size_bytes = files.iter().map(|(file, _)| file.size_bytes).sum::<u64>();
    let response = https_request(
        port,
        certificate,
        Method::POST,
        "/api/v1/transfers",
        Some(token),
        &[],
        serde_json::to_vec(&json!({
            "operation_id": operation_id,
            "idempotency_key": format!("direct-{operation_id}"),
            "name": name,
            "content_digest": content_digest,
            "total_files": files.len(),
            "total_size_bytes": total_size_bytes,
            "origin": null,
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED, "{response:#?}");
    let document: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
    DirectTransfer {
        operation_id,
        transfer_id: document["transfer_id"].as_str().unwrap().to_owned(),
        content_digest,
        files,
    }
}

async fn put_direct_manifest(
    port: u16,
    certificate: &[u8],
    token: &str,
    transfer: &DirectTransfer,
    page: &RemoteManifestPage,
) -> HyperResponse<Bytes> {
    https_request(
        port,
        certificate,
        Method::PUT,
        &format!(
            "/api/v1/transfers/{}/manifest/{}",
            transfer.transfer_id, page.page_index
        ),
        Some(token),
        &[],
        serde_json::to_vec(page).unwrap(),
    )
    .await
}

async fn upload_direct_chunk(
    port: u16,
    certificate: &[u8],
    token: &str,
    transfer_id: &str,
    file_index: u64,
    offset: u64,
    body: &[u8],
) -> HyperResponse<Bytes> {
    let offset = offset.to_string();
    let length = body.len().to_string();
    let hash = hex_string(&Sha256::digest(body));
    https_request(
        port,
        certificate,
        Method::PATCH,
        &format!("/api/v1/transfers/{transfer_id}/files/{file_index}"),
        Some(token),
        &[
            ("content-type", "application/octet-stream"),
            ("modelship-offset", &offset),
            ("modelship-length", &length),
            ("modelship-chunk-sha256", &hash),
        ],
        body.to_vec(),
    )
    .await
}

async fn direct_transfer_status(
    port: u16,
    certificate: &[u8],
    token: &str,
    transfer_id: &str,
) -> HyperResponse<Bytes> {
    https_request(
        port,
        certificate,
        Method::GET,
        &format!("/api/v1/transfers/{transfer_id}"),
        Some(token),
        &[],
        Vec::new(),
    )
    .await
}

async fn wait_for_transfer_state(
    port: u16,
    certificate: &[u8],
    token: &str,
    transfer_id: &str,
    expected: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let response = direct_transfer_status(port, certificate, token, transfer_id).await;
        assert_eq!(response.status(), StatusCode::OK);
        let document: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
        if document["state"] == expected {
            return document;
        }
        assert!(
            !matches!(
                document["state"].as_str(),
                Some("failed" | "canceled" | "expired")
            ),
            "transfer entered an unexpected terminal state: {document:#?}"
        );
        assert!(
            Instant::now() < deadline,
            "transfer did not reach {expected}"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

async fn prepare_direct_transfer_for_commit(
    port: u16,
    certificate: &[u8],
    token: &str,
    name: &str,
) -> DirectTransfer {
    let transfer = create_direct_transfer(
        port,
        certificate,
        token,
        name,
        vec![direct_transfer_file(
            0,
            "weights.bin",
            format!("commit-fixture-{name}").as_bytes(),
        )],
    )
    .await;
    let page = direct_manifest_page(&transfer, 0, true, vec![transfer.files[0].0.clone()]);
    let manifest = put_direct_manifest(port, certificate, token, &transfer, &page).await;
    assert_eq!(manifest.status(), StatusCode::CREATED);
    let manifest: serde_json::Value = serde_json::from_slice(manifest.body()).unwrap();
    if manifest["durable_offsets"][0]["completed"] == true {
        return transfer;
    }
    let upload = upload_direct_chunk(
        port,
        certificate,
        token,
        &transfer.transfer_id,
        0,
        0,
        &transfer.files[0].1,
    )
    .await;
    assert_eq!(
        upload.status(),
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(upload.body())
    );
    transfer
}

async fn wait_for_file(path: &std::path::Path) {
    let deadline = Instant::now() + WAIT;
    while !path.is_file() {
        assert!(
            Instant::now() < deadline,
            "test marker did not appear: {}",
            path.display()
        );
        sleep(Duration::from_millis(10)).await;
    }
}

// P36-C01: a successful fresh request after the durable decision must preserve
// both the actual receive bytes and the checkpoint that will produce the receipt.
async fn assert_fresh_preserves_decided_transfer(
    home: &TempDir,
    port: u16,
    certificate: &[u8],
    token: &str,
    transfer: &DirectTransfer,
) {
    let (before, snapshot) = {
        let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
        let before = registry
            .transfer_for_operation(&transfer.operation_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            before.lifecycle_state,
            TransferLifecycleState::CommitDecided
        );
        let TaskInput::ModelshipReceive(details) = registry
            .task_input(before.current_receive_task_id.as_ref().unwrap())
            .unwrap()
        else {
            panic!("decided transfer must retain its receive input");
        };
        let snapshot = details
            .storage_root
            .as_path()
            .join(".modelship-staging-v1")
            .join(&details.staging_key)
            .join("modelship/snapshot");
        (before, snapshot)
    };
    for (file, expected) in &transfer.files {
        assert_eq!(
            fs::read(snapshot.join(&file.relative_path)).unwrap(),
            *expected
        );
    }
    let response = https_request(
        port,
        certificate,
        Method::POST,
        &format!("/api/v1/transfers/{}/reclaim", transfer.transfer_id),
        Some(token),
        &[],
        serde_json::to_vec(&json!({"fresh": true})).unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    assert_eq!(
        registry
            .transfer_for_operation(&transfer.operation_id)
            .unwrap(),
        Some(before)
    );
    for (file, expected) in &transfer.files {
        assert_eq!(
            fs::read(snapshot.join(&file.relative_path)).unwrap(),
            *expected
        );
    }
}

async fn expect_chunk_rejected_before_body(
    port: u16,
    certificate: &[u8],
    token: &str,
    transfer_id: &str,
    file_index: u64,
    length: u64,
    hash: &str,
) -> u16 {
    let mut tls = trusted_tls_connection(port, trusted_tls_config(certificate)).await;
    tls.write_all(
        format!(
            "PATCH /api/v1/transfers/{transfer_id}/files/{file_index} HTTP/1.1\r\nHost: localhost:{port}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/octet-stream\r\nContent-Length: {length}\r\nModelShip-Offset: 0\r\nModelShip-Length: {length}\r\nModelShip-Chunk-SHA256: {hash}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n"
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut response = Vec::new();
    let deadline = Instant::now() + WAIT;
    loop {
        if response.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        let mut buffer = [0_u8; 1024];
        let count = timeout(Duration::from_secs(2), tls.read(&mut buffer))
            .await
            .expect("server waited for a chunk body before rejecting it")
            .unwrap();
        assert_ne!(count, 0, "server closed without a response");
        response.extend_from_slice(&buffer[..count]);
        assert!(Instant::now() < deadline);
    }
    std::str::from_utf8(&response)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

async fn create_export(
    port: u16,
    certificate: &[u8],
    token: &str,
    model_id: &str,
    expected_content_digest: Option<&str>,
    idempotency_key: &str,
) -> String {
    let body = serde_json::to_vec(&json!({
        "idempotency_key": idempotency_key,
        "model_id": model_id,
        "expected_content_digest": expected_content_digest,
    }))
    .unwrap();
    let response = https_request(
        port,
        certificate,
        Method::POST,
        "/api/v1/exports",
        Some(token),
        &[],
        body,
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let created: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
    created["export_id"].as_str().unwrap().to_owned()
}

async fn create_ready_export(
    port: u16,
    certificate: &[u8],
    token: &str,
    model_id: &str,
    expected_content_digest: Option<&str>,
    idempotency_key: &str,
) -> String {
    let export_id = create_export(
        port,
        certificate,
        token,
        model_id,
        expected_content_digest,
        idempotency_key,
    )
    .await;
    let export_path = format!("/api/v1/exports/{export_id}");
    let deadline = Instant::now() + WAIT;
    loop {
        let response = https_request(
            port,
            certificate,
            Method::GET,
            &export_path,
            Some(token),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let status: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
        if status["state"] == "ready" {
            return export_id;
        }
        assert_eq!(status["state"], "preparing");
        assert!(Instant::now() < deadline, "export did not become ready");
        sleep(Duration::from_millis(10)).await;
    }
}

fn trusted_tls_config(certificate: &[u8]) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(certificate.to_vec()))
        .unwrap();
    Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

async fn trusted_tls_connection(
    port: u16,
    config: Arc<ClientConfig>,
) -> tokio_rustls::client::TlsStream<TcpStream> {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let server_name = ServerName::try_from("localhost".to_owned()).unwrap();
    TlsConnector::from(config)
        .connect(server_name, tcp)
        .await
        .unwrap()
}

fn managed_tls_certificate(home: &TempDir) -> Vec<u8> {
    let certificate_path = fs::read_dir(home.path().join("remote/tls"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().ends_with(".cert.der"))
        .unwrap();
    fs::read(certificate_path).unwrap()
}

async fn assert_tcp_connection_closed(mut stream: TcpStream) {
    let mut byte = [0_u8; 1];
    match timeout(Duration::from_secs(2), stream.read(&mut byte)).await {
        Ok(Ok(0) | Err(_)) => {}
        Ok(Ok(read)) => panic!("rejected connection returned {read} unexpected bytes"),
        Err(error) => panic!("rejected connection remained open: {error}"),
    }
}

fn decode_hex_32(value: &str) -> [u8; 32] {
    let bytes = value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    bytes.try_into().unwrap()
}

fn append_proof_field(message: &mut Vec<u8>, tag: u16, value: &[u8]) {
    message.extend_from_slice(&tag.to_be_bytes());
    message.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
    message.extend_from_slice(value);
}

fn verify_info_proof(document: &serde_json::Value) {
    let public_key = decode_hex_32(document["node_public_key"].as_str().unwrap());
    let tls_spki = decode_hex_32(document["tls_spki_sha256"].as_str().unwrap());
    let nonce = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(document["nonce"].as_str().unwrap())
        .unwrap();
    let nonce: [u8; 32] = nonce.try_into().unwrap();
    let expires = OffsetDateTime::parse(document["expires_at"].as_str().unwrap(), &Rfc3339)
        .unwrap()
        .unix_timestamp();
    let expires = u64::try_from(expires).unwrap();
    let generation = document["key_generation"].as_u64().unwrap();
    let node_digest: [u8; 32] = Sha256::digest(public_key).into();
    assert_eq!(
        document["node_id"].as_str().unwrap(),
        format!("node_{}", hex_string(&node_digest))
    );
    let mut message = Vec::new();
    message.extend_from_slice(b"MSRP");
    message.push(1);
    message.push(1);
    message.extend_from_slice(&8_u16.to_be_bytes());
    append_proof_field(&mut message, 1, b"modelship.remote.info");
    append_proof_field(&mut message, 2, &1_u16.to_be_bytes());
    append_proof_field(&mut message, 3, &nonce);
    append_proof_field(&mut message, 4, &node_digest);
    append_proof_field(&mut message, 5, &public_key);
    append_proof_field(&mut message, 6, &tls_spki);
    append_proof_field(&mut message, 7, &generation.to_be_bytes());
    append_proof_field(&mut message, 8, &expires.to_be_bytes());
    let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(document["proof"].as_str().unwrap())
        .unwrap();
    let signature = Signature::from_slice(&signature).unwrap();
    VerifyingKey::from_bytes(&public_key)
        .unwrap()
        .verify(&message, &signature)
        .unwrap();
}

fn hex_string(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(result, "{byte:02x}").unwrap();
    }
    result
}

fn pem(label: &str, der: &[u8]) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    let mut value = format!("-----BEGIN {label}-----\n");
    for line in encoded.as_bytes().chunks(64) {
        writeln!(value, "{}", std::str::from_utf8(line).unwrap()).unwrap();
    }
    writeln!(value, "-----END {label}-----").unwrap();
    value
}

async fn wait_for_active(client: &V1Client, task_id: &TaskId) -> (TaskStatus, u64) {
    let deadline = Instant::now() + WAIT;
    loop {
        let state = task_status(
            client
                .request(IpcMethod::TaskShow(target(task_id)))
                .await
                .unwrap(),
        );
        if state.0 == TaskStatus::Downloading {
            return state;
        }
        assert!(
            state.0.is_active(),
            "task ended before downloading: {state:?}"
        );
        assert!(
            Instant::now() < deadline,
            "task did not leave the FIFO queue"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_process_exit(pid: u32) {
    let deadline = Instant::now() + WAIT;
    while kill(Pid::from_raw(pid.cast_signed()), None).is_ok() {
        assert!(Instant::now() < deadline, "daemon {pid} did not exit");
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inherited_fake_step_cannot_publish_unverified_files() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    let fixture = home.path().join("fixture.json");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture).unwrap()).unwrap();
    document["huggingface"]["files"][1]["download_content"] = json!("corrupted fixture weight");
    fs::write(&fixture, serde_json::to_vec(&document).unwrap()).unwrap();
    release_downloads(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let task_id = submitted(client.request(pull(900)).await.unwrap());
    let documents = client.watch(task_id.clone(), None).await.unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskFailed(_))
    ));
    let registry = Registry::open(&client.paths().home.join("registry-v2.db")).unwrap();
    let task = registry.task(&task_id).unwrap();
    assert_eq!(task.status, TaskStatus::Failed);
    let model = registry.model(task.model_id.as_ref().unwrap()).unwrap();
    assert_ne!(model.state, modelship_core::v1::domain::ModelState::Ready);
    assert!(!std::path::Path::new(model.final_path.as_str()).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_refuses_active_tasks_then_stops_the_idle_v1_daemon() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    let pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid);
    let task_id = submitted(client.request(pull(500)).await.unwrap());
    let (status, _) = wait_for_active(&client, &task_id).await;
    assert!(status.is_active());

    let error = shutdown_v1_daemon(Some(home.path().to_path_buf()))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("active tasks are still running"));
    assert_eq!(client.ensure_ready().await.unwrap().daemon_pid, pid);

    client
        .request(IpcMethod::TaskCancel(target(&task_id)))
        .await
        .unwrap();
    assert_eq!(
        shutdown_v1_daemon(Some(home.path().to_path_buf()))
            .await
            .unwrap(),
        DaemonShutdownOutcome::Stopped
    );
    wait_for_process_exit(pid).await;
    assert!(!client.paths().socket.exists());
    assert_eq!(
        shutdown_v1_daemon(Some(home.path().to_path_buf()))
            .await
            .unwrap(),
        DaemonShutdownOutcome::NotRunning
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_clients_start_one_private_daemon() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = Arc::new(v1_client(&home));
    let mut joins = Vec::new();
    for _ in 0..10 {
        let client = Arc::clone(&client);
        joins.push(tokio::spawn(async move {
            client.ensure_ready().await.unwrap().daemon_pid
        }));
    }
    let mut pids = Vec::new();
    for join in joins {
        pids.push(join.await.unwrap());
    }
    assert!(pids.iter().all(|pid| *pid == pids[0]));
    guard.track(pids[0]);

    let paths = client.paths();
    for (path, expected) in [
        (&paths.home, 0o700),
        (&paths.socket, 0o600),
        (&paths.log, 0o600),
        (&paths.home.join("daemon-v1.lock"), 0o600),
        (&paths.home.join("registry-v2.db"), 0o600),
    ] {
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            expected,
            "unexpected mode for {}",
            path.display()
        );
    }
    let log = fs::read_to_string(&paths.log).unwrap();
    assert_eq!(log.matches("daemon ready").count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_bind_failure_leaves_no_published_server_credentials() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);

    for method in [
        IpcMethod::ServerStatus(EmptyParams::default()),
        IpcMethod::ServerStop(EmptyParams::default()),
        IpcMethod::ServerKeyShow(EmptyParams::default()),
        IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
            bootstrap_key: None,
        }),
    ] {
        assert_eq!(
            client.request(method).await.unwrap_err().code(),
            ErrorCode::StateConflict
        );
    }

    let blocker = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let blocked_port = blocker.local_addr().unwrap().port();
    let error = client
        .request(server_start(Some("127.0.0.1"), Some(blocked_port), false))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::ServerPortInUse);

    let remote = home.path().join("remote");
    assert!(!remote.join("identity.key").exists());
    assert!(!remote.join("server-key").exists());
    assert!(!remote.join("server-key.rotation").exists());
    assert_eq!(fs::read_dir(remote.join("tls")).unwrap().count(), 0);
    assert_eq!(
        client
            .request(IpcMethod::ServerStatus(EmptyParams::default()))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::StateConflict
    );

    drop(blocker);
    let started = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    );
    assert_eq!(started.server.runtime_state, ServerRuntimeState::Running);
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

async fn identity_test_peer(guard: &ProcessGuard) -> (TempDir, V1Client, ServerStatusData, String) {
    let home = TempDir::new().unwrap();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let server = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key = secret(
        client
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    (home, client, server, key)
}

async fn assert_first_listener_preserves_login_identity(
    home: &TempDir,
    client: &V1Client,
    guard: &ProcessGuard,
) {
    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    let identity = registry.remote_identity().unwrap().unwrap();
    assert!(registry.server_settings().unwrap().is_none());
    let credentials = registry
        .client_credential_refs()
        .unwrap()
        .into_iter()
        .map(|reference| {
            let bytes = fs::read(home.path().join(&reference)).unwrap();
            (reference, bytes)
        })
        .collect::<Vec<_>>();
    drop(registry);
    let key_path = home.path().join("remote/identity.key");
    let identity_key = fs::read(&key_path).unwrap();
    let blocker = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let blocked_port = blocker.local_addr().unwrap().port();
    assert_eq!(
        client
            .request(server_start(Some("127.0.0.1"), Some(blocked_port), false))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::ServerPortInUse
    );
    assert!(fs::read(&key_path).unwrap() == identity_key);
    assert!(!home.path().join("remote/server-key").exists());
    assert_eq!(
        fs::read_dir(home.path().join("remote/tls"))
            .unwrap()
            .count(),
        0
    );
    let started = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    assert_eq!(started.node_id, identity.node_id);
    let pid = client.ensure_ready().await.unwrap().daemon_pid;
    kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid).await;
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let restored = wait_for_server_state(client, ServerRuntimeState::Running).await;
    assert_eq!(restored.node_id, identity.node_id);
    assert_eq!(restored.tls_spki_sha256, started.tls_spki_sha256);
    assert!(fs::read(&key_path).unwrap() == identity_key);
    for (reference, bytes) in credentials {
        assert!(fs::read(home.path().join(reference)).unwrap() == bytes);
    }
    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    assert_eq!(registry.remote_identity().unwrap(), Some(identity));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_login_identity_survives_first_listener_bind_failure_and_restart() {
    let guard = ProcessGuard::default();
    let (_peer_home, _peer_client, peer, key) = identity_test_peer(&guard).await;
    for successful_login in [false, true] {
        let home = TempDir::new().unwrap();
        let client = v1_client(&home);
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
        let fingerprint = if successful_login {
            peer.tls_spki_sha256.clone()
        } else {
            "0".repeat(64)
        };
        let result = client
            .request(login(
                &peer.connect_endpoints[0],
                Some("identity-peer"),
                &key,
                Some(&fingerprint),
            ))
            .await;
        let session = if successful_login {
            Some(login_result(result.unwrap()))
        } else {
            assert_eq!(result.unwrap_err().code(), ErrorCode::TlsVerificationFailed);
            None
        };
        assert_first_listener_preserves_login_identity(&home, &client, &guard).await;
        if let Some(session) = session {
            let reused = login_result(
                client
                    .request(login("identity-peer", None, &key, None))
                    .await
                    .unwrap(),
            );
            assert!(!reused.created);
            assert_eq!(reused.session_id, session.session_id);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_concurrent_login_and_first_listener_publish_one_identity() {
    let guard = ProcessGuard::default();
    let (peer_home, _peer_client, peer, key) = identity_test_peer(&guard).await;
    for _ in 0..3 {
        let home = TempDir::new().unwrap();
        let client = v1_client(&home);
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
        let (session, listener) = tokio::join!(
            client.request(login(
                &peer.connect_endpoints[0],
                Some("identity-peer"),
                &key,
                Some(&peer.tls_spki_sha256)
            )),
            client.request(server_start(Some("127.0.0.1"), Some(0), false)),
        );
        let session = login_result(session.unwrap());
        let listener = server_action(listener.unwrap()).server;
        let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
        assert_eq!(
            registry.remote_identity().unwrap().unwrap().node_id,
            listener.node_id
        );
        let access_ref = registry
            .active_client_session(
                &peer.node_id,
                &OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
            )
            .unwrap()
            .unwrap()
            .access_credential_ref
            .unwrap();
        let access = fs::read(home.path().join(access_ref)).unwrap();
        drop(registry);
        let registry = Registry::open(&peer_home.path().join("registry-v2.db")).unwrap();
        let ServerSessionAuthorization::Authorized(authenticated) = registry
            .authorize_server_session(
                &format!("{:x}", Sha256::digest(access)),
                &OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
            )
            .unwrap()
        else {
            panic!("published client credentials must remain usable");
        };
        assert_eq!(authenticated.session_id, session.session_id);
        assert_eq!(authenticated.client_node_id, listener.node_id);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_reconfiguration_removes_unpublished_tls_material() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let started = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    );
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let tls_directory = home.path().join("remote/tls");
    let original_files = fs::read_dir(&tls_directory).unwrap().count();
    assert_eq!(original_files, 2);

    let provided = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate_path = home.path().join("candidate-cert.pem");
    let key_path = home.path().join("candidate-key.pem");
    fs::write(
        &certificate_path,
        pem("CERTIFICATE", provided.cert.der().as_ref()),
    )
    .unwrap();
    fs::write(
        &key_path,
        pem("PRIVATE KEY", &provided.signing_key.serialize_der()),
    )
    .unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    let blocker = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let error = client
        .request(IpcMethod::ServerStart(ServerStartParams {
            host: Some("127.0.0.1".to_owned()),
            port: Some(blocker.local_addr().unwrap().port()),
            foreground: false,
            bootstrap_key: None,
            tls_cert: Some(CanonicalPath::new(certificate_path).unwrap()),
            tls_key: Some(CanonicalPath::new(key_path).unwrap()),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::ServerPortInUse);
    assert_eq!(
        fs::read_dir(&tls_directory).unwrap().count(),
        original_files
    );

    drop(blocker);
    let restored = server_action(
        client
            .request(server_start(None, None, false))
            .await
            .unwrap(),
    );
    assert_eq!(restored.server.tls_mode, TlsMode::SelfSigned);
    assert_eq!(
        restored.server.tls_spki_sha256,
        started.server.tls_spki_sha256
    );
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p24_server_lifecycle_is_serial_persistent_and_isolated_from_local_ipc() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = Arc::new(v1_client(&home));
    let first_pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(first_pid);

    let mut starts = Vec::new();
    for _ in 0..10 {
        let client = Arc::clone(&client);
        starts.push(tokio::spawn(async move {
            server_action(
                client
                    .request(server_start(Some(P24_ISOLATED_LOOPBACK), None, false))
                    .await
                    .unwrap(),
            )
        }));
    }
    let mut actions = Vec::new();
    for start in starts {
        actions.push(start.await.unwrap());
    }
    assert_eq!(actions.iter().filter(|action| action.changed).count(), 1);
    let first = actions[0].server.clone();
    assert!(actions.iter().all(|action| {
        action.server.port == first.port
            && action.server.node_id == first.node_id
            && action.server.tls_spki_sha256 == first.tls_spki_sha256
            && action.server.runtime_state == ServerRuntimeState::Running
    }));
    assert_ne!(first.port, 0);

    let remote = home.path().join("remote");
    for (path, expected) in [
        (remote.clone(), 0o700),
        (remote.join("tls"), 0o700),
        (remote.join("identity.key"), 0o600),
        (remote.join("server-key"), 0o600),
    ] {
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            expected,
            "unexpected mode for {}",
            path.display()
        );
    }
    for entry in fs::read_dir(remote.join("tls")).unwrap() {
        let path = entry.unwrap().path();
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let original_key = fs::read_to_string(remote.join("server-key")).unwrap();
    assert!(original_key.starts_with("msk_"));
    assert_eq!(original_key.len(), 47);

    let conflicting_port = if first.port == u16::MAX {
        first.port - 1
    } else {
        first.port + 1
    };
    let conflict = client
        .request(server_start(
            Some(P24_ISOLATED_LOOPBACK),
            Some(conflicting_port),
            false,
        ))
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), ErrorCode::ServerAlreadyRunning);
    assert_eq!(client.ensure_ready().await.unwrap().daemon_pid, first_pid);

    let stopped = server_action(
        client
            .request(IpcMethod::ServerStop(EmptyParams::default()))
            .await
            .unwrap(),
    );
    assert!(stopped.changed);
    assert_eq!(stopped.server.runtime_state, ServerRuntimeState::Stopped);
    let blocker = TcpListener::bind((P24_ISOLATED_LOOPBACK, first.port))
        .await
        .unwrap();
    let occupied = client
        .request(server_start(None, None, false))
        .await
        .unwrap_err();
    assert_eq!(occupied.code(), ErrorCode::ServerPortInUse);
    assert_eq!(client.ensure_ready().await.unwrap().daemon_pid, first_pid);
    let health_after_bind_failure = client
        .request(IpcMethod::DaemonHealth(EmptyParams::default()))
        .await
        .unwrap();
    assert!(matches!(health_after_bind_failure, IpcResult::Health(_)));
    drop(blocker);

    let reused = server_action(
        client
            .request(server_start(None, None, false))
            .await
            .unwrap(),
    );
    assert_eq!(reused.server.port, first.port);
    assert_eq!(reused.server.node_id, first.node_id);
    assert_eq!(reused.server.tls_spki_sha256, first.tls_spki_sha256);
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let old_port_blocker = TcpListener::bind((P24_ISOLATED_LOOPBACK, first.port))
        .await
        .unwrap();
    let reselected = server_action(
        client
            .request(server_start(None, Some(0), false))
            .await
            .unwrap(),
    );
    assert_ne!(reselected.server.port, first.port);
    drop(old_port_blocker);

    let rotated = server_action(
        client
            .request(IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
                bootstrap_key: None,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(rotated.server.key_generation, 2);
    assert_eq!(rotated.server.node_id, first.node_id);
    assert_eq!(rotated.server.tls_spki_sha256, first.tls_spki_sha256);
    let rotated_key = fs::read_to_string(remote.join("server-key")).unwrap();
    assert_ne!(rotated_key, original_key);

    kill(Pid::from_raw(first_pid.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(first_pid).await;
    let second_pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(second_pid);
    assert_ne!(second_pid, first_pid);
    let restored = wait_for_server_state(&client, ServerRuntimeState::Running).await;
    assert_eq!(restored.port, reselected.server.port);
    assert_eq!(restored.node_id, first.node_id);
    assert_eq!(restored.tls_spki_sha256, first.tls_spki_sha256);
    assert_eq!(restored.key_generation, 2);
    assert_eq!(
        fs::read_to_string(remote.join("server-key")).unwrap(),
        rotated_key
    );

    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreground_server_lease_has_one_owner_and_stop_or_eof_releases_it() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);

    let request = IpcRequest::new(server_start(Some("127.0.0.1"), Some(0), true));
    let request_id = request.request_id.clone();
    let mut stream = UnixStream::connect(&client.paths().socket).await.unwrap();
    write_json_frame(&mut stream, &request).await.unwrap();
    let mut lease = BufReader::new(stream);
    let response = read_json_frame::<_, IpcResponse>(&mut lease)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.request_id, request_id);
    let IpcResponseBody::Success { result } = response.body else {
        panic!("foreground start failed");
    };
    let started = server_action(result);
    assert!(started.server.foreground);
    assert_eq!(started.server.runtime_state, ServerRuntimeState::Running);

    let second = client
        .request(server_start(
            Some("127.0.0.1"),
            Some(started.server.port),
            true,
        ))
        .await
        .unwrap_err();
    assert_eq!(second.code(), ErrorCode::ServerAlreadyRunning);
    let normal = client
        .request(server_start(
            Some("127.0.0.1"),
            Some(started.server.port),
            false,
        ))
        .await
        .unwrap_err();
    assert_eq!(normal.code(), ErrorCode::ServerAlreadyRunning);

    let stopped = server_action(
        client
            .request(IpcMethod::ServerStop(EmptyParams::default()))
            .await
            .unwrap(),
    );
    assert!(!stopped.server.desired_running);
    let mut trailing = Vec::new();
    timeout(WAIT, lease.read_to_end(&mut trailing))
        .await
        .unwrap()
        .unwrap();
    assert!(trailing.is_empty());

    let request = IpcRequest::new(server_start(Some("127.0.0.1"), Some(0), true));
    let mut stream = UnixStream::connect(&client.paths().socket).await.unwrap();
    write_json_frame(&mut stream, &request).await.unwrap();
    let mut lease = BufReader::new(stream);
    let response = read_json_frame::<_, IpcResponse>(&mut lease)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(response.body, IpcResponseBody::Success { .. }));
    drop(lease);
    let released = wait_for_server_state(&client, ServerRuntimeState::Stopped).await;
    assert!(!released.desired_running);
    assert!(!released.foreground);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p26_https_info_advertises_download_while_future_routes_stay_closed() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let started = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    );
    let tls_directory = home.path().join("remote/tls");
    let certificate_path = fs::read_dir(&tls_directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.extension().is_some_and(|extension| extension == "der")
                && path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .ends_with(".cert.der")
        })
        .unwrap();
    let certificate = fs::read(certificate_path).unwrap();
    let nonce = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([7_u8; 32]);
    let (status, info, peer_spki) = https_json(
        started.server.port,
        &certificate,
        &format!("/api/v1/info?nonce={nonce}"),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(info["api_version"], "1");
    assert_eq!(
        info["capabilities"],
        json!(["info", "auth", "catalog", "export", "download", "upload"])
    );
    assert_eq!(info["node_id"], started.server.node_id.as_str());
    assert_eq!(info["tls_spki_sha256"], hex_string(&peer_spki));
    assert_eq!(info["key_generation"], 1);
    assert_eq!(info["nonce"], nonce);
    assert_eq!(info["proof"].as_str().unwrap().len(), 86);
    verify_info_proof(&info);

    let (status, invalid, _) = https_json(
        started.server.port,
        &certificate,
        "/api/v1/info?nonce=invalid",
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(invalid["api_version"], "1");
    assert_eq!(invalid["error"]["code"], "INVALID_ARGUMENT");

    for (path, capability) in [("/api/v1/not-a-frozen-operation", "unknown")] {
        let (status, unavailable, _) = https_json(started.server.port, &certificate, path).await;
        assert_eq!(status, 501, "{path}");
        assert_eq!(
            unavailable["error"]["code"], "REMOTE_CAPABILITY_UNAVAILABLE",
            "{path}"
        );
        assert_eq!(
            unavailable["error"]["details"]["required_capability"], capability,
            "{path}"
        );
        let unavailable_text = unavailable.to_string();
        assert!(!unavailable_text.contains(home.path().to_str().unwrap()));
        assert!(!unavailable_text.contains("model_id"));
        assert!(!unavailable_text.contains(path));
    }

    let bootstrap_key = fs::read_to_string(home.path().join("remote/server-key")).unwrap();
    let identity_seed = fs::read(home.path().join("remote/identity.key")).unwrap();
    let log = fs::read_to_string(client.paths().log.clone()).unwrap();
    assert!(!log.contains(&bootstrap_key));
    assert!(!log.contains(&hex_string(&identity_seed)));
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provided_tls_pair_is_validated_copied_and_reused() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let provided = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate = provided.cert.der().to_vec();
    let certificate_path = home.path().join("provided-cert.pem");
    let key_path = home.path().join("provided-key.pem");
    fs::write(&certificate_path, pem("CERTIFICATE", &certificate)).unwrap();
    fs::write(
        &key_path,
        pem("PRIVATE KEY", &provided.signing_key.serialize_der()),
    )
    .unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    let started = server_action(
        client
            .request(IpcMethod::ServerStart(ServerStartParams {
                host: Some("127.0.0.1".to_owned()),
                port: Some(0),
                foreground: false,
                bootstrap_key: None,
                tls_cert: Some(CanonicalPath::new(certificate_path).unwrap()),
                tls_key: Some(CanonicalPath::new(key_path).unwrap()),
            }))
            .await
            .unwrap(),
    );
    assert_eq!(started.server.tls_mode, TlsMode::Provided);
    let (status, info, peer_spki) = https_json(
        started.server.port,
        &certificate,
        &format!(
            "/api/v1/info?nonce={}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([11_u8; 32])
        ),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(info["tls_spki_sha256"], hex_string(&peer_spki));
    assert_eq!(started.server.tls_spki_sha256, hex_string(&peer_spki));
    let copied = fs::read_dir(home.path().join("remote/tls"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(copied.len(), 2);
    assert!(copied.iter().all(|path| {
        path.to_string_lossy().ends_with(".pem")
            && fs::metadata(path).unwrap().permissions().mode() & 0o777 == 0o600
    }));

    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let restarted = server_action(
        client
            .request(server_start(None, None, false))
            .await
            .unwrap(),
    );
    assert_eq!(restarted.server.tls_mode, TlsMode::Provided);
    assert_eq!(
        restarted.server.tls_spki_sha256,
        started.server.tls_spki_sha256
    );
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p25_listener_enforces_tls_handshake_and_connection_limits() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let started = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    );
    let port = started.server.port;
    let certificate = managed_tls_certificate(&home);
    let tls_config = trusted_tls_config(&certificate);

    let mut pending_handshakes = Vec::new();
    for _ in 0..8 {
        pending_handshakes.push(TcpStream::connect(("127.0.0.1", port)).await.unwrap());
    }
    sleep(Duration::from_millis(100)).await;
    let rejected_handshake = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    assert_tcp_connection_closed(rejected_handshake).await;
    drop(pending_handshakes);
    sleep(Duration::from_millis(100)).await;

    let mut established = Vec::new();
    for _ in 0..64 {
        established.push(trusted_tls_connection(port, Arc::clone(&tls_config)).await);
    }
    let rejected_connection = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    assert_tcp_connection_closed(rejected_connection).await;
    drop(established);

    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p25_idle_connection_and_control_request_have_independent_thirty_second_deadlines() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    let started = server_action(
        client
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    );
    let port = started.server.port;
    let certificate = managed_tls_certificate(&home);
    let tls_config = trusted_tls_config(&certificate);
    let mut idle = trusted_tls_connection(port, Arc::clone(&tls_config)).await;
    let mut control = trusted_tls_connection(port, tls_config).await;
    control
        .write_all(
            format!(
                "POST /api/v1/auth/challenges HTTP/1.1\r\nHost: localhost:{port}\r\n\
                 Content-Type: application/json\r\nContent-Length: 128\r\nConnection: close\r\n\r\n{{"
            )
            .as_bytes(),
        )
        .await
        .unwrap();

    let started_at = Instant::now();
    let idle_read = async {
        let mut response = Vec::new();
        let _ = idle.read_to_end(&mut response).await;
        (started_at.elapsed(), response)
    };
    let control_read = async {
        let mut response = Vec::new();
        let _ = control.read_to_end(&mut response).await;
        (started_at.elapsed(), response)
    };
    let (idle_result, control_result) = tokio::join!(
        timeout(Duration::from_secs(35), idle_read),
        timeout(Duration::from_secs(35), control_read)
    );
    let (idle_elapsed, idle_response) = idle_result.expect("idle connection did not close");
    let (control_elapsed, control_response) =
        control_result.expect("control request did not time out");
    assert!(idle_elapsed >= Duration::from_secs(29), "{idle_elapsed:?}");
    assert!(
        control_elapsed >= Duration::from_secs(29),
        "{control_elapsed:?}"
    );
    assert!(idle_response.is_empty());
    let control_text = String::from_utf8_lossy(&control_response);
    assert!(
        control_text.contains("504 Gateway Timeout"),
        "{control_text}"
    );
    assert!(control_text.contains("NETWORK_ERROR"), "{control_text}");

    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p25_private_ca_and_reconnect_revalidate_tls_before_reusing_credentials() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }

    let first_pair = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let first_certificate = first_pair.cert.der().to_vec();
    let first_certificate_path = home_b.path().join("private-ca-cert.pem");
    let first_key_path = home_b.path().join("private-ca-key.pem");
    fs::write(
        &first_certificate_path,
        pem("CERTIFICATE", &first_certificate),
    )
    .unwrap();
    fs::write(
        &first_key_path,
        pem("PRIVATE KEY", &first_pair.signing_key.serialize_der()),
    )
    .unwrap();
    fs::set_permissions(&first_key_path, fs::Permissions::from_mode(0o600)).unwrap();
    let started = server_action(
        client_b
            .request(IpcMethod::ServerStart(ServerStartParams {
                host: Some("127.0.0.1".to_owned()),
                port: Some(0),
                foreground: false,
                bootstrap_key: None,
                tls_cert: Some(CanonicalPath::new(first_certificate_path.clone()).unwrap()),
                tls_key: Some(CanonicalPath::new(first_key_path).unwrap()),
            }))
            .await
            .unwrap(),
    );
    let endpoint = format!("https://localhost:{}", started.server.port);
    let bootstrap_key = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );

    let wrong_pair = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let wrong_ca_path = home_a.path().join("wrong-ca.pem");
    fs::write(
        &wrong_ca_path,
        pem("CERTIFICATE", wrong_pair.cert.der().as_ref()),
    )
    .unwrap();
    assert_eq!(
        client_a
            .request(IpcMethod::AuthLogin(AuthLoginParams {
                remote: endpoint.clone(),
                alias: Some("gpu-b".to_owned()),
                bootstrap_key: bootstrap_key.clone(),
                fingerprint: None,
                ca_file: Some(CanonicalPath::new(wrong_ca_path).unwrap()),
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::TlsVerificationFailed
    );

    let logged_in = login_result(
        client_a
            .request(IpcMethod::AuthLogin(AuthLoginParams {
                remote: endpoint.clone(),
                alias: Some("gpu-b".to_owned()),
                bootstrap_key,
                fingerprint: None,
                ca_file: Some(CanonicalPath::new(first_certificate_path.clone()).unwrap()),
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        logged_in.peer.endpoints[0].trust_mode,
        EndpointTrustMode::PrivateCa
    );

    client_b
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let second_pair = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let second_certificate_path = home_b.path().join("replacement-ca-cert.pem");
    let second_key_path = home_b.path().join("replacement-ca-key.pem");
    fs::write(
        &second_certificate_path,
        pem("CERTIFICATE", second_pair.cert.der().as_ref()),
    )
    .unwrap();
    fs::write(
        &second_key_path,
        pem("PRIVATE KEY", &second_pair.signing_key.serialize_der()),
    )
    .unwrap();
    fs::set_permissions(&second_key_path, fs::Permissions::from_mode(0o600)).unwrap();
    let restarted = server_action(
        client_b
            .request(IpcMethod::ServerStart(ServerStartParams {
                host: Some("127.0.0.1".to_owned()),
                port: Some(started.server.port),
                foreground: false,
                bootstrap_key: None,
                tls_cert: Some(CanonicalPath::new(second_certificate_path.clone()).unwrap()),
                tls_key: Some(CanonicalPath::new(second_key_path).unwrap()),
            }))
            .await
            .unwrap(),
    );
    assert_ne!(
        restarted.server.tls_spki_sha256,
        started.server.tls_spki_sha256
    );
    assert_eq!(
        client_a
            .request(remote_models("gpu-b", None, 1))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::TlsVerificationFailed
    );
    let updated = remote_action(
        client_a
            .request(IpcMethod::PeerSetUrl(PeerSetUrlParams {
                remote: "gpu-b".to_owned(),
                url: endpoint,
                fingerprint: None,
                ca_file: Some(CanonicalPath::new(second_certificate_path).unwrap()),
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        updated.peer.endpoints[0].trust_mode,
        EndpointTrustMode::PrivateCa
    );
    assert!(
        model_list(
            client_a
                .request(remote_models("gpu-b", None, 1))
                .await
                .unwrap()
        )
        .items
        .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_tls_only_fails_remote_listener_and_local_commands_recover_after_repair() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    let pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid);
    client
        .request(server_start(Some("127.0.0.1"), Some(0), false))
        .await
        .unwrap();
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let certificate_path = fs::read_dir(home.path().join("remote/tls"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().ends_with(".cert.der"))
        .unwrap();
    let certificate = fs::read(&certificate_path).unwrap();
    fs::write(&certificate_path, b"broken certificate").unwrap();

    let error = client
        .request(server_start(None, None, false))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::TlsVerificationFailed);
    assert_eq!(client.ensure_ready().await.unwrap().daemon_pid, pid);
    let local = client
        .request(IpcMethod::ModelsList(ListRequest {
            query: None,
            state: ModelListState::All,
            source: None,
            limit: Some(1),
            cursor: None,
        }))
        .await
        .unwrap();
    assert!(matches!(local, IpcResult::Document(_)));
    let failed = wait_for_server_state(&client, ServerRuntimeState::Failed).await;
    assert!(
        failed
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("TLS"))
    );

    fs::write(&certificate_path, certificate).unwrap();
    let repaired = server_action(
        client
            .request(server_start(None, None, false))
            .await
            .unwrap(),
    );
    assert_eq!(repaired.server.runtime_state, ServerRuntimeState::Running);
    assert!(repaired.server.last_error.is_none());
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_tls_on_restart_isolated_before_local_scheduler_and_listener_restore() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    let first_pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(first_pid);
    client
        .request(server_start(Some("127.0.0.1"), Some(0), false))
        .await
        .unwrap();
    let certificate_path = fs::read_dir(home.path().join("remote/tls"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().ends_with(".cert.der"))
        .unwrap();
    let certificate = fs::read(&certificate_path).unwrap();

    kill(Pid::from_raw(first_pid.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(first_pid).await;
    fs::write(&certificate_path, b"broken certificate").unwrap();

    let second_pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(second_pid);
    assert_ne!(second_pid, first_pid);
    let failed = wait_for_server_state(&client, ServerRuntimeState::Failed).await;
    assert!(
        failed
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("TLS"))
    );
    let local = client
        .request(IpcMethod::ModelsList(ListRequest {
            query: None,
            state: ModelListState::All,
            source: None,
            limit: Some(1),
            cursor: None,
        }))
        .await
        .unwrap();
    assert!(matches!(local, IpcResult::Document(_)));
    let log = fs::read_to_string(client.paths().log.clone()).unwrap();
    assert!(log.contains("remote credential recovery failed"));

    fs::write(&certificate_path, certificate).unwrap();
    let repaired = server_action(
        client
            .request(server_start(None, None, false))
            .await
            .unwrap(),
    );
    assert_eq!(repaired.server.runtime_state, ServerRuntimeState::Running);
    assert!(repaired.server.last_error.is_none());
    client
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn default_pull_slots_cancel_retry_and_idempotence_are_persisted() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    let health = client.ensure_ready().await.unwrap();
    guard.track(health.daemon_pid);

    let mut pulls = Vec::new();
    for index in 0..6 {
        pulls.push(submitted(client.request(pull(index)).await.unwrap()));
    }

    let deadline = Instant::now() + WAIT;
    loop {
        let mut states = Vec::new();
        for task_id in &pulls {
            states.push(
                task_status(
                    client
                        .request(IpcMethod::TaskShow(target(task_id)))
                        .await
                        .unwrap(),
                )
                .0,
            );
        }
        if states[..5]
            .iter()
            .all(|status| *status == TaskStatus::Downloading)
            && states[5] == TaskStatus::Queued
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "default pull concurrency did not run five tasks and queue the sixth: {states:?}"
        );
        sleep(Duration::from_millis(10)).await;
    }

    release_downloads(&home);
    for task_id in &pulls {
        let documents = client.watch(task_id.clone(), None).await.unwrap();
        assert!(matches!(
            documents.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }

    let first_page = client
        .request(IpcMethod::ModelsList(ListRequest {
            query: None,
            state: ModelListState::All,
            source: None,
            limit: Some(1),
            cursor: None,
        }))
        .await
        .unwrap();
    let IpcResult::Document(document) = first_page else {
        panic!("expected document result");
    };
    let OutputDocument::ModelList(first_page) = *document else {
        panic!("expected model_list");
    };
    assert_eq!(first_page.schema_version, ModelListSchemaVersion::V3);
    let cursor = first_page
        .data
        .next_cursor
        .expect("three models need another page");
    let changed_filter = client
        .request(IpcMethod::ModelsList(ListRequest {
            query: None,
            state: ModelListState::Ready,
            source: None,
            limit: Some(1),
            cursor: Some(cursor),
        }))
        .await
        .unwrap_err();
    assert_eq!(changed_filter.code(), ErrorCode::InvalidCursor);

    hold_downloads(&home);
    let slow = v1_client(&home);
    let canceled = submitted(slow.request(pull(99)).await.unwrap());
    let first = slow
        .request(IpcMethod::TaskCancel(target(&canceled)))
        .await
        .unwrap();
    let IpcResult::Document(document) = first else {
        panic!("expected document result");
    };
    let OutputDocument::TaskAction(first) = *document else {
        panic!("expected task_action");
    };
    assert!(first.data.changed);
    assert_eq!(first.data.task.status, TaskStatus::Canceled);

    let second = slow
        .request(IpcMethod::TaskCancel(target(&canceled)))
        .await
        .unwrap();
    let IpcResult::Document(document) = second else {
        panic!("expected document result");
    };
    let OutputDocument::TaskAction(second) = *document else {
        panic!("expected idempotent task_action");
    };
    assert!(!second.data.changed);

    let retry = submitted(
        slow.request(IpcMethod::TaskRetry(ExactRetryParams {
            task_id: canceled.clone(),
            fresh: false,
            background: true,
        }))
        .await
        .unwrap(),
    );
    assert_ne!(retry, canceled);
    release_downloads(&home);
    let documents = slow.watch(retry.clone(), None).await.unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    hold_downloads(&home);
    let detached = submitted(slow.request(pull(100)).await.unwrap());
    let observer = {
        let client = slow.clone();
        let target = detached.clone();
        tokio::spawn(async move { client.watch(target, None).await })
    };
    sleep(Duration::from_millis(10)).await;
    observer.abort();
    release_downloads(&home);
    let documents = slow.watch(detached.clone(), None).await.unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let registry = Registry::open(&slow.paths().home.join("registry-v2.db")).unwrap();
    assert_eq!(
        registry.task(&retry).unwrap().parent_task_id,
        Some(canceled)
    );
    // The inherited fake-step variable must never bypass real file verification.
    for task_id in pulls.iter().chain([&retry, &detached]) {
        let task = registry.task(task_id).unwrap();
        let model = registry.model(task.model_id.as_ref().unwrap()).unwrap();
        let path = std::path::Path::new(model.final_path.as_str());
        assert_eq!(fs::read(path.join("config.json")).unwrap(), b"{}");
        assert_eq!(
            fs::read(path.join("weights.bin")).unwrap(),
            b"verified fixture weights"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn cancel_uses_current_progress_version_and_concurrent_retry_creates_one_child() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);

    let parent = submitted(client.request(pull(700)).await.unwrap());
    let (_, selected_version) = wait_for_active(&client, &parent).await;
    let deadline = Instant::now() + WAIT;
    let progressed_version = loop {
        let (status, version) = task_status(
            client
                .request(IpcMethod::TaskShow(target(&parent)))
                .await
                .unwrap(),
        );
        if status.is_active() && version > selected_version {
            break version;
        }
        assert!(
            Instant::now() < deadline,
            "task did not publish a later active progress version"
        );
        sleep(Duration::from_millis(10)).await;
    };

    let canceled = client
        .request(IpcMethod::TaskCancel(target(&parent)))
        .await
        .unwrap();
    let IpcResult::Document(document) = canceled else {
        panic!("expected task action");
    };
    let OutputDocument::TaskAction(canceled) = *document else {
        panic!("expected task action");
    };
    assert!(canceled.data.changed);
    assert_eq!(canceled.data.task.status, TaskStatus::Canceled);
    assert!(canceled.data.task.state_version > progressed_version);

    let first_client = client.clone();
    let first_parent = parent.clone();
    let first = tokio::spawn(async move {
        first_client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: first_parent,
                fresh: false,
                background: true,
            }))
            .await
    });
    let second_client = client.clone();
    let second_parent = parent.clone();
    let second = tokio::spawn(async move {
        second_client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: second_parent,
                fresh: false,
                background: true,
            }))
            .await
    });

    let mut child = None;
    let mut conflicts = 0;
    for result in [first.await.unwrap(), second.await.unwrap()] {
        match result {
            Ok(result) => child = Some(submitted(result)),
            Err(error) => {
                assert_eq!(error.code(), ErrorCode::StateConflict);
                conflicts += 1;
            }
        }
    }
    assert_eq!(conflicts, 1);
    let child = child.expect("one retry must create a child");

    let resolved = client
        .request(IpcMethod::TargetsResolve(ResolveParams {
            query: TargetQuery::task_id_filter(parent.as_str().parse().unwrap()),
            action: ResolveAction::TaskRetry,
            cursor: None,
            limit: MAX_PAGE_SIZE,
            expected_set_digest: None,
        }))
        .await
        .unwrap();
    let IpcResult::Candidates(resolved) = resolved else {
        panic!("expected retry candidate page");
    };
    assert_eq!(resolved.total_count, 1);
    assert_eq!(resolved.items[0].task_id.as_ref(), Some(&parent));

    let error = client
        .request(IpcMethod::TaskRetry(ExactRetryParams {
            task_id: parent.clone(),
            fresh: false,
            background: true,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::StateConflict);
    let modelship_cli::v1::client::ClientError::Remote(error) = error else {
        panic!("expected daemon state conflict");
    };
    assert_eq!(
        error.details["alternative_actions"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert!(
        error
            .action
            .as_deref()
            .is_some_and(|action| action.contains(child.as_str()))
    );

    let registry = Registry::open(&client.paths().home.join("registry-v2.db")).unwrap();
    assert_eq!(registry.task_children(&parent).unwrap().len(), 1);
    drop(registry);
    client
        .request(IpcMethod::TaskCancel(target(&child)))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_concurrency_updates_apply_without_canceling_active_tasks() {
    let home = TempDir::new().unwrap();
    ConfigStore::from_home(home.path().to_path_buf())
        .update(&ConfigUpdate {
            pull_concurrency: Some(2),
            ..ConfigUpdate::default()
        })
        .unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    guard.track(client.ensure_ready().await.unwrap().daemon_pid);

    let first = submitted(client.request(pull(300)).await.unwrap());
    let second = submitted(client.request(pull(301)).await.unwrap());
    let third = submitted(client.request(pull(302)).await.unwrap());
    let deadline = Instant::now() + WAIT;
    loop {
        let states = [
            task_status(
                client
                    .request(IpcMethod::TaskShow(target(&first)))
                    .await
                    .unwrap(),
            )
            .0,
            task_status(
                client
                    .request(IpcMethod::TaskShow(target(&second)))
                    .await
                    .unwrap(),
            )
            .0,
            task_status(
                client
                    .request(IpcMethod::TaskShow(target(&third)))
                    .await
                    .unwrap(),
            )
            .0,
        ];
        if states[0] == TaskStatus::Downloading
            && states[1] == TaskStatus::Downloading
            && states[2] == TaskStatus::Queued
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "configured pull limit was not applied: {states:?}"
        );
        sleep(Duration::from_millis(10)).await;
    }

    ConfigStore::from_home(home.path().to_path_buf())
        .update(&ConfigUpdate {
            pull_concurrency: Some(3),
            ..ConfigUpdate::default()
        })
        .unwrap();
    let fourth = submitted(client.request(pull(303)).await.unwrap());
    let (third_status, _) = wait_for_active(&client, &third).await;
    assert!(third_status.is_active());

    ConfigStore::from_home(home.path().to_path_buf())
        .update(&ConfigUpdate {
            pull_concurrency: Some(1),
            ..ConfigUpdate::default()
        })
        .unwrap();
    let fifth = submitted(client.request(pull(304)).await.unwrap());
    sleep(Duration::from_millis(50)).await;
    let mut states = Vec::new();
    for task_id in [&first, &second, &third, &fifth] {
        states.push(
            task_status(
                client
                    .request(IpcMethod::TaskShow(target(task_id)))
                    .await
                    .unwrap(),
            )
            .0,
        );
    }
    assert!(
        states[..3]
            .iter()
            .all(|status| *status == TaskStatus::Downloading)
    );
    let fifth_status = states[3];
    assert_eq!(fifth_status, TaskStatus::Queued);

    for task_id in [first, second, third, fourth, fifth] {
        client
            .request(IpcMethod::TaskCancel(target(&task_id)))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_reconnects_after_crash_and_only_active_work_is_recovered() {
    let home = TempDir::new().unwrap();
    let guard = Arc::new(ProcessGuard::default());
    let client = v1_client(&home);
    let first_pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(first_pid);
    let task_id = submitted(client.request(pull(200)).await.unwrap());
    let (_, observed_version) = wait_for_active(&client, &task_id).await;

    let watching_client = client.clone();
    let watching_target = task_id.clone();
    let watch = tokio::spawn(async move {
        watching_client
            .watch(watching_target, Some(observed_version))
            .await
    });
    sleep(Duration::from_millis(50)).await;
    kill(Pid::from_raw(first_pid.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(first_pid).await;

    let second_pid = client.ensure_ready().await.unwrap().daemon_pid;
    assert_ne!(first_pid, second_pid);
    guard.track(second_pid);
    release_downloads(&home);
    let documents = watch.await.unwrap().unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    assert_eq!(client.ensure_ready().await.unwrap().daemon_pid, second_pid);

    let registry_path = client.paths().home.join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    assert!(
        registry
            .task_events(&task_id, None)
            .unwrap()
            .iter()
            .any(|event| event.event_type == "task_recovered")
    );
    let terminal = registry.task(&task_id).unwrap();
    assert_eq!(terminal.status, TaskStatus::Completed);
    drop(registry);

    kill(Pid::from_raw(second_pid.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(second_pid).await;
    let third = v1_client(&home);
    let third_pid = third.ensure_ready().await.unwrap().daemon_pid;
    guard.track(third_pid);
    sleep(Duration::from_millis(150)).await;
    let registry = Registry::open(&registry_path).unwrap();
    let after_restart = registry.task(&task_id).unwrap();
    assert_eq!(after_restart.status, TaskStatus::Completed);
    assert_eq!(after_restart.state_version, terminal.state_version);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p25_multi_node_sessions_are_isolated_reused_revoked_and_identity_bound() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let home_c = TempDir::new().unwrap();
    let home_d = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    let client_c = v1_client(&home_c);
    let client_d = v1_client(&home_d);
    for client in [&client_a, &client_b, &client_c, &client_d] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let server_c = server_action(
        client_c
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let endpoint_b = server_b.connect_endpoints[0].clone();
    let endpoint_c = server_c.connect_endpoints[0].clone();
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let key_c = secret(
        client_c
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );

    assert_eq!(
        client_a
            .request(login(
                &endpoint_b,
                Some("gpu-b"),
                &key_b,
                Some(&"0".repeat(64)),
            ))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::TlsVerificationFailed
    );

    let a_to_b = login_result(
        client_a
            .request(login(
                &endpoint_b,
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let a_to_c = login_result(
        client_a
            .request(login(
                &endpoint_c,
                Some("gpu-c"),
                &key_c,
                Some(&server_c.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let d_to_b = login_result(
        client_d
            .request(login(
                &endpoint_b,
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    assert!(a_to_b.created && a_to_c.created && d_to_b.created);
    assert_ne!(a_to_b.session_id, d_to_b.session_id);
    assert_ne!(a_to_b.peer.node_id, a_to_c.peer.node_id);

    let reused = login_result(
        client_a
            .request(login("gpu-b", None, &key_b, None))
            .await
            .unwrap(),
    );
    assert!(!reused.created);
    assert_eq!(reused.session_id, a_to_b.session_id);

    let logged_out_b = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: Some("gpu-b".to_owned()),
                all: false,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(logged_out_b.items.len(), 1);
    assert!(logged_out_b.items[0].local_credentials_removed);
    assert_eq!(
        logged_out_b.items[0].server_revocation,
        ServerRevocationState::Revoked
    );
    assert_eq!(
        client_a
            .request(remote_models("gpu-b", None, 1))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::AuthRequired
    );
    assert!(
        model_list(
            client_a
                .request(remote_models("gpu-c", None, 1))
                .await
                .unwrap()
        )
        .items
        .is_empty()
    );
    assert!(
        model_list(
            client_d
                .request(remote_models("gpu-b", None, 1))
                .await
                .unwrap()
        )
        .items
        .is_empty()
    );

    let replacement = login_result(
        client_a
            .request(login("gpu-b", None, &key_b, None))
            .await
            .unwrap(),
    );
    assert!(replacement.created);
    assert_ne!(replacement.session_id, a_to_b.session_id);

    client_b
        .request(IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
            bootstrap_key: None,
        }))
        .await
        .unwrap();
    for client in [&client_a, &client_d] {
        assert_eq!(
            client
                .request(remote_models("gpu-b", None, 1))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::AuthRevoked
        );
    }
    assert!(
        model_list(
            client_a
                .request(remote_models("gpu-c", None, 1))
                .await
                .unwrap()
        )
        .items
        .is_empty()
    );

    let next_key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let rotated = login_result(
        client_a
            .request(login("gpu-b", None, &next_key_b, None))
            .await
            .unwrap(),
    );
    assert!(rotated.created);
    let rotated_reuse = login_result(
        client_a
            .request(login("gpu-b", None, &next_key_b, None))
            .await
            .unwrap(),
    );
    assert!(!rotated_reuse.created);
    assert_eq!(rotated_reuse.session_id, rotated.session_id);

    let merged = remote_action(
        client_a
            .request(IpcMethod::PeerSetUrl(PeerSetUrlParams {
                remote: "gpu-b".to_owned(),
                url: format!("https://localhost:{}", server_b.port),
                fingerprint: Some(server_b.tls_spki_sha256.clone()),
                ca_file: None,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(merged.peer.node_id, a_to_b.peer.node_id);
    assert_eq!(merged.peer.endpoints.len(), 2);
    let reused_through_second_endpoint = login_result(
        client_a
            .request(login(
                &format!("https://localhost:{}", server_b.port),
                None,
                &next_key_b,
                None,
            ))
            .await
            .unwrap(),
    );
    assert!(!reused_through_second_endpoint.created);

    assert_eq!(
        client_a
            .request(IpcMethod::PeerSetUrl(PeerSetUrlParams {
                remote: "gpu-b".to_owned(),
                url: endpoint_c,
                fingerprint: Some(server_c.tls_spki_sha256.clone()),
                ca_file: None,
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::RemoteIdentityChanged
    );
    assert_eq!(
        client_a
            .request(IpcMethod::PeerAlias(PeerAliasParams {
                remote: "gpu-b".to_owned(),
                alias: Some("gpu-c".to_owned()),
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::RemoteAliasConflict
    );
    let first_peer_page = remote_list(
        client_a
            .request(IpcMethod::PeersList(PageParams {
                cursor: None,
                limit: 1,
            }))
            .await
            .unwrap(),
    );
    let peer_cursor = first_peer_page.next_cursor.unwrap();
    let renamed = remote_action(
        client_a
            .request(IpcMethod::PeerAlias(PeerAliasParams {
                remote: "gpu-b".to_owned(),
                alias: Some("archive-b".to_owned()),
            }))
            .await
            .unwrap(),
    );
    assert_eq!(renamed.peer.alias.as_deref(), Some("archive-b"));
    assert_eq!(
        client_a
            .request(IpcMethod::PeersList(PageParams {
                cursor: Some(peer_cursor),
                limit: 1,
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidCursor
    );

    let all = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: None,
                all: true,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(all.items.len(), 2);
    assert!(all.items.iter().all(|item| item.local_credentials_removed));
    let repeated = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: None,
                all: true,
            }))
            .await
            .unwrap(),
    );
    assert!(repeated.items.iter().all(|item| {
        item.server_revocation == ServerRevocationState::NotNeeded
            && item.result == modelship_core::v1::contract::LogoutItemResult::AlreadyLoggedOut
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p25_remote_catalog_source_and_cursors_track_remote_and_local_changes() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }
    release_downloads(&home_b);
    for index in [701, 702] {
        let task_id = submitted(client_b.request(pull(index)).await.unwrap());
        let documents = client_b.watch(task_id, None).await.unwrap();
        assert!(matches!(
            documents.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );

    let first = model_list(
        client_a
            .request(remote_models("gpu-b", None, 1))
            .await
            .unwrap(),
    );
    assert_eq!(first.items.len(), 1);
    assert!(first.next_cursor.is_some());
    let first_item = &first.items[0];
    assert_eq!(first_item.source, ModelSource::Modelship);
    assert_eq!(first_item.source_display, "gpu-b");
    assert_eq!(first_item.source_alias.as_deref(), Some("gpu-b"));
    assert_eq!(first_item.source_ip.as_deref(), Some("127.0.0.1"));
    assert!(first_item.source_endpoint.is_some());
    assert!(first_item.remote_origin.is_some());
    let repeated_first = model_list(
        client_a
            .request(remote_models("gpu-b", None, 1))
            .await
            .unwrap(),
    );
    assert_eq!(repeated_first.items[0].created_at, first_item.created_at);
    assert_eq!(repeated_first.items[0].updated_at, first_item.updated_at);

    let no_match = model_list(
        client_a
            .request(IpcMethod::RemoteModelsList(RemoteQueryParams {
                remote: "gpu-b".to_owned(),
                query: Some("definitely-not-a-model".to_owned()),
                model_id: None,
                content_digest: None,
                cursor: None,
                limit: 2,
                expected_set_digest: None,
            }))
            .await
            .unwrap(),
    );
    assert!(no_match.items.is_empty());
    assert!(no_match.next_cursor.is_none());

    let model_id = first_item.model_id.clone().unwrap();
    let short_model_id = model_id.as_str()[..16].to_owned();
    let short_resolved = client_a
        .request(IpcMethod::RemoteModelsResolve(RemoteQueryParams {
            remote: "gpu-b".to_owned(),
            query: Some(short_model_id),
            model_id: None,
            content_digest: None,
            cursor: None,
            limit: 2,
            expected_set_digest: None,
        }))
        .await
        .unwrap();
    let IpcResult::Document(short_document) = short_resolved else {
        panic!("expected remote model detail");
    };
    let OutputDocument::ModelInfo(short_detail) = *short_document else {
        panic!("expected model_info document");
    };
    assert_eq!(short_detail.data.model.model_id, model_id);

    let resolved = client_a
        .request(IpcMethod::RemoteModelsResolve(RemoteQueryParams {
            remote: "gpu-b".to_owned(),
            query: None,
            model_id: Some(model_id.clone()),
            content_digest: None,
            cursor: None,
            limit: 2,
            expected_set_digest: None,
        }))
        .await
        .unwrap();
    let IpcResult::Document(document) = resolved else {
        panic!("expected remote model detail");
    };
    let OutputDocument::ModelInfo(detail) = *document else {
        panic!("expected model_info document");
    };
    assert_eq!(detail.data.model.model_id, model_id);
    assert_eq!(detail.data.model.source, ModelSource::Modelship);

    let stale_remote_cursor = first.next_cursor.unwrap();
    let task_id = submitted(client_b.request(pull(703)).await.unwrap());
    let documents = client_b.watch(task_id, None).await.unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    assert_eq!(
        client_a
            .request(remote_models("gpu-b", Some(stale_remote_cursor), 1))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidCursor
    );

    let fresh = model_list(
        client_a
            .request(remote_models("gpu-b", None, 1))
            .await
            .unwrap(),
    );
    let stale_display_cursor = fresh.next_cursor.unwrap();
    remote_action(
        client_a
            .request(IpcMethod::PeerAlias(PeerAliasParams {
                remote: "gpu-b".to_owned(),
                alias: Some("archive-b".to_owned()),
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        client_a
            .request(remote_models("archive-b", Some(stale_display_cursor), 1))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidCursor
    );
    let renamed = model_list(
        client_a
            .request(remote_models("archive-b", None, 1))
            .await
            .unwrap(),
    );
    assert_eq!(renamed.items[0].source_display, "archive-b");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p26_remote_pull_streams_verifies_publishes_and_reuses_the_managed_object() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }

    release_downloads(&home_b);
    let source_task_id = submitted(client_b.request(pull(801)).await.unwrap());
    let source_documents = client_b.watch(source_task_id, None).await.unwrap();
    assert!(matches!(
        source_documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let login = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );

    let remote_page = model_list(
        client_a
            .request(remote_models("gpu-b", None, 2))
            .await
            .unwrap(),
    );
    assert_eq!(remote_page.items.len(), 1);
    let remote_model = &remote_page.items[0];
    assert_eq!(remote_model.name, "Acme/P3Fixture801");
    let remote_model_id = remote_model.model_id.clone().unwrap();
    let content_digest = remote_model.content_digest.clone().unwrap();
    let storage = home_a.path().join("received-models");
    fs::create_dir_all(&storage).unwrap();
    let storage_root = CanonicalPath::new(storage.canonicalize().unwrap()).unwrap();
    let request = RemotePullSubmitParams {
        remote: "gpu-b".to_owned(),
        remote_model_id,
        content_digest: Some(content_digest.clone()),
        storage_root: storage_root.clone(),
        replace: false,
        background: true,
    };

    let first_task_id = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(request.clone()))
            .await
            .unwrap(),
    );
    let first_documents = client_a.watch(first_task_id.clone(), None).await.unwrap();
    assert!(matches!(
        first_documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let registry_path = client_a.paths().home.join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    let first_task = registry.task(&first_task_id).unwrap();
    let first_model_id = first_task.model_id.clone().unwrap();
    let first_model = registry.model(&first_model_id).unwrap();
    assert_eq!(
        first_model.source_peer_id.as_ref(),
        Some(&login.peer.node_id)
    );
    assert_eq!(first_model.content_digest.as_ref(), Some(&content_digest));
    assert_eq!(
        first_model.remote_origin.as_ref().unwrap().source,
        ModelSource::Huggingface
    );
    assert_eq!(
        fs::read(first_model.final_path.as_path().join("config.json")).unwrap(),
        b"{}"
    );
    assert_eq!(
        fs::read(first_model.final_path.as_path().join("weights.bin")).unwrap(),
        b"verified fixture weights"
    );
    let first_object = registry
        .local_managed_object(&storage_root, &content_digest)
        .unwrap()
        .unwrap();
    drop(registry);

    let second_task_id = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(request))
            .await
            .unwrap(),
    );
    assert_ne!(second_task_id, first_task_id);
    let second_documents = client_a.watch(second_task_id.clone(), None).await.unwrap();
    assert!(matches!(
        second_documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let registry = Registry::open(&registry_path).unwrap();
    let second_task = registry.task(&second_task_id).unwrap();
    assert_eq!(second_task.model_id.as_ref(), Some(&first_model_id));
    assert_eq!(
        registry
            .local_managed_object(&storage_root, &content_digest)
            .unwrap()
            .unwrap(),
        first_object
    );
    assert_eq!(
        registry.model(&first_model_id).unwrap().final_path,
        first_model.final_path
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[allow(clippy::too_many_lines)]
async fn p27_push_needs_only_the_destination_listener_and_reconciles_receipts() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }

    release_downloads(&home_a);
    let acquisition_task_id = submitted(client_a.request(pull(901)).await.unwrap());
    let acquisition = client_a
        .watch(acquisition_task_id.clone(), None)
        .await
        .unwrap();
    assert!(matches!(
        acquisition.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_a_path = client_a.paths().home.join("registry-v2.db");
    let registry_a = Registry::open(&registry_a_path).unwrap();
    let source_task = registry_a.task(&acquisition_task_id).unwrap();
    let source_model_id = source_task.model_id.clone().unwrap();
    let source_model = registry_a.model(&source_model_id).unwrap();
    let source_latest_task = source_model.latest_task_id.clone();
    drop(registry_a);

    assert_eq!(
        client_a
            .request(IpcMethod::ServerStatus(EmptyParams::default()))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::StateConflict
    );

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let owner_a = Registry::open(&registry_a_path)
        .unwrap()
        .remote_identity()
        .unwrap()
        .unwrap()
        .node_id;

    let request = PushSubmitParams {
        model_id: source_model_id.clone(),
        remote: "gpu-b".to_owned(),
        background: true,
    };
    let first_push_id = submitted(
        client_a
            .request(IpcMethod::PushSubmit(request.clone()))
            .await
            .unwrap(),
    );
    let first_documents = client_a.watch(first_push_id.clone(), None).await.unwrap();
    let receipt = first_documents
        .iter()
        .find_map(|document| match document {
            OutputDocument::TransferReceipt(envelope) => Some(envelope.data.clone()),
            _ => None,
        })
        .unwrap_or_else(|| {
            panic!("push watch omitted its immutable receipt: {first_documents:#?}")
        });
    assert!(matches!(
        first_documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let registry_a = Registry::open(&registry_a_path).unwrap();
    let first_push = registry_a.task(&first_push_id).unwrap();
    assert_eq!(first_push.kind, TaskKind::Push);
    assert_eq!(first_push.status, TaskStatus::Completed);
    assert_eq!(
        first_push.remote_commit_status.as_deref(),
        Some("completed")
    );
    assert_eq!(
        registry_a.model(&source_model_id).unwrap().latest_task_id,
        source_latest_task
    );
    assert_eq!(receipt.local_task_id, first_push_id);
    assert_eq!(
        receipt.destination_peer_id,
        first_push.remote_peer_id.clone().unwrap()
    );
    assert_eq!(
        first_push.remote_model_id.as_ref(),
        Some(&receipt.remote_model_id)
    );
    assert_eq!(
        first_push.remote_task_id.as_ref(),
        Some(&receipt.remote_task_id)
    );
    let source_digest = receipt.content_digest;
    let remote_model_id = receipt.remote_model_id;
    let remote_task_id = receipt.remote_task_id;
    drop(registry_a);

    let registry_b_path = client_b.paths().home.join("registry-v2.db");
    let registry_b = Registry::open(&registry_b_path).unwrap();
    let received = registry_b.model(&remote_model_id).unwrap();
    let receive_task = registry_b.task(&remote_task_id).unwrap();
    assert_eq!(receive_task.kind, TaskKind::Receive);
    assert_eq!(receive_task.status, TaskStatus::Completed);
    assert_eq!(received.content_digest.as_ref(), Some(&source_digest));
    assert_eq!(received.source_peer_id.as_ref(), Some(&owner_a));
    assert_eq!(
        fs::read(received.final_path.as_path().join("config.json")).unwrap(),
        b"{}"
    );
    assert_eq!(
        fs::read(received.final_path.as_path().join("weights.bin")).unwrap(),
        b"verified fixture weights"
    );
    let first_object = registry_b
        .local_managed_object(
            received.canonical_storage_root.as_ref().unwrap(),
            &source_digest,
        )
        .unwrap()
        .unwrap();
    drop(registry_b);

    let second_push_id = submitted(
        client_a
            .request(IpcMethod::PushSubmit(request))
            .await
            .unwrap(),
    );
    assert_ne!(second_push_id, first_push_id);
    let second_documents = client_a.watch(second_push_id.clone(), None).await.unwrap();
    assert!(matches!(
        second_documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_a = Registry::open(&registry_a_path).unwrap();
    let second_push = registry_a.task(&second_push_id).unwrap();
    assert_eq!(second_push.remote_model_id.as_ref(), Some(&remote_model_id));
    assert_eq!(
        registry_a.model(&source_model_id).unwrap().latest_task_id,
        source_latest_task
    );
    drop(registry_a);
    let registry_b = Registry::open(&registry_b_path).unwrap();
    assert_eq!(
        registry_b
            .local_managed_object(
                received.canonical_storage_root.as_ref().unwrap(),
                &source_digest,
            )
            .unwrap()
            .unwrap(),
        first_object
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p36_external_push_and_http_export_share_capacity_and_recover_after_enospc() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let space = home_a.path().join("space");
    fs::create_dir(&space).unwrap();
    for resource in ["metadata", "payload"] {
        fs::write(
            space.join(format!("{resource}.available")),
            u64::MAX.to_string(),
        )
        .unwrap();
    }
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a)
        .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_SPACE_DIR", space.clone());
    let client_b = v1_client(&home_b);
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);
    let source = home_a.path().join("capacity-source");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("weights.bin"), vec![42_u8; 2 * 1024 * 1024]).unwrap();
    let import_id = import_submitted(
        client_a
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source.clone()).unwrap(),
                recursive: false,
                name: Some(local_model_name("capacity-source").unwrap()),
                label: None,
                copy: false,
                storage_root: None,
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client_a
            .watch(import_id.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_path = client_a.paths().home.join("registry-v2.db");
    let model_id = Registry::open(&registry_path)
        .unwrap()
        .task(&import_id)
        .unwrap()
        .model_id
        .unwrap();
    let mut servers = Vec::new();
    for client in [&client_a, &client_b] {
        let server = server_action(
            client
                .request(server_start(Some("127.0.0.1"), Some(0), false))
                .await
                .unwrap(),
        )
        .server;
        let key = secret(
            client
                .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
                .await
                .unwrap(),
        );
        servers.push((server, key));
    }
    login_result(
        client_a
            .request(login(
                &servers[1].0.connect_endpoints[0],
                Some("destination"),
                &servers[1].1,
                Some(&servers[1].0.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let peer_login = login_result(
        client_b
            .request(login(
                &servers[0].0.connect_endpoints[0],
                Some("source"),
                &servers[0].1,
                Some(&servers[0].0.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let peer_token = fs::read_to_string(
        home_b
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", peer_login.session_id)),
    )
    .unwrap();
    let certificate = managed_tls_certificate(&home_a);
    for split in [false, true] {
        fs::write(space.join("metadata.device"), "1").unwrap();
        fs::write(space.join("payload.device"), if split { "2" } else { "1" }).unwrap();
        for resource in ["metadata", "payload"] {
            fs::write(space.join(format!("{resource}.available")), "0").unwrap();
            assert_push_capacity_failure(&client_a, &model_id, ErrorCode::TransferStorageLimit)
                .await;
            let response = https_request(
                servers[0].0.port,
                &certificate,
                Method::POST,
                "/api/v1/exports",
                Some(peer_token.trim()),
                &[],
                serde_json::to_vec(&json!({
                    "model_id": model_id, "idempotency_key": format!("low-{split}-{resource}"),
                    "expected_content_digest": null,
                }))
                .unwrap(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
            assert_eq!(
                Registry::open(&registry_path)
                    .unwrap()
                    .export_staging_reserved_bytes()
                    .unwrap(),
                0
            );
            fs::write(
                space.join(format!("{resource}.available")),
                u64::MAX.to_string(),
            )
            .unwrap();
        }
    }
    // Sparse Registry metadata exercises TiB boundaries without allocating TiB payloads.
    let python = std::env::var_os("MODELSHIP_WORKER_PYTHON").unwrap_or_else(|| "python3".into());
    let set_size = |size: u64| {
        let status = std::process::Command::new(&python).arg("-c").arg(
            "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('UPDATE models SET size_bytes=? WHERE model_id=?',(int(sys.argv[3]),sys.argv[2])); c.commit()")
            .arg(&registry_path).arg(model_id.as_str()).arg(size.to_string()).status().unwrap();
        assert!(status.success());
    };
    set_size(1024 * 1024 * 1024 * 1024 + 1);
    assert_push_capacity_failure(&client_a, &model_id, ErrorCode::TransferStorageLimit).await;
    set_size(2 * 1024 * 1024);
    {
        let mut registry = Registry::open(&registry_path).unwrap();
        for index in 0..4 {
            let operation_id = OperationId::new();
            registry
                .create_or_get_transfer(&modelship_core::v1::registry::CreateTransfer {
                    transfer_id: modelship_core::v1::domain::TransferId::new(),
                    operation_id: operation_id.clone(),
                    owner_node_id: servers[1].0.node_id.clone(),
                    bound_session_id: peer_login.session_id.clone(),
                    idempotency_key: format!("capacity-{index}"),
                    name: local_model_name(&format!("capacity-{index}")).unwrap(),
                    content_digest: "a".repeat(64).parse().unwrap(),
                    total_files: 1,
                    total_size_bytes: 1024 * 1024 * 1024 * 1024,
                    canonical_storage_root: CanonicalPath::new(home_a.path().to_path_buf())
                        .unwrap(),
                    reserved_payload_bytes: 1024 * 1024 * 1024 * 1024,
                    reserved_metadata_bytes: 1024 * 1024,
                    expires_at: "2060-01-01T00:00:00.000Z".to_owned(),
                    created_at: "2026-11-23T00:00:00.000Z".to_owned(),
                })
                .unwrap();
        }
    }
    assert_push_capacity_failure(&client_a, &model_id, ErrorCode::TransferStorageLimit).await;
    Registry::open(&registry_path)
        .unwrap()
        .expire_transfer_placeholders("2061-01-01T00:00:00.000Z")
        .unwrap();
    fs::write(
        space.join("copy.enospc-after-bytes"),
        (256 * 1024).to_string(),
    )
    .unwrap();
    assert_push_capacity_failure(&client_a, &model_id, ErrorCode::DiskFull).await;
    fs::remove_file(space.join("copy.enospc-after-bytes")).unwrap();
    let push_id = submitted(
        client_a
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: model_id.clone(),
                remote: "destination".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let documents = timeout(Duration::from_secs(30), client_a.watch(push_id, None))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    assert_eq!(
        documents
            .iter()
            .filter(|document| matches!(document, OutputDocument::TransferReceipt(_)))
            .count(),
        1
    );
    assert_eq!(
        fs::read(source.join("weights.bin")).unwrap(),
        vec![42_u8; 2 * 1024 * 1024]
    );
}

async fn assert_push_capacity_failure(
    client: &V1Client,
    model_id: &modelship_core::v1::domain::ModelId,
    code: ErrorCode,
) {
    let push_id = submitted(
        client
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: model_id.clone(),
                remote: "destination".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        wait_for_terminal_task(client, &push_id).await.status,
        TaskStatus::Failed
    );
    let registry_path = client.paths().home.join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    let task = registry.task(&push_id).unwrap();
    assert_eq!(task.error_code.as_deref(), Some(code.as_str()), "{task:#?}");
    let TaskInput::ModelshipPush(details) = registry.task_input(&push_id).unwrap() else {
        unreachable!()
    };
    if code == ErrorCode::TransferStorageLimit {
        assert!(registry.push_export_for_task(&push_id).unwrap().is_none());
        assert!(
            !details
                .storage_root
                .as_path()
                .join(".modelship-staging-v1")
                .join(&details.staging_key)
                .join("export")
                .exists()
        );
    }
    drop(registry);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if Registry::open(&registry_path)
            .unwrap()
            .export_staging_reserved_bytes()
            .unwrap()
            == 0
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "failed push leaked its staging reservation"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn p27_lost_commit_response_restarts_and_retries_without_duplicate_publish() {
    assert_lost_push_receipt_retry(None, false, false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn p36_push_unknown_receipt_reconciles_changed_and_missing_external_source() {
    for remove_source in [false, true] {
        for fresh in [false, true] {
            assert_lost_push_receipt_retry(Some(remove_source), fresh, false, false).await;
        }
    }
    assert_lost_push_receipt_retry(Some(true), true, true, false).await;
    for fresh in [false, true] {
        assert_lost_push_receipt_retry(Some(false), fresh, false, true).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn assert_lost_push_receipt_retry(
    external: Option<bool>,
    fresh: bool,
    revoke: bool,
    undecided: bool,
) {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let response_marker = home_a.path().join("drop-commit-response.once");
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a).with_daemon_environment(
        "MODELSHIP_V1_TEST_DROP_COMMIT_RESPONSE_MARKER",
        response_marker.clone(),
    );
    let fault_dir = home_b.path().join("commit-gates");
    fs::create_dir(&fault_dir).unwrap();
    let client_b = if undecided {
        v1_client(&home_b)
            .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_FAULT_DIR", fault_dir.clone())
            .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_COMMIT_GATE", "before-decision")
    } else {
        v1_client(&home_b)
    };
    let pid_a = client_a.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_a);
    let mut pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);

    let external_source = home_a.path().join("external-source");
    let acquisition_task_id = if external.is_some() {
        fs::create_dir(&external_source).unwrap();
        fs::write(
            external_source.join("weights.bin"),
            b"original external content",
        )
        .unwrap();
        import_submitted(
            client_a
                .request(IpcMethod::ImportSubmit(ImportRequest {
                    source_path: CanonicalPath::new(external_source.clone()).unwrap(),
                    recursive: false,
                    name: Some(local_model_name("receipt-source").unwrap()),
                    label: None,
                    copy: false,
                    storage_root: None,
                    background: true,
                    replace: false,
                }))
                .await
                .unwrap(),
        )
    } else {
        release_downloads(&home_a);
        submitted(client_a.request(pull(902)).await.unwrap())
    };
    assert!(matches!(
        client_a
            .watch(acquisition_task_id.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_a_path = client_a.paths().home.join("registry-v2.db");
    let registry_a = Registry::open(&registry_a_path).unwrap();
    let source_model_id = registry_a
        .task(&acquisition_task_id)
        .unwrap()
        .model_id
        .unwrap();
    drop(registry_a);

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let push_id = submitted(
        client_a
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: source_model_id,
                remote: "gpu-b".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    if undecided {
        let registry_a = Registry::open(&registry_a_path).unwrap();
        let TaskInput::ModelshipPush(details) = registry_a.task_input(&push_id).unwrap() else {
            unreachable!()
        };
        drop(registry_a);
        let registry_b_path = client_b.paths().home.join("registry-v2.db");
        let deadline = Instant::now() + Duration::from_secs(30);
        let transfer = loop {
            let registry_b = Registry::open(&registry_b_path).unwrap();
            if let Some(transfer) = registry_b
                .transfer_for_operation(&details.operation_id)
                .unwrap()
                && fault_dir
                    .join(format!("{}.before-decision.entered", transfer.transfer_id))
                    .is_file()
            {
                break transfer;
            }
            assert!(
                Instant::now() < deadline,
                "uncommitted transfer never entered its barrier"
            );
            sleep(Duration::from_millis(10)).await;
        };
        client_a
            .request(IpcMethod::TaskCancel(ExactTaskParams {
                task_id: push_id.clone(),
            }))
            .await
            .unwrap();
        fs::write(
            fault_dir.join(format!("{}.before-decision.release", transfer.transfer_id)),
            "release",
        )
        .unwrap();
        fs::write(external_source.join("weights.bin"), b"changed before retry").unwrap();
        let retry_id = submitted(
            client_a
                .request(IpcMethod::TaskRetry(ExactRetryParams {
                    task_id: push_id,
                    fresh,
                    background: true,
                }))
                .await
                .unwrap(),
        );
        assert_eq!(
            wait_for_terminal_task(&client_a, &retry_id).await.status,
            TaskStatus::Failed
        );
        let registry_a = Registry::open(&registry_a_path).unwrap();
        assert_eq!(
            registry_a.task(&retry_id).unwrap().error_code.as_deref(),
            Some(ErrorCode::SourceChanged.as_str())
        );
        let registry_b = Registry::open(&registry_b_path).unwrap();
        let retained = registry_b
            .transfer_for_operation(&details.operation_id)
            .unwrap()
            .unwrap();
        assert_eq!(retained.transfer_id, transfer.transfer_id);
        assert!(retained.receipt_model_id.is_none());
        assert_eq!(registry_b.tasks().unwrap().len(), 1);
        assert!(
            registry_b
                .models()
                .unwrap()
                .iter()
                .all(|model| model.state != ModelState::Ready)
        );
        return;
    }
    eprintln!("P36-C10 source={external:?} fresh={fresh} revoke={revoke}: push submitted");
    let failed = wait_for_terminal_task(&client_a, &push_id).await;
    assert_eq!(failed.status, TaskStatus::Failed);
    let registry_a = Registry::open(&registry_a_path).unwrap();
    let failed_record = registry_a.task(&push_id).unwrap();
    assert_eq!(
        failed_record.error_code.as_deref(),
        Some(ErrorCode::RemoteCommitUnknown.as_str())
    );
    assert_eq!(
        failed_record.remote_commit_status.as_deref(),
        Some("unknown")
    );
    let TaskInput::ModelshipPush(push_input) = registry_a.task_input(&push_id).unwrap() else {
        panic!("expected push task input");
    };
    let operation_id = push_input.operation_id.clone();
    drop(registry_a);
    assert!(response_marker.is_file());

    let registry_b_path = client_b.paths().home.join("registry-v2.db");
    let deadline = Instant::now() + Duration::from_secs(30);
    let completed_transfer = loop {
        let registry_b = Registry::open(&registry_b_path).unwrap();
        if let Some(transfer) = registry_b
            .transfer_for_operation(&operation_id)
            .unwrap()
            .filter(|transfer| transfer.lifecycle_state == TransferLifecycleState::Completed)
        {
            break transfer;
        }
        assert!(
            Instant::now() < deadline,
            "destination did not finish the commit whose response was lost"
        );
        sleep(Duration::from_millis(10)).await;
    };
    let receipt_model_id = completed_transfer.receipt_model_id.clone().unwrap();
    let receipt_task_id = completed_transfer.receipt_task_id.clone().unwrap();
    let transfer_id = completed_transfer.transfer_id.clone();
    let registry_b = Registry::open(&registry_b_path).unwrap();
    let model_count = registry_b.models().unwrap().len();
    let task_count = registry_b.tasks().unwrap().len();
    let received_model = registry_b.model(&receipt_model_id).unwrap();
    let managed_object = registry_b
        .local_managed_object(
            received_model.canonical_storage_root.as_ref().unwrap(),
            received_model.content_digest.as_ref().unwrap(),
        )
        .unwrap()
        .unwrap();
    drop(registry_b);

    if let Some(remove_source) = external {
        if remove_source {
            fs::remove_dir_all(&external_source).unwrap();
        } else {
            fs::write(
                external_source.join("weights.bin"),
                b"changed external content",
            )
            .unwrap();
        }
    }
    kill(Pid::from_raw(pid_a.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid_a).await;
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    kill(Pid::from_raw(pid_b.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid_b).await;
    pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);
    wait_for_server_state(&client_b, ServerRuntimeState::Running).await;

    eprintln!("P36-C10 source={external:?} fresh={fresh} revoke={revoke}: both daemons restarted");
    let mut parent_id = push_id.clone();
    if revoke {
        client_b
            .request(IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
                bootstrap_key: None,
            }))
            .await
            .unwrap();
        let rejected_id = submitted(
            client_a
                .request(IpcMethod::TaskRetry(ExactRetryParams {
                    task_id: parent_id,
                    fresh,
                    background: true,
                }))
                .await
                .unwrap(),
        );
        assert_eq!(
            wait_for_terminal_task(&client_a, &rejected_id).await.status,
            TaskStatus::Failed
        );
        let registry_a = Registry::open(&registry_a_path).unwrap();
        let rejected = registry_a.task(&rejected_id).unwrap();
        assert_eq!(rejected.remote_commit_status.as_deref(), Some("unknown"));
        assert!(rejected.remote_model_id.is_none());
        assert!(
            registry_a
                .push_export_for_task(&rejected_id)
                .unwrap()
                .is_none()
        );
        drop(registry_a);
        let key_b = secret(
            client_b
                .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
                .await
                .unwrap(),
        );
        login_result(
            client_a
                .request(login(
                    &server_b.connect_endpoints[0],
                    Some("gpu-b"),
                    &key_b,
                    Some(&server_b.tls_spki_sha256),
                ))
                .await
                .unwrap(),
        );
        parent_id = rejected_id;
    }
    let retry_id = submitted(
        client_a
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: parent_id,
                fresh,
                background: true,
            }))
            .await
            .unwrap(),
    );
    let documents = timeout(
        Duration::from_secs(30),
        client_a.watch(retry_id.clone(), None),
    )
    .await
    .expect("receipt-only retry watch timed out")
    .unwrap();
    assert!(matches!(
        documents.last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    assert_eq!(
        documents
            .iter()
            .filter(|document| matches!(document, OutputDocument::TransferReceipt(_)))
            .count(),
        1
    );
    let registry_a = Registry::open(&registry_a_path).unwrap();
    assert!(
        registry_a
            .push_export_for_task(&retry_id)
            .unwrap()
            .is_none(),
        "receipt reconciliation prepared a source export"
    );
    let retried = registry_a.task(&retry_id).unwrap();
    assert_eq!(retried.remote_commit_status.as_deref(), Some("completed"));
    assert_eq!(retried.remote_model_id.as_ref(), Some(&receipt_model_id));
    assert_eq!(retried.remote_task_id.as_ref(), Some(&receipt_task_id));
    assert_eq!(
        registry_a.task(&push_id).unwrap().status,
        TaskStatus::Failed
    );
    drop(registry_a);

    let registry_b = Registry::open(&registry_b_path).unwrap();
    let replayed = registry_b
        .transfer_for_operation(&operation_id)
        .unwrap()
        .unwrap();
    assert_eq!(replayed.transfer_id, transfer_id);
    assert_eq!(replayed.receipt_model_id.as_ref(), Some(&receipt_model_id));
    assert_eq!(replayed.receipt_task_id.as_ref(), Some(&receipt_task_id));
    assert_eq!(registry_b.models().unwrap().len(), model_count);
    assert_eq!(registry_b.tasks().unwrap().len(), task_count);
    assert_eq!(
        registry_b
            .local_managed_object(
                received_model.canonical_storage_root.as_ref().unwrap(),
                received_model.content_digest.as_ref().unwrap(),
            )
            .unwrap()
            .unwrap(),
        managed_object
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p27_https_upload_replay_recovery_reclaim_and_space_guards_match_contract() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let home_d = TempDir::new().unwrap();
    let fault_dir = home_b.path().join("transfer-faults");
    fs::create_dir(&fault_dir).unwrap();
    let metadata_available = fault_dir.join("metadata.available");
    let payload_available = fault_dir.join("payload.available");
    fs::write(&metadata_available, u64::MAX.to_string()).unwrap();
    fs::write(&payload_available, u64::MAX.to_string()).unwrap();

    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_SPACE_DIR", fault_dir.clone());
    let client_d = v1_client(&home_d);
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    let mut pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);
    guard.track(client_d.ensure_ready().await.unwrap().daemon_pid);

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let login_a = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let certificate = managed_tls_certificate(&home_b);
    let token_a = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", login_a.session_id)),
    )
    .unwrap();

    let transfer = create_direct_transfer(
        server_b.port,
        &certificate,
        token_a.trim(),
        "Direct-Protocol",
        vec![
            direct_transfer_file(0, "config.json", b"alpha"),
            direct_transfer_file(1, "weights.bin", b"bravo"),
        ],
    )
    .await;
    let page_zero = direct_manifest_page(&transfer, 0, false, vec![transfer.files[0].0.clone()]);
    let page_one = direct_manifest_page(&transfer, 1, true, vec![transfer.files[1].0.clone()]);
    assert_eq!(
        put_direct_manifest(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer,
            &page_one,
        )
        .await
        .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        put_direct_manifest(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer,
            &page_zero,
        )
        .await
        .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        put_direct_manifest(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer,
            &page_zero,
        )
        .await
        .status(),
        StatusCode::OK
    );
    let mut changed_page = page_zero.clone();
    changed_page.items[0].sha256 = "f".repeat(64);
    changed_page.page_digest = page_digest(
        &changed_page.operation_id,
        changed_page.page_index,
        changed_page.final_page,
        changed_page.total_files,
        changed_page.total_size_bytes,
        &changed_page.content_digest,
        &changed_page.items,
    )
    .unwrap();
    assert_eq!(
        put_direct_manifest(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer,
            &changed_page,
        )
        .await
        .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        put_direct_manifest(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer,
            &page_one,
        )
        .await
        .status(),
        StatusCode::CREATED
    );

    assert_eq!(
        upload_direct_chunk(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer.transfer_id,
            1,
            0,
            &transfer.files[1].1,
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        upload_direct_chunk(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer.transfer_id,
            0,
            1,
            &transfer.files[0].1,
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );
    let wrong_hash = "0".repeat(64);
    let wrong_offset = "0".to_owned();
    let wrong_length = transfer.files[0].1.len().to_string();
    let wrong_hash_response = https_request(
        server_b.port,
        &certificate,
        Method::PATCH,
        &format!("/api/v1/transfers/{}/files/0", transfer.transfer_id),
        Some(token_a.trim()),
        &[
            ("content-type", "application/octet-stream"),
            ("modelship-offset", &wrong_offset),
            ("modelship-length", &wrong_length),
            ("modelship-chunk-sha256", &wrong_hash),
        ],
        transfer.files[0].1.clone(),
    )
    .await;
    assert_eq!(
        wrong_hash_response.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let before_restart: serde_json::Value = serde_json::from_slice(
        direct_transfer_status(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer.transfer_id,
        )
        .await
        .body(),
    )
    .unwrap();
    assert_eq!(before_restart["durable_offsets"][0]["durable_offset"], 0);

    kill(Pid::from_raw(pid_b.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid_b).await;
    pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);
    wait_for_server_state(&client_b, ServerRuntimeState::Running).await;
    let recovered: serde_json::Value = serde_json::from_slice(
        direct_transfer_status(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer.transfer_id,
        )
        .await
        .body(),
    )
    .unwrap();
    assert_eq!(recovered["durable_offsets"][0]["durable_offset"], 0);
    let registry_b_path = client_b.paths().home.join("registry-v2.db");
    let registry_b = Registry::open(&registry_b_path).unwrap();
    let recovered_transfer = registry_b
        .transfer_for_operation(&transfer.operation_id)
        .unwrap()
        .unwrap();
    let receive_task_id = recovered_transfer.current_receive_task_id.unwrap();
    let TaskInput::ModelshipReceive(receive) = registry_b.task_input(&receive_task_id).unwrap()
    else {
        panic!("expected receive task input");
    };
    assert_eq!(
        fs::metadata(
            receive
                .storage_root
                .as_path()
                .join(".modelship-staging-v1")
                .join(&receive.staging_key)
                .join("modelship/snapshot/config.json")
        )
        .unwrap()
        .len(),
        0
    );
    drop(registry_b);

    let first_ack = upload_direct_chunk(
        server_b.port,
        &certificate,
        token_a.trim(),
        &transfer.transfer_id,
        0,
        0,
        &transfer.files[0].1,
    )
    .await;
    assert_eq!(first_ack.status(), StatusCode::OK);
    let first_ack: serde_json::Value = serde_json::from_slice(first_ack.body()).unwrap();
    assert_eq!(first_ack["replayed"], false);
    let replay = upload_direct_chunk(
        server_b.port,
        &certificate,
        token_a.trim(),
        &transfer.transfer_id,
        0,
        0,
        &transfer.files[0].1,
    )
    .await;
    assert_eq!(replay.status(), StatusCode::OK);
    let replay: serde_json::Value = serde_json::from_slice(replay.body()).unwrap();
    assert_eq!(replay["replayed"], true);
    assert_eq!(
        upload_direct_chunk(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer.transfer_id,
            0,
            0,
            b"ALPHA",
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );

    let logged_out = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: Some("gpu-b".to_owned()),
                all: false,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        logged_out.items[0].server_revocation,
        ServerRevocationState::Revoked
    );
    assert_eq!(
        direct_transfer_status(
            server_b.port,
            &certificate,
            token_a.trim(),
            &transfer.transfer_id,
        )
        .await
        .status(),
        StatusCode::UNAUTHORIZED
    );
    let replacement = login_result(
        client_a
            .request(login("gpu-b", None, &key_b, None))
            .await
            .unwrap(),
    );
    assert_ne!(replacement.session_id, login_a.session_id);
    let replacement_token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", replacement.session_id)),
    )
    .unwrap();
    let reclaimed = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        &format!("/api/v1/transfers/{}/reclaim", transfer.transfer_id),
        Some(replacement_token.trim()),
        &[],
        serde_json::to_vec(&json!({"fresh": false})).unwrap(),
    )
    .await;
    assert_eq!(reclaimed.status(), StatusCode::OK);
    let reclaimed: serde_json::Value = serde_json::from_slice(reclaimed.body()).unwrap();
    assert_eq!(reclaimed["durable_offsets"][0]["durable_offset"], 5);

    let login_d = login_result(
        client_d
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let token_d = fs::read_to_string(
        home_d
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", login_d.session_id)),
    )
    .unwrap();
    assert_eq!(
        https_request(
            server_b.port,
            &certificate,
            Method::POST,
            &format!("/api/v1/transfers/{}/reclaim", transfer.transfer_id),
            Some(token_d.trim()),
            &[],
            serde_json::to_vec(&json!({"fresh": false})).unwrap(),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        upload_direct_chunk(
            server_b.port,
            &certificate,
            replacement_token.trim(),
            &transfer.transfer_id,
            1,
            0,
            &transfer.files[1].1,
        )
        .await
        .status(),
        StatusCode::OK
    );
    let commit = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        &format!("/api/v1/transfers/{}/commit", transfer.transfer_id),
        Some(replacement_token.trim()),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(commit.status(), StatusCode::ACCEPTED);
    let completed = wait_for_transfer_state(
        server_b.port,
        &certificate,
        replacement_token.trim(),
        &transfer.transfer_id,
        "completed",
    )
    .await;
    assert_eq!(
        completed["receipt"]["operation_id"],
        transfer.operation_id.as_str()
    );

    fs::write(&metadata_available, "0").unwrap();
    let rejected_operation = OperationId::new();
    let rejected_files = vec![direct_transfer_file(0, "rejected.bin", b"x")];
    let rejected_digest = direct_content_digest(&rejected_files);
    let rejected = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        "/api/v1/transfers",
        Some(replacement_token.trim()),
        &[],
        serde_json::to_vec(&json!({
            "operation_id": rejected_operation,
            "idempotency_key": format!("direct-{rejected_operation}"),
            "name": "Metadata-Rejected",
            "content_digest": rejected_digest,
            "total_files": 1,
            "total_size_bytes": 1,
            "origin": null,
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::INSUFFICIENT_STORAGE);
    let rejected: serde_json::Value = serde_json::from_slice(rejected.body()).unwrap();
    assert_eq!(rejected["error"]["code"], "TRANSFER_STORAGE_LIMIT");
    assert_eq!(rejected["error"]["details"]["resource"], "metadata");
    assert_eq!(
        direct_transfer_status(
            server_b.port,
            &certificate,
            replacement_token.trim(),
            &transfer.transfer_id,
        )
        .await
        .status(),
        StatusCode::OK,
        "metadata pressure must not hide an existing receipt"
    );

    fs::write(&metadata_available, u64::MAX.to_string()).unwrap();
    fs::write(&payload_available, u64::MAX.to_string()).unwrap();
    let payload_transfer = create_direct_transfer(
        server_b.port,
        &certificate,
        replacement_token.trim(),
        "Payload-Rejected",
        vec![direct_transfer_file(0, "payload.bin", b"payload")],
    )
    .await;
    let payload_page = direct_manifest_page(
        &payload_transfer,
        0,
        true,
        vec![payload_transfer.files[0].0.clone()],
    );
    assert_eq!(
        put_direct_manifest(
            server_b.port,
            &certificate,
            replacement_token.trim(),
            &payload_transfer,
            &payload_page,
        )
        .await
        .status(),
        StatusCode::CREATED
    );
    fs::write(&payload_available, "0").unwrap();
    assert_eq!(
        expect_chunk_rejected_before_body(
            server_b.port,
            &certificate,
            replacement_token.trim(),
            &payload_transfer.transfer_id,
            0,
            payload_transfer.files[0].0.size_bytes,
            &payload_transfer.files[0].0.sha256,
        )
        .await,
        StatusCode::INSUFFICIENT_STORAGE.as_u16()
    );
    let payload_status: serde_json::Value = serde_json::from_slice(
        direct_transfer_status(
            server_b.port,
            &certificate,
            replacement_token.trim(),
            &payload_transfer.transfer_id,
        )
        .await
        .body(),
    )
    .unwrap();
    assert_eq!(payload_status["durable_offsets"][0]["durable_offset"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p27_cancel_and_revoke_before_commit_decision_prevent_publish() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let fault_dir = home_b.path().join("commit-gates");
    fs::create_dir(&fault_dir).unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_FAULT_DIR", fault_dir.clone())
        .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_COMMIT_GATE", "before-decision");
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let session = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let certificate = managed_tls_certificate(&home_b);
    let token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", session.session_id)),
    )
    .unwrap();

    let canceled = prepare_direct_transfer_for_commit(
        server_b.port,
        &certificate,
        token.trim(),
        "Cancel-Wins",
    )
    .await;
    let commit_port = server_b.port;
    let commit_certificate = certificate.clone();
    let commit_token = token.trim().to_owned();
    let commit_transfer = canceled.transfer_id.clone();
    let commit = tokio::spawn(async move {
        https_request(
            commit_port,
            &commit_certificate,
            Method::POST,
            &format!("/api/v1/transfers/{commit_transfer}/commit"),
            Some(&commit_token),
            &[],
            Vec::new(),
        )
        .await
    });
    let entered = fault_dir.join(format!("{}.before-decision.entered", canceled.transfer_id));
    wait_for_file(&entered).await;
    let cancel = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        &format!("/api/v1/transfers/{}/cancel", canceled.transfer_id),
        Some(token.trim()),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(cancel.status(), StatusCode::OK);
    let cancel: serde_json::Value = serde_json::from_slice(cancel.body()).unwrap();
    assert_eq!(cancel["state"], "canceled");
    fs::write(
        fault_dir.join(format!("{}.before-decision.release", canceled.transfer_id)),
        "release",
    )
    .unwrap();
    assert_eq!(commit.await.unwrap().status(), StatusCode::CONFLICT);

    let revoked = prepare_direct_transfer_for_commit(
        server_b.port,
        &certificate,
        token.trim(),
        "Revoke-Wins",
    )
    .await;
    let commit_port = server_b.port;
    let commit_certificate = certificate.clone();
    let commit_token = token.trim().to_owned();
    let commit_transfer = revoked.transfer_id.clone();
    let commit = tokio::spawn(async move {
        https_request(
            commit_port,
            &commit_certificate,
            Method::POST,
            &format!("/api/v1/transfers/{commit_transfer}/commit"),
            Some(&commit_token),
            &[],
            Vec::new(),
        )
        .await
    });
    wait_for_file(&fault_dir.join(format!("{}.before-decision.entered", revoked.transfer_id)))
        .await;
    let logout = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: Some("gpu-b".to_owned()),
                all: false,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        logout.items[0].server_revocation,
        ServerRevocationState::Revoked
    );
    fs::write(
        fault_dir.join(format!("{}.before-decision.release", revoked.transfer_id)),
        "release",
    )
    .unwrap();
    assert_eq!(commit.await.unwrap().status(), StatusCode::UNAUTHORIZED);

    let replacement = login_result(
        client_a
            .request(login("gpu-b", None, &key_b, None))
            .await
            .unwrap(),
    );
    let replacement_token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", replacement.session_id)),
    )
    .unwrap();
    let revoked_status: serde_json::Value = serde_json::from_slice(
        direct_transfer_status(
            server_b.port,
            &certificate,
            replacement_token.trim(),
            &revoked.transfer_id,
        )
        .await
        .body(),
    )
    .unwrap();
    assert_eq!(revoked_status["state"], "receiving");

    let registry = Registry::open(&client_b.paths().home.join("registry-v2.db")).unwrap();
    for operation_id in [&canceled.operation_id, &revoked.operation_id] {
        let transfer = registry
            .transfer_for_operation(operation_id)
            .unwrap()
            .unwrap();
        assert!(transfer.receipt_model_id.is_none());
        let task = registry
            .task(transfer.current_receive_task_id.as_ref().unwrap())
            .unwrap();
        assert_ne!(
            registry
                .model(task.model_id.as_ref().unwrap())
                .unwrap()
                .state,
            ModelState::Ready
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p27_commit_decision_survives_cancel_revoke_and_destination_restart() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let fault_dir = home_b.path().join("commit-gates");
    fs::create_dir(&fault_dir).unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_FAULT_DIR", fault_dir.clone())
        .with_daemon_environment("MODELSHIP_V1_TEST_TRANSFER_COMMIT_GATE", "after-decision");
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    let mut pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let session = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let certificate = managed_tls_certificate(&home_b);
    let token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", session.session_id)),
    )
    .unwrap();

    let decided = prepare_direct_transfer_for_commit(
        server_b.port,
        &certificate,
        token.trim(),
        "Decision-Wins",
    )
    .await;
    let commit_port = server_b.port;
    let commit_certificate = certificate.clone();
    let commit_token = token.trim().to_owned();
    let commit_transfer = decided.transfer_id.clone();
    let commit = tokio::spawn(async move {
        https_request(
            commit_port,
            &commit_certificate,
            Method::POST,
            &format!("/api/v1/transfers/{commit_transfer}/commit"),
            Some(&commit_token),
            &[],
            Vec::new(),
        )
        .await
    });
    wait_for_file(&fault_dir.join(format!("{}.after-decision.entered", decided.transfer_id))).await;
    assert_fresh_preserves_decided_transfer(
        &home_b,
        server_b.port,
        &certificate,
        token.trim(),
        &decided,
    )
    .await;
    let cancel = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        &format!("/api/v1/transfers/{}/cancel", decided.transfer_id),
        Some(token.trim()),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(cancel.status(), StatusCode::ACCEPTED);
    client_b
        .request(IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
            bootstrap_key: None,
        }))
        .await
        .unwrap();
    let next_key = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let replacement = login_result(
        client_a
            .request(login("gpu-b", None, &next_key, None))
            .await
            .unwrap(),
    );
    let replacement_token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", replacement.session_id)),
    )
    .unwrap();
    fs::write(
        fault_dir.join(format!("{}.after-decision.release", decided.transfer_id)),
        "release",
    )
    .unwrap();
    assert_eq!(commit.await.unwrap().status(), StatusCode::ACCEPTED);
    let completed = wait_for_transfer_state(
        server_b.port,
        &certificate,
        replacement_token.trim(),
        &decided.transfer_id,
        "completed",
    )
    .await;
    assert!(completed["receipt"].is_object());

    let restart = prepare_direct_transfer_for_commit(
        server_b.port,
        &certificate,
        replacement_token.trim(),
        "Decision-Restart",
    )
    .await;
    let commit_port = server_b.port;
    let commit_certificate = certificate.clone();
    let commit_token = replacement_token.trim().to_owned();
    let commit_transfer = restart.transfer_id.clone();
    let commit = tokio::spawn(async move {
        https_request(
            commit_port,
            &commit_certificate,
            Method::POST,
            &format!("/api/v1/transfers/{commit_transfer}/commit"),
            Some(&commit_token),
            &[],
            Vec::new(),
        )
        .await
    });
    wait_for_file(&fault_dir.join(format!("{}.after-decision.entered", restart.transfer_id))).await;
    assert_fresh_preserves_decided_transfer(
        &home_b,
        server_b.port,
        &certificate,
        replacement_token.trim(),
        &restart,
    )
    .await;
    commit.abort();
    let _ = commit.await;
    kill(Pid::from_raw(pid_b.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid_b).await;
    pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);
    wait_for_server_state(&client_b, ServerRuntimeState::Running).await;
    let recovered = wait_for_transfer_state(
        server_b.port,
        &certificate,
        replacement_token.trim(),
        &restart.transfer_id,
        "completed",
    )
    .await;
    assert_eq!(
        recovered["receipt"]["operation_id"],
        restart.operation_id.as_str()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 12)]
#[allow(clippy::too_many_lines)]
async fn p27_three_node_ring_and_bidirectional_pushes_do_not_cross_wait() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let home_c = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    let client_c = v1_client(&home_c);
    for client in [&client_a, &client_b, &client_c] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }
    for home in [&home_a, &home_b, &home_c] {
        release_downloads(home);
    }
    let alpha_source_task = submitted(client_a.request(pull(920)).await.unwrap());
    let bravo_source_task = submitted(client_b.request(pull(921)).await.unwrap());
    let charlie_source_task = submitted(client_c.request(pull(922)).await.unwrap());
    let (source_a, source_b, source_c) = timeout(Duration::from_secs(60), async {
        tokio::join!(
            client_a.watch(alpha_source_task.clone(), None),
            client_b.watch(bravo_source_task.clone(), None),
            client_c.watch(charlie_source_task.clone(), None),
        )
    })
    .await
    .expect("source acquisitions deadlocked");
    for documents in [source_a.unwrap(), source_b.unwrap(), source_c.unwrap()] {
        assert!(matches!(
            documents.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }
    let source_model = |client: &V1Client, task_id: &TaskId| {
        Registry::open(&client.paths().home.join("registry-v2.db"))
            .unwrap()
            .task(task_id)
            .unwrap()
            .model_id
            .unwrap()
    };
    let alpha_source_model = source_model(&client_a, &alpha_source_task);
    let bravo_source_model = source_model(&client_b, &bravo_source_task);
    let charlie_source_model = source_model(&client_c, &charlie_source_task);

    let server_a = server_action(
        client_a
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let server_c = server_action(
        client_c
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_a = secret(
        client_a
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let key_c = secret(
        client_c
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("node-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    login_result(
        client_b
            .request(login(
                &server_c.connect_endpoints[0],
                Some("node-c"),
                &key_c,
                Some(&server_c.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    login_result(
        client_c
            .request(login(
                &server_a.connect_endpoints[0],
                Some("node-a"),
                &key_a,
                Some(&server_a.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );

    let ring_a = submitted(
        client_a
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: alpha_source_model.clone(),
                remote: "node-b".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let ring_b = submitted(
        client_b
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: bravo_source_model.clone(),
                remote: "node-c".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let ring_c = submitted(
        client_c
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: charlie_source_model,
                remote: "node-a".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let ring = timeout(Duration::from_secs(60), async {
        tokio::join!(
            client_a.watch(ring_a, None),
            client_b.watch(ring_b, None),
            client_c.watch(ring_c, None),
        )
    })
    .await
    .expect("three-node ring push deadlocked");
    for documents in [ring.0.unwrap(), ring.1.unwrap(), ring.2.unwrap()] {
        assert!(matches!(
            documents.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }

    login_result(
        client_b
            .request(login(
                &server_a.connect_endpoints[0],
                Some("node-a"),
                &key_a,
                Some(&server_a.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let a_to_b = submitted(
        client_a
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: alpha_source_model,
                remote: "node-b".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let b_to_a = submitted(
        client_b
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: bravo_source_model,
                remote: "node-a".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let bidirectional = timeout(Duration::from_secs(60), async {
        tokio::join!(client_a.watch(a_to_b, None), client_b.watch(b_to_a, None),)
    })
    .await
    .expect("bidirectional push deadlocked");
    for documents in [bidirectional.0.unwrap(), bidirectional.1.unwrap()] {
        assert!(matches!(
            documents.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }

    for client in [&client_a, &client_b, &client_c] {
        let registry = Registry::open(&client.paths().home.join("registry-v2.db")).unwrap();
        assert!(
            registry
                .tasks()
                .unwrap()
                .iter()
                .any(|task| task.kind == TaskKind::Receive && task.status == TaskStatus::Completed)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[allow(clippy::too_many_lines)]
async fn p28_mixed_remote_local_load_keeps_control_progress_rss_and_permits_bounded() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let home_c = TempDir::new().unwrap();
    let home_d = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_EXPORT_CHUNK_DELAY_MS", "250");
    let client_c = v1_client(&home_c);
    let client_d = v1_client(&home_d);
    let pid_a = client_a.ensure_ready().await.unwrap().daemon_pid;
    let pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    let pid_c = client_c.ensure_ready().await.unwrap().daemon_pid;
    let pid_d = client_d.ensure_ready().await.unwrap().daemon_pid;
    for pid in [pid_a, pid_b, pid_c, pid_d] {
        guard.track(pid);
    }
    for home in [&home_a, &home_b, &home_c, &home_d] {
        release_downloads(home);
    }

    let alpha_seed_task = submitted(client_a.request(pull(940)).await.unwrap());
    let bravo_seed_task = submitted(client_b.request(pull(941)).await.unwrap());
    let (source_a, source_b) = timeout(P28_MIXED_TOTAL_LIMIT, async {
        tokio::join!(
            client_a.watch(alpha_seed_task.clone(), None),
            client_b.watch(bravo_seed_task.clone(), None),
        )
    })
    .await
    .expect("mixed-load source preparation timed out");
    for result in [source_a.unwrap(), source_b.unwrap()] {
        assert!(matches!(
            result.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }
    let source_model = |client: &V1Client, selected: &TaskId| {
        Registry::open(&client.paths().home.join("registry-v2.db"))
            .unwrap()
            .task(selected)
            .unwrap()
            .model_id
            .unwrap()
    };
    let alpha_seed_model = source_model(&client_a, &alpha_seed_task);
    let bravo_seed_model = source_model(&client_b, &bravo_seed_task);

    let server_a = server_action(
        client_a
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_a = secret(
        client_a
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    for client in [&client_a, &client_c, &client_d] {
        login_result(
            client
                .request(login(
                    &server_b.connect_endpoints[0],
                    Some("node-b"),
                    &key_b,
                    Some(&server_b.tls_spki_sha256),
                ))
                .await
                .unwrap(),
        );
    }
    login_result(
        client_b
            .request(login(
                &server_a.connect_endpoints[0],
                Some("node-a"),
                &key_a,
                Some(&server_a.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );

    let remote = model_list(
        client_a
            .request(remote_models("node-b", None, 100))
            .await
            .unwrap(),
    );
    let remote_model_id = remote.items[0].model_id.clone().unwrap();
    let content_digest = remote.items[0].content_digest.clone().unwrap();
    let remote_request = |home: &TempDir, name: &str| {
        let storage = home.path().join(name);
        fs::create_dir_all(&storage).unwrap();
        RemotePullSubmitParams {
            remote: "node-b".to_owned(),
            remote_model_id: remote_model_id.clone(),
            content_digest: Some(content_digest.clone()),
            storage_root: CanonicalPath::new(storage.canonicalize().unwrap()).unwrap(),
            replace: false,
            background: true,
        }
    };

    let import_source = home_b.path().join("mixed-import-source");
    fs::create_dir_all(import_source.join("weights")).unwrap();
    fs::write(import_source.join(".modelship-model"), b"").unwrap();
    fs::write(import_source.join("config.json"), b"{}").unwrap();
    let import_payload = File::create(import_source.join("weights/model.bin")).unwrap();
    import_payload.set_len(8 * 1024 * 1024).unwrap();
    import_payload.sync_all().unwrap();

    let workload_started = Instant::now();
    let workload_deadline = workload_started + P28_MIXED_TOTAL_LIMIT;
    let daemon_pids = [pid_a, pid_b, pid_c, pid_d];
    let mut maximum_rss_kib = [0_u64; 4];
    let remote_a = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(remote_request(
                &home_a,
                "mixed-remote-a",
            )))
            .await
            .unwrap(),
    );
    let remote_c = submitted(
        client_c
            .request(IpcMethod::RemotePullSubmit(remote_request(
                &home_c,
                "mixed-remote-c",
            )))
            .await
            .unwrap(),
    );
    let remote_d = submitted(
        client_d
            .request(IpcMethod::RemotePullSubmit(remote_request(
                &home_d,
                "mixed-remote-d",
            )))
            .await
            .unwrap(),
    );
    let push_a = submitted(
        client_a
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: alpha_seed_model,
                remote: "node-b".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let push_b = submitted(
        client_b
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id: bravo_seed_model,
                remote: "node-a".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    let hub_pull = submitted(client_a.request(pull(942)).await.unwrap());
    let local_import = import_submitted(
        client_b
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(import_source.canonicalize().unwrap()).unwrap(),
                recursive: false,
                name: Some(local_model_name("p28-mixed-import").unwrap()),
                label: None,
                copy: true,
                storage_root: None,
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );

    let control_started = Instant::now();
    let (health, listed) = timeout(P28_MIXED_CONTROL_LIMIT, async {
        tokio::join!(
            client_a.request(IpcMethod::DaemonHealth(EmptyParams::default())),
            client_b.request(IpcMethod::ModelsList(ListRequest {
                query: None,
                state: ModelListState::All,
                source: None,
                limit: Some(100),
                cursor: None,
            })),
        )
    })
    .await
    .expect("mixed-load local control request exceeded its fixed response limit");
    assert!(matches!(health.unwrap(), IpcResult::Health(_)));
    assert!(matches!(listed.unwrap(), IpcResult::Document(_)));
    let control_elapsed = control_started.elapsed();
    assert!(control_elapsed <= P28_MIXED_CONTROL_LIMIT);
    sample_process_rss(&daemon_pids, &mut maximum_rss_kib);

    let observed = [
        (&client_a, remote_a.clone()),
        (&client_c, remote_c.clone()),
        (&client_d, remote_d.clone()),
        (&client_a, push_a.clone()),
        (&client_b, push_b.clone()),
        (&client_a, hub_pull.clone()),
        (&client_b, local_import.clone()),
    ];
    let progress_deadline = workload_started + P28_MIXED_PROGRESS_LIMIT;
    loop {
        let mut progressed = 0;
        for (client, selected) in &observed {
            let (_status, version) = task_status(
                client
                    .request(IpcMethod::TaskShow(target(selected)))
                    .await
                    .unwrap(),
            );
            progressed += usize::from(version > 0);
        }
        sample_process_rss(&daemon_pids, &mut maximum_rss_kib);
        assert!(
            Instant::now() <= progress_deadline,
            "mixed-load task did not advance within its fixed progress limit"
        );
        if progressed == observed.len() {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }

    let completion = async {
        tokio::join!(
            client_a.watch(remote_a, None),
            client_c.watch(remote_c, None),
            client_d.watch(remote_d, None),
            client_a.watch(push_a, None),
            client_b.watch(push_b, None),
            client_a.watch(hub_pull, None),
            client_b.watch(local_import, None),
        )
    };
    tokio::pin!(completion);
    let completed = loop {
        sample_process_rss(&daemon_pids, &mut maximum_rss_kib);
        let remaining = workload_deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "mixed remote/local load exceeded its fixed total limit"
        );
        tokio::select! {
            result = &mut completion => break result,
            () = sleep(remaining.min(Duration::from_millis(10))) => {}
        }
    };
    sample_process_rss(&daemon_pids, &mut maximum_rss_kib);
    let workload_elapsed = workload_started.elapsed();
    assert!(workload_elapsed <= P28_MIXED_TOTAL_LIMIT);
    for result in [
        completed.0.unwrap(),
        completed.1.unwrap(),
        completed.2.unwrap(),
        completed.3.unwrap(),
        completed.4.unwrap(),
        completed.5.unwrap(),
        completed.6.unwrap(),
    ] {
        assert!(matches!(
            result.last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
    }
    eprintln!(
        "P28 mixed-load actuals: control_ms={} total_ms={} max_rss_kib={maximum_rss_kib:?}",
        control_elapsed.as_millis(),
        workload_elapsed.as_millis(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p26_https_export_manifest_range_owner_release_and_expiry_match_contract() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let home_d = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    let client_d = v1_client(&home_d);
    for client in [&client_a, &client_b, &client_d] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }

    release_downloads(&home_b);
    let source_task_id = submitted(client_b.request(pull(802)).await.unwrap());
    assert!(matches!(
        client_b.watch(source_task_id, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let login_a = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let login_d = login_result(
        client_d
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let token_a = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", login_a.session_id)),
    )
    .unwrap();
    let token_d = fs::read_to_string(
        home_d
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", login_d.session_id)),
    )
    .unwrap();
    let certificate = managed_tls_certificate(&home_b);
    let remote = model_list(
        client_a
            .request(remote_models("gpu-b", None, 2))
            .await
            .unwrap(),
    );
    let remote_model = &remote.items[0];
    let model_id = remote_model.model_id.clone().unwrap();
    let content_digest = remote_model.content_digest.clone().unwrap();
    let create_body = serde_json::to_vec(&json!({
        "idempotency_key": "p26-raw-export-ready",
        "model_id": model_id,
        "expected_content_digest": content_digest,
    }))
    .unwrap();

    let created = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        "/api/v1/exports",
        Some(&token_a),
        &[],
        create_body.clone(),
    )
    .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let created: serde_json::Value = serde_json::from_slice(created.body()).unwrap();
    assert_eq!(created["state"], "preparing");
    let export_id = created["export_id"].as_str().unwrap().to_owned();
    let export_path = format!("/api/v1/exports/{export_id}");
    let deadline = Instant::now() + WAIT;
    let ready = loop {
        let response = https_request(
            server_b.port,
            &certificate,
            Method::GET,
            &export_path,
            Some(&token_a),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let status: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
        if status["state"] == "ready" {
            break status;
        }
        assert_eq!(status["state"], "preparing");
        assert!(Instant::now() < deadline, "export did not become ready");
        sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(ready["content_digest"], content_digest.as_str());

    let replayed = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        "/api/v1/exports",
        Some(&token_a),
        &[],
        create_body,
    )
    .await;
    assert_eq!(replayed.status(), StatusCode::OK);
    let replayed: serde_json::Value = serde_json::from_slice(replayed.body()).unwrap();
    assert_eq!(replayed["export_id"], export_id);
    assert_eq!(replayed["state"], "ready");

    let manifest = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &format!("{export_path}/manifest"),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(manifest.status(), StatusCode::OK);
    assert!(manifest.body().len() <= 256 * 1024);
    let manifest: serde_json::Value = serde_json::from_slice(manifest.body()).unwrap();
    assert_eq!(manifest["final_page"], true);
    let files = manifest["items"].as_array().unwrap();
    let weights = files
        .iter()
        .find(|item| item["relative_path"] == "weights.bin")
        .unwrap();
    let file_index = weights["file_index"].as_u64().unwrap();
    let file_size = weights["size_bytes"].as_u64().unwrap();
    let file_sha256 = weights["sha256"].as_str().unwrap();
    let file_path = format!("{export_path}/files/{file_index}");
    let full = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &file_path,
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(full.body().as_ref(), b"verified fixture weights");
    assert_eq!(u64::try_from(full.body().len()).unwrap(), file_size);
    assert_eq!(
        full.headers().get(header::CONTENT_TYPE).unwrap(),
        HeaderValue::from_static("application/octet-stream")
    );
    let etag = format!("\"sha256:{file_sha256}\"");
    assert_eq!(full.headers().get(header::ETAG).unwrap(), etag.as_str());
    assert!(full.headers().get(header::CONTENT_RANGE).is_none());

    let offset = 9_u64;
    let range_value = format!("bytes={offset}-");
    let partial = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &file_path,
        Some(&token_a),
        &[("range", &range_value), ("if-range", &etag)],
        Vec::new(),
    )
    .await;
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(partial.body().as_ref(), b"fixture weights");
    assert_eq!(partial.headers().get(header::ETAG).unwrap(), etag.as_str());
    assert_eq!(
        partial.headers().get(header::CONTENT_RANGE).unwrap(),
        format!("bytes {offset}-{}/{file_size}", file_size - 1).as_str()
    );

    let invalid_range = format!("bytes={file_size}-");
    let unsatisfied = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &file_path,
        Some(&token_a),
        &[("range", &invalid_range), ("if-range", &etag)],
        Vec::new(),
    )
    .await;
    assert_eq!(unsatisfied.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    let unsatisfied: serde_json::Value = serde_json::from_slice(unsatisfied.body()).unwrap();
    assert_eq!(
        unsatisfied["error"]["code"],
        ErrorCode::TransferRangeNotSatisfiable.as_str()
    );

    let wrong_owner = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &export_path,
        Some(&token_d),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(wrong_owner.status(), StatusCode::FORBIDDEN);
    let wrong_owner: serde_json::Value = serde_json::from_slice(wrong_owner.body()).unwrap();
    assert_eq!(
        wrong_owner["error"]["code"],
        ErrorCode::SessionOwnershipRequired.as_str()
    );

    for _ in 0..2 {
        let released = https_request(
            server_b.port,
            &certificate,
            Method::DELETE,
            &export_path,
            Some(&token_a),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(released.status(), StatusCode::OK);
        let released: serde_json::Value = serde_json::from_slice(released.body()).unwrap();
        assert_eq!(released["state"], "released");
    }

    let expired_body = serde_json::to_vec(&json!({
        "idempotency_key": "p26-raw-export-expired",
        "model_id": model_id,
        "expected_content_digest": content_digest,
    }))
    .unwrap();
    let expired = https_request(
        server_b.port,
        &certificate,
        Method::POST,
        "/api/v1/exports",
        Some(&token_a),
        &[],
        expired_body,
    )
    .await;
    assert_eq!(expired.status(), StatusCode::ACCEPTED);
    let expired: serde_json::Value = serde_json::from_slice(expired.body()).unwrap();
    let expired_id = expired["export_id"].as_str().unwrap();
    let expired_id = expired_id
        .parse::<modelship_core::v1::domain::ExportId>()
        .unwrap();
    let mut registry = Registry::open(&client_b.paths().home.join("registry-v2.db")).unwrap();
    let token_digest = hex_string(&Sha256::digest(token_a.as_bytes()));
    let now = OffsetDateTime::now_utc().format(&Rfc3339).unwrap();
    let ServerSessionAuthorization::Authorized(session) = registry
        .authorize_server_session(&token_digest, &now)
        .unwrap()
    else {
        panic!("expected active server session");
    };
    registry
        .renew_export_lease(
            &expired_id,
            &session.client_node_id,
            "1970-01-01T00:00:00Z",
            &now,
        )
        .unwrap();
    drop(registry);
    let gone = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &format!("/api/v1/exports/{expired_id}"),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(gone.status(), StatusCode::GONE);
    let gone: serde_json::Value = serde_json::from_slice(gone.body()).unwrap();
    assert_eq!(gone["error"]["code"], ErrorCode::TransferExpired.as_str());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p26_external_export_cleanup_expiry_failure_and_restart_are_recoverable() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    let mut pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);

    let source = home_b.path().join("external-export-source");
    fs::create_dir_all(source.join("weights")).unwrap();
    fs::write(source.join(".modelship-model"), b"").unwrap();
    fs::write(source.join("config.json"), b"{}").unwrap();
    fs::write(source.join("weights/model.bin"), b"external weights").unwrap();
    let import_task_id = import_submitted(
        client_b
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source.canonicalize().unwrap()).unwrap(),
                recursive: false,
                name: Some(local_model_name("external-export").unwrap()),
                label: None,
                copy: false,
                storage_root: None,
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client_b.watch(import_task_id, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let login_a = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let token_a = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", login_a.session_id)),
    )
    .unwrap();
    let certificate = managed_tls_certificate(&home_b);
    let remote = model_list(
        client_a
            .request(remote_models("gpu-b", None, 2))
            .await
            .unwrap(),
    );
    assert_eq!(remote.items.len(), 1);
    let model_id = remote.items[0].model_id.as_ref().unwrap().to_string();
    let content_digest = remote.items[0].content_digest.as_ref().unwrap().to_string();
    let owner = Registry::open(&client_a.paths().home.join("registry-v2.db"))
        .unwrap()
        .remote_identity()
        .unwrap()
        .unwrap()
        .node_id;
    let registry_path = client_b.paths().home.join("registry-v2.db");

    let released_id = create_ready_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "external-release-cleanup",
    )
    .await;
    let released_id = released_id.parse().unwrap();
    let registry = Registry::open(&registry_path).unwrap();
    let released_export = registry
        .export_for_owner(&released_id, &owner)
        .unwrap()
        .unwrap();
    let released_staging = released_export
        .staging_root
        .as_ref()
        .unwrap()
        .as_path()
        .join(".modelship-staging-v1")
        .join(released_export.staging_key.as_deref().unwrap());
    assert!(released_staging.join("export").is_dir());
    assert!(registry.export_staging_reserved_bytes().unwrap() > 0);
    drop(registry);
    let released = https_request(
        server_b.port,
        &certificate,
        Method::DELETE,
        &format!("/api/v1/exports/{released_id}"),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(released.status(), StatusCode::OK);
    assert!(!released_staging.exists());
    let registry = Registry::open(&registry_path).unwrap();
    let released_export = registry
        .export_for_owner(&released_id, &owner)
        .unwrap()
        .unwrap();
    assert!(released_export.staging_root.is_none());
    assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
    drop(registry);

    let expired_id = create_ready_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "external-expiry-cleanup",
    )
    .await;
    let expired_id = expired_id.parse().unwrap();
    Registry::open(&registry_path)
        .unwrap()
        .renew_export_lease(
            &expired_id,
            &owner,
            "1970-01-01T00:00:00Z",
            "1970-01-01T00:00:00Z",
        )
        .unwrap();
    let gone = https_request(
        server_b.port,
        &certificate,
        Method::GET,
        &format!("/api/v1/exports/{expired_id}"),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(gone.status(), StatusCode::GONE);
    let deadline = Instant::now() + WAIT;
    loop {
        let registry = Registry::open(&registry_path).unwrap();
        let export = registry
            .export_for_owner(&expired_id, &owner)
            .unwrap()
            .unwrap();
        if export.state == modelship_core::v1::registry::ExportState::Released
            && export.staging_root.is_none()
        {
            assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expired export was not reclaimed"
        );
        sleep(Duration::from_millis(10)).await;
    }

    let conflict_id = create_ready_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "external-cleanup-conflict",
    )
    .await;
    let conflict_id = conflict_id.parse().unwrap();
    let registry = Registry::open(&registry_path).unwrap();
    let conflict_export = registry
        .export_for_owner(&conflict_id, &owner)
        .unwrap()
        .unwrap();
    let staging_parent = conflict_export
        .staging_root
        .as_ref()
        .unwrap()
        .as_path()
        .join(".modelship-staging-v1");
    let staging_key = conflict_export.staging_key.as_deref().unwrap();
    let staging_operation = staging_parent.join(staging_key);
    let saved_operation = staging_parent.join(format!("{staging_key}.saved"));
    drop(registry);
    fs::rename(&staging_operation, &saved_operation).unwrap();
    fs::write(outside.path().join("keep"), b"keep").unwrap();
    std::os::unix::fs::symlink(outside.path(), &staging_operation).unwrap();
    let conflict = https_request(
        server_b.port,
        &certificate,
        Method::DELETE,
        &format!("/api/v1/exports/{conflict_id}"),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let conflict: serde_json::Value = serde_json::from_slice(conflict.body()).unwrap();
    assert_eq!(conflict["error"]["code"], ErrorCode::StateConflict.as_str());
    assert_eq!(fs::read(outside.path().join("keep")).unwrap(), b"keep");
    let registry = Registry::open(&registry_path).unwrap();
    let pending = registry
        .export_for_owner(&conflict_id, &owner)
        .unwrap()
        .unwrap();
    assert_eq!(
        pending.state,
        modelship_core::v1::registry::ExportState::Released
    );
    assert!(pending.staging_root.is_some());
    assert!(registry.export_staging_reserved_bytes().unwrap() > 0);
    drop(registry);
    fs::remove_file(&staging_operation).unwrap();
    fs::rename(&saved_operation, &staging_operation).unwrap();
    let recovered = https_request(
        server_b.port,
        &certificate,
        Method::DELETE,
        &format!("/api/v1/exports/{conflict_id}"),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(recovered.status(), StatusCode::OK);
    assert_eq!(
        Registry::open(&registry_path)
            .unwrap()
            .export_staging_reserved_bytes()
            .unwrap(),
        0
    );

    let restart_id = create_ready_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "external-restart-cleanup",
    )
    .await;
    let restart_id = restart_id.parse().unwrap();
    kill(Pid::from_raw(pid_b.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid_b).await;
    let mut registry = Registry::open(&registry_path).unwrap();
    let released = registry
        .release_export(
            &restart_id,
            &owner,
            &OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
        )
        .unwrap();
    assert!(released.staging_root.is_some());
    assert!(registry.export_staging_reserved_bytes().unwrap() > 0);
    drop(registry);
    pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_b);
    wait_for_server_state(&client_b, ServerRuntimeState::Running).await;
    let deadline = Instant::now() + WAIT;
    loop {
        let registry = Registry::open(&registry_path).unwrap();
        let export = registry
            .export_for_owner(&restart_id, &owner)
            .unwrap()
            .unwrap();
        if export.staging_root.is_none() {
            assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restart did not finish pending export cleanup"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[allow(clippy::too_many_lines)]
async fn p26_queued_and_long_export_preparations_cancel_without_leaking_staging() {
    const LARGE_FILE_BYTES: u64 = 32 * 1024 * 1024;

    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b =
        v1_client(&home_b).with_daemon_environment("MODELSHIP_V1_TEST_EXPORT_CHUNK_DELAY_MS", "50");
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);

    let source = home_b.path().join("slow-export-source");
    fs::create_dir_all(source.join("weights")).unwrap();
    fs::write(source.join(".modelship-model"), b"").unwrap();
    fs::write(source.join("config.json"), b"{}").unwrap();
    let large = File::create(source.join("weights/model.bin")).unwrap();
    large.set_len(LARGE_FILE_BYTES).unwrap();
    large.sync_all().unwrap();
    let import_task_id = import_submitted(
        client_b
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source.canonicalize().unwrap()).unwrap(),
                recursive: false,
                name: Some(local_model_name("slow-export").unwrap()),
                label: None,
                copy: false,
                storage_root: None,
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client_b.watch(import_task_id, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let login_a = login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let token_a = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", login_a.session_id)),
    )
    .unwrap();
    let certificate = managed_tls_certificate(&home_b);
    let remote = model_list(
        client_a
            .request(remote_models("gpu-b", None, 2))
            .await
            .unwrap(),
    );
    let model_id = remote.items[0].model_id.as_ref().unwrap().to_string();
    let content_digest = remote.items[0].content_digest.as_ref().unwrap().to_string();
    let owner = Registry::open(&client_a.paths().home.join("registry-v2.db"))
        .unwrap()
        .remote_identity()
        .unwrap()
        .unwrap()
        .node_id;
    let registry_path = client_b.paths().home.join("registry-v2.db");

    let first_id = create_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "slow-export-first",
    )
    .await;
    let second_id = create_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "slow-export-second",
    )
    .await;
    let queued_id = create_export(
        server_b.port,
        &certificate,
        &token_a,
        &model_id,
        Some(&content_digest),
        "slow-export-queued",
    )
    .await;
    let first_id = first_id.parse().unwrap();
    let second_id = second_id.parse().unwrap();
    let queued_id = queued_id.parse().unwrap();

    let deadline = Instant::now() + WAIT;
    loop {
        let registry = Registry::open(&registry_path).unwrap();
        let first = registry
            .export_for_owner(&first_id, &owner)
            .unwrap()
            .unwrap();
        let second = registry
            .export_for_owner(&second_id, &owner)
            .unwrap()
            .unwrap();
        let queued = registry
            .export_for_owner(&queued_id, &owner)
            .unwrap()
            .unwrap();
        let staging_path = |export: &modelship_core::v1::registry::ExportRecord| {
            export
                .staging_root
                .as_ref()
                .unwrap()
                .as_path()
                .join(".modelship-staging-v1")
                .join(export.staging_key.as_deref().unwrap())
                .join("export")
        };
        if staging_path(&first).is_dir()
            && staging_path(&second).is_dir()
            && !staging_path(&queued).exists()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "two export workers did not fill the preparation slots"
        );
        sleep(Duration::from_millis(10)).await;
    }

    let release =
        |export_id: &modelship_core::v1::domain::ExportId| format!("/api/v1/exports/{export_id}");
    let started = Instant::now();
    let queued = https_request(
        server_b.port,
        &certificate,
        Method::DELETE,
        &release(&queued_id),
        Some(&token_a),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(queued.status(), StatusCode::OK);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "queued export cancellation waited for a worker slot"
    );

    for export_id in [&first_id, &second_id] {
        let started = Instant::now();
        let released = https_request(
            server_b.port,
            &certificate,
            Method::DELETE,
            &release(export_id),
            Some(&token_a),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(released.status(), StatusCode::OK);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "active export preparation did not observe cancellation"
        );
    }
    let registry = Registry::open(&registry_path).unwrap();
    assert!(registry.preparing_exports().unwrap().is_empty());
    assert_eq!(registry.export_staging_reserved_bytes().unwrap(), 0);
    for export_id in [&first_id, &second_id, &queued_id] {
        let export = registry
            .export_for_owner(export_id, &owner)
            .unwrap()
            .unwrap();
        assert_eq!(
            export.state,
            modelship_core::v1::registry::ExportState::Released
        );
        assert!(export.staging_root.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[allow(clippy::too_many_lines)]
async fn p26_active_streams_revoke_rotate_stop_retry_fresh_and_restart_without_false_ready() {
    const LARGE_FILE_BYTES: u64 = 64 * 1024 * 1024;

    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    let mut pid_a = client_a.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_a);
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);

    let source = home_b.path().join("large-external");
    fs::create_dir_all(source.join("weights")).unwrap();
    fs::write(source.join(".modelship-model"), b"").unwrap();
    fs::write(source.join("config.json"), b"{}").unwrap();
    let large = File::create(source.join("weights/model.bin")).unwrap();
    large.set_len(LARGE_FILE_BYTES).unwrap();
    large.sync_all().unwrap();
    let import_task_id = import_submitted(
        client_b
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source.canonicalize().unwrap()).unwrap(),
                recursive: false,
                name: Some(local_model_name("large-remote").unwrap()),
                label: None,
                copy: false,
                storage_root: None,
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client_b.watch(import_task_id, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                Some("gpu-b"),
                &key_b,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let remote = model_list(
        client_a
            .request(remote_models("gpu-b", None, 2))
            .await
            .unwrap(),
    );
    assert_eq!(remote.items.len(), 1);
    let remote_model_id = remote.items[0].model_id.clone().unwrap();
    let content_digest = remote.items[0].content_digest.clone().unwrap();
    let request_for = |name: &str| {
        let storage = home_a.path().join(name);
        fs::create_dir_all(&storage).unwrap();
        RemotePullSubmitParams {
            remote: "gpu-b".to_owned(),
            remote_model_id: remote_model_id.clone(),
            content_digest: Some(content_digest.clone()),
            storage_root: CanonicalPath::new(storage.canonicalize().unwrap()).unwrap(),
            replace: false,
            background: true,
        }
    };

    let revoked_task_id = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(request_for("revoked")))
            .await
            .unwrap(),
    );
    let revoked_progress = wait_for_download_progress(&client_a, &revoked_task_id).await;
    let revoked = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: Some("gpu-b".to_owned()),
                all: false,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        revoked.items[0].server_revocation,
        ServerRevocationState::Revoked
    );
    let revoked_terminal = wait_for_terminal_task(&client_a, &revoked_task_id).await;
    assert_ne!(revoked_terminal.status, TaskStatus::Completed);
    assert!(revoked_terminal.model_id.is_some());
    assert!(revoked_progress.progress.bytes_completed > 0);
    assert!(!revoked_terminal.target_path.unwrap().as_path().exists());

    login_result(
        client_a
            .request(login("gpu-b", None, &key_b, None))
            .await
            .unwrap(),
    );
    let resumed_task_id = submitted(
        client_a
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: revoked_task_id.clone(),
                fresh: false,
                background: true,
            }))
            .await
            .unwrap(),
    );
    let resumed_documents = client_a.watch(resumed_task_id.clone(), None).await.unwrap();
    assert!(
        matches!(
            resumed_documents.last(),
            Some(OutputDocument::TaskCompleted(_))
        ),
        "ordinary retry did not complete: {resumed_documents:#?}"
    );
    let registry_path = client_a.paths().home.join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    let TaskInput::ModelshipPull(revoked_details) = registry.task_input(&revoked_task_id).unwrap()
    else {
        panic!("expected ModelShip pull input");
    };
    let TaskInput::ModelshipPull(resumed_details) = registry.task_input(&resumed_task_id).unwrap()
    else {
        panic!("expected ModelShip pull retry input");
    };
    assert_eq!(resumed_details.staging_key, revoked_details.staging_key);
    assert!(
        registry
            .task_events(&resumed_task_id, None)
            .unwrap()
            .iter()
            .any(|event| event.event_type == "remote_download_reconciled")
    );
    drop(registry);

    let rotated_task_id = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(request_for("rotated")))
            .await
            .unwrap(),
    );
    wait_for_download_progress(&client_a, &rotated_task_id).await;
    client_b
        .request(IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
            bootstrap_key: None,
        }))
        .await
        .unwrap();
    let rotated_terminal = wait_for_terminal_task(&client_a, &rotated_task_id).await;
    assert_ne!(rotated_terminal.status, TaskStatus::Completed);
    assert!(
        rotated_terminal.retryable,
        "key rotation produced a non-retryable task: {rotated_terminal:#?}"
    );
    assert!(!rotated_terminal.target_path.unwrap().as_path().exists());
    let next_key_b = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login("gpu-b", None, &next_key_b, None))
            .await
            .unwrap(),
    );
    let fresh_task_id = submitted(
        client_a
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: rotated_task_id.clone(),
                fresh: true,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client_a
            .watch(fresh_task_id.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry = Registry::open(&registry_path).unwrap();
    let TaskInput::ModelshipPull(rotated_details) = registry.task_input(&rotated_task_id).unwrap()
    else {
        panic!("expected ModelShip pull input");
    };
    let TaskInput::ModelshipPull(fresh_details) = registry.task_input(&fresh_task_id).unwrap()
    else {
        panic!("expected fresh ModelShip pull input");
    };
    assert_ne!(fresh_details.staging_key, rotated_details.staging_key);
    drop(registry);

    let stopped_task_id = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(request_for("stopped")))
            .await
            .unwrap(),
    );
    wait_for_download_progress(&client_a, &stopped_task_id).await;
    client_b
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let stopped_terminal = wait_for_terminal_task(&client_a, &stopped_task_id).await;
    assert_ne!(stopped_terminal.status, TaskStatus::Completed);
    assert!(
        stopped_terminal.retryable,
        "server stop produced a non-retryable task: {stopped_terminal:#?}"
    );
    assert!(!stopped_terminal.target_path.unwrap().as_path().exists());
    client_b
        .request(server_start(None, None, false))
        .await
        .unwrap();
    let stopped_retry_id = submitted(
        client_a
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: stopped_task_id,
                fresh: false,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client_a.watch(stopped_retry_id, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let restarted_task_id = submitted(
        client_a
            .request(IpcMethod::RemotePullSubmit(request_for("restarted")))
            .await
            .unwrap(),
    );
    wait_for_download_progress(&client_a, &restarted_task_id).await;
    kill(Pid::from_raw(pid_a.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(pid_a).await;
    pid_a = client_a.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_a);
    let restarted_terminal = wait_for_terminal_task(&client_a, &restarted_task_id).await;
    assert_eq!(restarted_terminal.status, TaskStatus::Completed);
    let registry = Registry::open(&registry_path).unwrap();
    assert!(
        registry
            .task_events(&restarted_task_id, None)
            .unwrap()
            .iter()
            .any(|event| event.event_type == "task_recovered")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p25_auth_rate_limit_combines_challenge_and_session_attempts_per_ip() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }
    let server_b = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let wrong_key = format!(
        "msk_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([0_u8; 32])
    );
    for _ in 0..5 {
        assert_eq!(
            client_a
                .request(login(
                    &server_b.connect_endpoints[0],
                    None,
                    &wrong_key,
                    Some(&server_b.tls_spki_sha256),
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::AuthInvalid
        );
    }
    assert_eq!(
        client_a
            .request(login(
                &server_b.connect_endpoints[0],
                None,
                &wrong_key,
                Some(&server_b.tls_spki_sha256),
            ))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::RateLimited
    );
}

#[tokio::test]
async fn v7_daemon_rejects_v6_and_future_clients_oversized_and_truncated_frames() {
    let home = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client = v1_client(&home);
    let pid = client.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid);

    for protocol_version in [IPC_PROTOCOL_VERSION - 1, IPC_PROTOCOL_VERSION + 1] {
        let mut request = IpcRequest::new(IpcMethod::DaemonHealth(EmptyParams::default()));
        request.protocol_version = protocol_version;
        let expected_id = request.request_id.clone();
        let mut stream = UnixStream::connect(&client.paths().socket).await.unwrap();
        write_json_frame(&mut stream, &request).await.unwrap();
        let response = read_json_frame::<_, IpcResponse>(&mut BufReader::new(stream))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.protocol_version, IPC_PROTOCOL_VERSION);
        assert_eq!(response.request_id, expected_id);
        let IpcResponseBody::Error { error } = response.body else {
            panic!("protocol {protocol_version} mismatch was accepted");
        };
        assert_eq!(error.code, ErrorCode::ProtocolVersionMismatch);
    }

    let stream = UnixStream::connect(&client.paths().socket).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();
    let oversized = vec![b'x'; MAX_FRAME_LENGTH + 1];
    let _ = writer.write_all(&oversized).await;
    let _ = writer.write_all(b"\n").await;
    let response = read_json_frame::<_, IpcResponse>(&mut BufReader::new(&mut reader))
        .await
        .unwrap()
        .unwrap();
    let IpcResponseBody::Error { error } = response.body else {
        panic!("oversized frame was accepted");
    };
    assert_eq!(error.code, ErrorCode::IpcFrameTooLarge);

    let stream = UnixStream::connect(&client.paths().socket).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();
    writer.write_all(b"{\"protocol_version\":1").await.unwrap();
    writer.shutdown().await.unwrap();
    let response = read_json_frame::<_, IpcResponse>(&mut BufReader::new(&mut reader))
        .await
        .unwrap()
        .unwrap();
    let IpcResponseBody::Error { error } = response.body else {
        panic!("truncated frame was accepted");
    };
    assert_eq!(error.code, ErrorCode::IpcProtocolError);
}

#[test]
fn v1_cli_client_has_no_sqlite_or_registry_access() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../modelship-cli");
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let client = fs::read_to_string(root.join("src/v1/client.rs")).unwrap();
    assert!(!manifest.contains("rusqlite"));
    assert!(!client.contains("rusqlite"));
    assert!(!client.contains("v1::registry"));
}

fn configured_sources(result: IpcResult) -> Vec<String> {
    let IpcResult::Document(document) = result else {
        panic!("expected config document")
    };
    let OutputDocument::Config(envelope) = *document else {
        panic!("expected config output")
    };
    assert_eq!(serde_json::to_value(envelope.schema_version).unwrap(), "3");
    envelope.data.sources
}

fn sources_update(sources: &[&str]) -> IpcMethod {
    IpcMethod::ConfigApply(ConfigUpdate {
        sources: Some(sources.iter().map(|source| (*source).to_owned()).collect()),
        ..ConfigUpdate::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p32_login_config_alias_logout_and_concurrent_updates() {
    let guard = ProcessGuard::default();
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }
    let server = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let params = login(
        &server.connect_endpoints[0],
        Some("gpu-b"),
        &key,
        Some(&server.tls_spki_sha256),
    );
    let before = ConfigStore::from_home(home_a.path().to_path_buf())
        .load()
        .unwrap();
    let mut bad = params.clone();
    let IpcMethod::AuthLogin(ref mut auth) = bad else {
        unreachable!()
    };
    auth.bootstrap_key = "msk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_owned();
    assert!(client_a.request(bad).await.is_err());
    assert_eq!(
        ConfigStore::from_home(home_a.path().to_path_buf())
            .load()
            .unwrap(),
        before
    );
    // The session may commit before a source write fails. A repeated login repairs it.
    let config_lock = home_a.path().join("config.lock");
    fs::create_dir(&config_lock).unwrap();
    assert_eq!(
        client_a.request(params.clone()).await.unwrap_err().code(),
        ErrorCode::ConfigInvalid
    );
    assert_eq!(
        ConfigStore::from_home(home_a.path().to_path_buf())
            .load()
            .unwrap(),
        before
    );
    let registry = Registry::open(&home_a.path().join("registry-v2.db")).unwrap();
    let peer = &registry.remote_peers().unwrap()[0].0;
    assert_eq!(
        registry
            .client_sessions_for_peer(&peer.node_id)
            .unwrap()
            .len(),
        1
    );
    drop(registry);
    fs::remove_dir(&config_lock).unwrap();
    let first = login_result(client_a.request(params.clone()).await.unwrap());
    let node = first.peer.node_id.to_string();
    let expected = vec![
        "modelscope".to_owned(),
        "huggingface".to_owned(),
        node.clone(),
    ];
    assert_eq!(
        configured_sources(
            client_a
                .request(IpcMethod::ConfigApply(ConfigUpdate::default()))
                .await
                .unwrap()
        ),
        expected
    );
    assert!(!login_result(client_a.request(params.clone()).await.unwrap()).created);
    assert_eq!(
        ConfigStore::from_home(home_a.path().to_path_buf())
            .load()
            .unwrap()
            .sources,
        expected
    );
    assert_eq!(
        configured_sources(
            client_a
                .request(sources_update(&["gpu-b", "huggingface"]))
                .await
                .unwrap()
        ),
        vec![node.clone(), "huggingface".to_owned()]
    );
    let stored = fs::read(home_a.path().join("config.yaml")).unwrap();
    assert_eq!(
        client_a
            .request(sources_update(&["gpu-b", &node]))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidSource
    );
    assert_eq!(fs::read(home_a.path().join("config.yaml")).unwrap(), stored);
    assert_eq!(
        client_a
            .request(sources_update(&["unknown-peer"]))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::RemoteNotFound
    );
    client_a
        .request(IpcMethod::PeerAlias(PeerAliasParams {
            remote: "gpu-b".to_owned(),
            alias: Some("gpu-renamed".to_owned()),
        }))
        .await
        .unwrap();
    assert_eq!(
        configured_sources(
            client_a
                .request(sources_update(&["gpu-renamed", "modelscope"]))
                .await
                .unwrap()
        ),
        vec![node.clone(), "modelscope".to_owned()]
    );
    // Exclusion survives config reads and a daemon restart; explicit login opts in again.
    client_a
        .request(sources_update(&["huggingface"]))
        .await
        .unwrap();
    shutdown_v1_daemon(Some(home_a.path().to_path_buf()))
        .await
        .unwrap();
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    assert_eq!(
        configured_sources(
            client_a
                .request(IpcMethod::ConfigApply(ConfigUpdate::default()))
                .await
                .unwrap()
        ),
        vec!["huggingface"]
    );
    let relogin = login(
        &server.connect_endpoints[0],
        None,
        &key,
        Some(&server.tls_spki_sha256),
    );
    assert!(!login_result(client_a.request(relogin.clone()).await.unwrap()).created);
    assert_eq!(
        configured_sources(
            client_a
                .request(IpcMethod::ConfigApply(ConfigUpdate::default()))
                .await
                .unwrap()
        ),
        vec!["huggingface".to_owned(), node.clone()]
    );
    let storage = CanonicalPath::new(home_a.path().join("alternate")).unwrap();
    let (configured, logged_in) = tokio::join!(
        client_a.request(IpcMethod::ConfigApply(ConfigUpdate {
            storage: Some(storage.clone()),
            pull_concurrency: Some(3),
            ..ConfigUpdate::default()
        })),
        client_a.request(relogin)
    );
    configured.unwrap();
    logged_in.unwrap();
    let saved = ConfigStore::from_home(home_a.path().to_path_buf())
        .load()
        .unwrap();
    assert_eq!(saved.storage, storage);
    assert_eq!(saved.pull_concurrency, 3);
    assert_eq!(saved.sources, vec!["huggingface".to_owned(), node.clone()]);
    client_a
        .request(sources_update(&["gpu-renamed"]))
        .await
        .unwrap();
    client_b
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    let logout = logout_result(
        client_a
            .request(IpcMethod::AuthLogout(AuthLogoutParams {
                remote: Some("gpu-renamed".to_owned()),
                all: false,
            }))
            .await
            .unwrap(),
    );
    assert_eq!(
        logout.items[0].server_revocation,
        ServerRevocationState::Pending
    );
    assert!(
        configured_sources(
            client_a
                .request(IpcMethod::ConfigApply(ConfigUpdate::default()))
                .await
                .unwrap()
        )
        .is_empty()
    );
    ConfigStore::from_home(home_a.path().to_path_buf())
        .update(&ConfigUpdate {
            sources: Some(vec![node.clone()]),
            ..ConfigUpdate::default()
        })
        .unwrap();
    assert!(
        configured_sources(
            client_a
                .request(IpcMethod::ConfigApply(ConfigUpdate::default()))
                .await
                .unwrap()
        )
        .is_empty()
    );
    assert_eq!(
        client_a
            .request(sources_update(&[&node]))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::AuthRequired
    );
    assert_eq!(
        client_a
            .request(IpcMethod::PullSubmit(PullRequest {
                model: "Acme/Missing".parse().unwrap(),
                storage_root: None,
                background: true,
                replace: false
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidSource
    );
    assert!(
        remote_list(
            client_a
                .request(IpcMethod::PeersList(PageParams {
                    cursor: None,
                    limit: 10
                }))
                .await
                .unwrap()
        )
        .items
        .iter()
        .any(|peer| peer.node_id.to_string() == node)
    );
    client_a
        .request(IpcMethod::AuthLogout(AuthLogoutParams {
            remote: None,
            all: true,
        }))
        .await
        .unwrap();
    assert_eq!(
        configured_sources(
            client_a
                .request(IpcMethod::ConfigApply(ConfigUpdate {
                    reset: Some(modelship_core::v1::config::ConfigReset::Sources),
                    ..ConfigUpdate::default()
                }))
                .await
                .unwrap()
        ),
        vec!["modelscope", "huggingface"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p32_default_pull_mixed_order_absence_revision_ambiguity_and_failures() {
    let guard = ProcessGuard::default();
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    for client in [&client_a, &client_b] {
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
    }
    release_downloads(&home_a);
    release_downloads(&home_b);
    let remote_task = submitted(client_b.request(pull(3301)).await.unwrap());
    client_b.watch(remote_task, None).await.unwrap();
    let server = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    login_result(
        client_a
            .request(login(
                &server.connect_endpoints[0],
                Some("gpu-b"),
                &key,
                Some(&server.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    client_a
        .request(sources_update(&["gpu-b", "huggingface"]))
        .await
        .unwrap();
    let bare = |model: &str| {
        IpcMethod::PullSubmit(PullRequest {
            model: model.parse().unwrap(),
            storage_root: None,
            background: true,
            replace: false,
        })
    };
    client_a
        .request(sources_update(&["huggingface", "gpu-b"]))
        .await
        .unwrap();
    let fixture_path = home_a.path().join("fixture.json");
    let mut fixture: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture_path).unwrap()).unwrap();
    fixture["huggingface"]["resolve_error"] =
        json!({"code":"MODEL_NOT_FOUND","message":"missing in Hub","retryable":false});
    fs::write(&fixture_path, serde_json::to_vec(&fixture).unwrap()).unwrap();
    let fallback = submitted(client_a.request(bare("Acme/P3Fixture3301")).await.unwrap());
    client_a.watch(fallback.clone(), None).await.unwrap();
    assert!(matches!(
        Registry::open(&home_a.path().join("registry-v2.db"))
            .unwrap()
            .task_input(&fallback)
            .unwrap(),
        TaskInput::ModelshipPull(_)
    ));
    fixture["huggingface"]["resolve_error"]["code"] = json!("AUTH_REQUIRED");
    fs::write(&fixture_path, serde_json::to_vec(&fixture).unwrap()).unwrap();
    assert_eq!(
        client_a
            .request(bare("Acme/P3Fixture3301"))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::AuthRequired
    );
    fixture["huggingface"]
        .as_object_mut()
        .unwrap()
        .remove("resolve_error");
    fs::write(&fixture_path, serde_json::to_vec(&fixture).unwrap()).unwrap();
    client_a
        .request(sources_update(&["gpu-b", "huggingface"]))
        .await
        .unwrap();
    let from_peer = submitted(client_a.request(bare("Acme/P3Fixture3301")).await.unwrap());
    client_a.watch(from_peer.clone(), None).await.unwrap();
    let peer_input = Registry::open(&home_a.path().join("registry-v2.db"))
        .unwrap()
        .task_input(&from_peer)
        .unwrap();
    assert!(matches!(peer_input, TaskInput::ModelshipPull(_)));
    // Peer absence permits a Hub; a revision miss also permits a Hub.
    for model in ["Acme/P3Fixture3302", "Acme/P3Fixture3301@other"] {
        let task = submitted(client_a.request(bare(model)).await.unwrap());
        client_a.watch(task.clone(), None).await.unwrap();
        assert!(matches!(
            Registry::open(&home_a.path().join("registry-v2.db"))
                .unwrap()
                .task_input(&task)
                .unwrap(),
            TaskInput::Pull { .. }
        ));
    }
    // An exact stored revision selects the peer, even after renaming its alias.
    client_a
        .request(IpcMethod::PeerAlias(PeerAliasParams {
            remote: "gpu-b".to_owned(),
            alias: Some("renamed".to_owned()),
        }))
        .await
        .unwrap();
    let task = submitted(
        client_a
            .request(bare("Acme/P3Fixture3301@fixture-commit"))
            .await
            .unwrap(),
    );
    client_a.watch(task.clone(), None).await.unwrap();
    assert!(matches!(
        Registry::open(&home_a.path().join("registry-v2.db"))
            .unwrap()
            .task_input(&task)
            .unwrap(),
        TaskInput::ModelshipPull(_)
    ));
    client_a
        .request(sources_update(&["huggingface", "renamed"]))
        .await
        .unwrap();
    let task = submitted(client_a.request(bare("Acme/P3Fixture3303")).await.unwrap());
    client_a.watch(task.clone(), None).await.unwrap();
    assert!(matches!(
        Registry::open(&home_a.path().join("registry-v2.db"))
            .unwrap()
            .task_input(&task)
            .unwrap(),
        TaskInput::Pull { .. }
    ));
    client_a
        .request(sources_update(&["renamed", "huggingface"]))
        .await
        .unwrap();
    // Two exportable registrations with the same name must stop resolution.
    let source = home_b.path().join("duplicate");
    fs::create_dir_all(&source).unwrap();
    fs::write(source.join("weights.bin"), "different snapshot").unwrap();
    let imported = client_b
        .request(IpcMethod::ImportSubmit(ImportRequest {
            source_path: CanonicalPath::new(source).unwrap(),
            label: None,
            name: Some(local_model_name("Acme/P3Fixture3301").unwrap()),
            copy: true,
            recursive: false,
            replace: false,
            background: true,
            storage_root: None,
        }))
        .await
        .unwrap();
    let IpcResult::Documents(documents) = imported else {
        panic!("expected import documents")
    };
    let import_id = documents
        .iter()
        .find_map(|doc| {
            if let OutputDocument::ImportSubmitted(envelope) = doc {
                envelope.data.items.first().map(|item| item.task_id.clone())
            } else {
                None
            }
        })
        .unwrap();
    client_b.watch(import_id, None).await.unwrap();
    assert_eq!(
        client_a
            .request(bare("Acme/P3Fixture3301"))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::TargetAmbiguous
    );
    client_b
        .request(IpcMethod::ServerKeyRotate(ServerKeyRotateParams {
            bootstrap_key: None,
        }))
        .await
        .unwrap();
    assert!(matches!(
        client_a
            .request(bare("Acme/Missing"))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::AuthRequired | ErrorCode::AuthRevoked
    ));
    // An explicit Hub ignores failing defaults.
    let task = submitted(client_a.request(pull(3304)).await.unwrap());
    client_a.watch(task, None).await.unwrap();
    client_b
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    assert_eq!(
        client_a
            .request(bare("Acme/Missing"))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::NetworkError
    );
}

struct ReceiveDeletePair {
    guard: ProcessGuard,
    _sender_home: TempDir,
    receiver_home: TempDir,
    receiver: V1Client,
    server: ServerStatusData,
    certificate: Vec<u8>,
    token: String,
}

impl ReceiveDeletePair {
    async fn new() -> Self {
        let guard = ProcessGuard::default();
        let (receiver_home, receiver, server, key) = identity_test_peer(&guard).await;
        let sender_home = TempDir::new().unwrap();
        let sender = v1_client(&sender_home);
        guard.track(sender.ensure_ready().await.unwrap().daemon_pid);
        let session = login_result(
            sender
                .request(login(
                    &server.connect_endpoints[0],
                    Some("receive-peer"),
                    &key,
                    Some(&server.tls_spki_sha256),
                ))
                .await
                .unwrap(),
        );
        let token = fs::read_to_string(
            sender_home
                .path()
                .join("remote/credentials")
                .join(format!("{}.access", session.session_id)),
        )
        .unwrap();
        let certificate = managed_tls_certificate(&receiver_home);
        Self {
            guard,
            _sender_home: sender_home,
            receiver_home,
            receiver,
            server,
            certificate,
            token,
        }
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> DirectTransfer {
        let transfer = create_direct_transfer(
            self.server.port,
            &self.certificate,
            self.token.trim(),
            name,
            vec![direct_transfer_file(0, "weights.bin", bytes)],
        )
        .await;
        let page = direct_manifest_page(&transfer, 0, true, vec![transfer.files[0].0.clone()]);
        assert_eq!(
            put_direct_manifest(
                self.server.port,
                &self.certificate,
                self.token.trim(),
                &transfer,
                &page
            )
            .await
            .status(),
            StatusCode::CREATED
        );
        assert_eq!(
            upload_direct_chunk(
                self.server.port,
                &self.certificate,
                self.token.trim(),
                &transfer.transfer_id,
                0,
                0,
                bytes
            )
            .await
            .status(),
            StatusCode::OK
        );
        transfer
    }

    fn record(&self, transfer: &DirectTransfer) -> TransferRecord {
        Registry::open(&self.receiver_home.path().join("registry-v2.db"))
            .unwrap()
            .transfer_for_operation(&transfer.operation_id)
            .unwrap()
            .unwrap()
    }

    async fn mutate(&self, transfer: &DirectTransfer, action: &str) -> HyperResponse<Bytes> {
        https_request(
            self.server.port,
            &self.certificate,
            Method::POST,
            &format!("/api/v1/transfers/{}/{action}", transfer.transfer_id),
            Some(self.token.trim()),
            &[],
            serde_json::to_vec(&json!({"fresh": false})).unwrap(),
        )
        .await
    }

    async fn preview(&self, task_id: &TaskId) -> TaskDeletePlanData {
        let IpcResult::Document(document) = self
            .receiver
            .request(IpcMethod::TaskDelete(TaskDeleteParams {
                task_id: task_id.clone(),
                dry_run: true,
                expected_state_version: None,
            }))
            .await
            .unwrap()
        else {
            panic!("expected deletion preview");
        };
        let OutputDocument::TaskDeletePlan(plan) = *document else {
            panic!("expected task deletion plan");
        };
        plan.data
    }

    async fn reupload_deleted(&mut self, transfer: &DirectTransfer) -> TaskId {
        let declaration = self.record(transfer);
        let pid = self.receiver.ensure_ready().await.unwrap().daemon_pid;
        kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL).unwrap();
        wait_for_process_exit(pid).await;
        self.guard
            .track(self.receiver.ensure_ready().await.unwrap().daemon_pid);
        self.server = wait_for_server_state(&self.receiver, ServerRuntimeState::Running).await;
        let response = https_request(
            self.server.port,
            &self.certificate,
            Method::POST,
            "/api/v1/transfers",
            Some(self.token.trim()),
            &[],
            serde_json::to_vec(&json!({
                "operation_id": transfer.operation_id,
                "idempotency_key": format!("direct-{}", transfer.operation_id),
                "name": declaration.display_name,
                "content_digest": transfer.content_digest,
                "total_files": transfer.files.len(),
                "total_size_bytes": declaration.total_size_bytes,
                "origin": null,
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            self.record(transfer).transfer_id.to_string(),
            transfer.transfer_id
        );
        assert_eq!(
            self.mutate(transfer, "reclaim").await.status(),
            StatusCode::OK
        );
        let pending = self.record(transfer);
        assert_eq!(
            pending.lifecycle_state,
            TransferLifecycleState::AwaitingManifest
        );
        assert_eq!(pending.manifest_pages_received, 0);
        let page = direct_manifest_page(transfer, 0, true, vec![transfer.files[0].0.clone()]);
        assert_eq!(
            put_direct_manifest(
                self.server.port,
                &self.certificate,
                self.token.trim(),
                transfer,
                &page
            )
            .await
            .status(),
            StatusCode::CREATED
        );
        let task_id = self.record(transfer).current_receive_task_id.unwrap();
        let registry = Registry::open(&self.receiver_home.path().join("registry-v2.db")).unwrap();
        let offsets = registry
            .transfer_offset_page(&pending.transfer_id, None, 256)
            .unwrap();
        assert_eq!(offsets.items[0].durable_offset, 0);
        drop(registry);
        assert_eq!(
            upload_direct_chunk(
                self.server.port,
                &self.certificate,
                self.token.trim(),
                &transfer.transfer_id,
                0,
                0,
                &transfer.files[0].1
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            self.mutate(transfer, "commit").await.status(),
            StatusCode::ACCEPTED
        );
        wait_for_transfer_state(
            self.server.port,
            &self.certificate,
            self.token.trim(),
            &transfer.transfer_id,
            "completed",
        )
        .await;
        task_id
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_receive_delete_reclaim_restart_and_receipt_protection_use_real_http() {
    let mut pair = ReceiveDeletePair::new().await;
    let transfer = pair
        .create("Receive-Delete-Original", b"receive-delete-payload")
        .await;
    let task_id = pair.record(&transfer).current_receive_task_id.unwrap();
    assert_eq!(
        pair.mutate(&transfer, "cancel").await.status(),
        StatusCode::OK
    );
    let plan = pair.preview(&task_id).await;
    assert!(plan.blocking_reasons.is_empty());
    for changed in [true, false] {
        let IpcResult::Document(document) = pair
            .receiver
            .request(IpcMethod::TaskDelete(TaskDeleteParams {
                task_id: task_id.clone(),
                dry_run: false,
                expected_state_version: Some(plan.state_version.try_into().unwrap()),
            }))
            .await
            .unwrap()
        else {
            panic!("expected deletion result");
        };
        let OutputDocument::TaskDeleted(deleted) = *document else {
            panic!("expected task deletion");
        };
        assert_eq!(deleted.data.changed, changed);
    }
    assert!(!plan.staging_path.unwrap().as_path().exists());
    let deleted = pair.record(&transfer);
    assert!(deleted.current_receive_task_id.is_none());
    assert_eq!(deleted.manifest_pages_received, 0);
    let next_task = pair.reupload_deleted(&transfer).await;
    assert_ne!(next_task, task_id);
    let completed = pair.record(&transfer);
    assert_eq!(completed.receipt_task_id, Some(next_task.clone()));
    let protected = pair.preview(&next_task).await;
    assert!(
        protected
            .blocking_reasons
            .contains(&TaskDeleteBlockingReason::StateNotTerminal)
    );
    assert!(
        protected
            .blocking_reasons
            .contains(&TaskDeleteBlockingReason::ModelReferenceConflict)
    );
    assert_eq!(
        pair.receiver
            .request(IpcMethod::TaskDelete(TaskDeleteParams {
                task_id: next_task,
                dry_run: false,
                expected_state_version: Some(protected.state_version.try_into().unwrap())
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::TaskNotDeletable
    );
    let registry = Registry::open(&pair.receiver_home.path().join("registry-v2.db")).unwrap();
    let model = registry
        .model(completed.receipt_model_id.as_ref().unwrap())
        .unwrap();
    assert_eq!(
        fs::read(model.final_path.as_path().join("weights.bin")).unwrap(),
        transfer.files[0].1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_receive_parent_with_active_reclaim_child_remains_protected() {
    let pair = ReceiveDeletePair::new().await;
    let transfer = pair
        .create("Receive-Delete-With-Child", b"receive-with-child")
        .await;
    let before = pair.record(&transfer);
    let parent = before.current_receive_task_id.unwrap();
    assert_eq!(
        pair.mutate(&transfer, "cancel").await.status(),
        StatusCode::OK
    );
    assert_eq!(
        pair.mutate(&transfer, "reclaim").await.status(),
        StatusCode::OK
    );
    let plan = pair.preview(&parent).await;
    assert!(
        plan.blocking_reasons
            .contains(&TaskDeleteBlockingReason::HasChildren)
    );
    assert_eq!(
        pair.receiver
            .request(IpcMethod::TaskDelete(TaskDeleteParams {
                task_id: parent.clone(),
                dry_run: false,
                expected_state_version: Some(plan.state_version.try_into().unwrap())
            }))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::TaskNotDeletable
    );
    let registry = Registry::open(&pair.receiver_home.path().join("registry-v2.db")).unwrap();
    let children = registry.task_children(&parent).unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].status, TaskStatus::Receiving);
    let snapshot = plan
        .staging_path
        .unwrap()
        .as_path()
        .join("modelship/snapshot/weights.bin");
    assert_eq!(fs::read(snapshot).unwrap(), transfer.files[0].1);
}

async fn assert_false_receive_digest_rejected(
    home: &TempDir,
    port: u16,
    certificate: &[u8],
    token: &str,
    split: bool,
    files: &[(RemoteManifestFile, Vec<u8>)],
) {
    let transfer = create_direct_transfer_with_digest(
        port,
        certificate,
        token,
        &format!("False-Digest-{split}"),
        files.to_vec(),
        Some("f".repeat(64).parse().unwrap()),
    )
    .await;
    let start = if split {
        let first = direct_manifest_page(&transfer, 0, false, vec![transfer.files[0].0.clone()]);
        assert_eq!(
            put_direct_manifest(port, certificate, token, &transfer, &first)
                .await
                .status(),
            StatusCode::CREATED
        );
        1
    } else {
        0
    };
    let page = direct_manifest_page(
        &transfer,
        u32::from(split),
        true,
        transfer.files[start..]
            .iter()
            .map(|(file, _)| file.clone())
            .collect(),
    );
    let response = put_direct_manifest(port, certificate, token, &transfer, &page).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let error: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
    assert_eq!(error["error"]["code"], "REMOTE_MANIFEST_INVALID");
    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    let stored = registry
        .transfer_for_operation(&transfer.operation_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.lifecycle_state,
        TransferLifecycleState::AwaitingManifest
    );
    assert!(stored.current_receive_task_id.is_none());
    assert!(stored.receipt_model_id.is_none());
    assert!(
        registry
            .local_managed_object(&stored.canonical_storage_root, &transfer.content_digest)
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p36_receive_checks_global_digest_with_real_authenticated_manifest_pages() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b);
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);
    let server = server_action(
        client_b
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key = secret(
        client_b
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let session = login_result(
        client_a
            .request(login(
                &server.connect_endpoints[0],
                Some("digest-peer"),
                &key,
                Some(&server.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let certificate = managed_tls_certificate(&home_b);
    let token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", session.session_id)),
    )
    .unwrap();
    let files = vec![
        direct_transfer_file(0, "a-empty.bin", b""),
        direct_transfer_file(1, "weights.bin", b"abc"),
    ];
    for split in [false, true] {
        assert_false_receive_digest_rejected(
            &home_b,
            server.port,
            &certificate,
            token.trim(),
            split,
            &files,
        )
        .await;
    }
    let valid = create_direct_transfer(
        server.port,
        &certificate,
        token.trim(),
        "Valid-Digest",
        files,
    )
    .await;
    let page = direct_manifest_page(
        &valid,
        0,
        true,
        valid.files.iter().map(|(file, _)| file.clone()).collect(),
    );
    assert_eq!(
        put_direct_manifest(server.port, &certificate, token.trim(), &valid, &page)
            .await
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        upload_direct_chunk(
            server.port,
            &certificate,
            token.trim(),
            &valid.transfer_id,
            1,
            0,
            b"abc"
        )
        .await
        .status(),
        StatusCode::OK
    );
    let committed = https_request(
        server.port,
        &certificate,
        Method::POST,
        &format!("/api/v1/transfers/{}/commit", valid.transfer_id),
        Some(token.trim()),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(committed.status(), StatusCode::ACCEPTED);
    let completed = wait_for_transfer_state(
        server.port,
        &certificate,
        token.trim(),
        &valid.transfer_id,
        "completed",
    )
    .await;
    assert!(completed["receipt"].is_object());
    let registry = Registry::open(&home_b.path().join("registry-v2.db")).unwrap();
    let stored = registry
        .transfer_for_operation(&valid.operation_id)
        .unwrap()
        .unwrap();
    let model = registry
        .model(stored.receipt_model_id.as_ref().unwrap())
        .unwrap();
    for (file, expected) in &valid.files {
        assert_eq!(
            fs::read(model.final_path.as_path().join(&file.relative_path)).unwrap(),
            *expected
        );
    }
}
