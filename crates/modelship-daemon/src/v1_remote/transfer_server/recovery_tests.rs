use std::future::{Future as _, poll_fn};
use std::io::Write as _;

use modelship_core::v1::domain::ModelState;
use modelship_core::v1::remote_manifest::{ContentDigestBuilder, RemoteManifestFile};
use tempfile::TempDir;

use super::*;

const PAYLOAD: &[u8] = b"abcdefghijkl";
const ACCESS_TOKEN: &str = "receive-recovery-test";

struct ReceiveFixture {
    _directory: TempDir,
    state: Arc<HttpState>,
    transfer: TransferRecord,
    snapshot: PathBuf,
}

impl ReceiveFixture {
    #[allow(clippy::too_many_lines)]
    fn new() -> Self {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("registry-v2.db")).unwrap();
        let signing_key = SigningKey::from_bytes(&[3_u8; 32]);
        let public_key = signing_key.verifying_key().to_bytes();
        let node_id = node_id_for_public_key(public_key);
        let now = now_timestamp();
        registry
            .publish_server_settings(
                &RemoteIdentityRecord {
                    node_id: node_id.clone(),
                    node_public_key: lower_hex(&public_key),
                    private_key_ref: IDENTITY_KEY_REF.to_owned(),
                    created_at: now.clone(),
                },
                &ServerSettingsRecord {
                    desired_running: false,
                    host: "127.0.0.1".to_owned(),
                    port: 42137,
                    foreground: false,
                    key_generation: 1,
                    bootstrap_key_ref: BOOTSTRAP_KEY_REF.to_owned(),
                    tls_mode: TlsMode::SelfSigned,
                    tls_cert_ref: "remote/tls/fixture.cert.der".to_owned(),
                    tls_key_ref: "remote/tls/fixture.key.der".to_owned(),
                    tls_spki_sha256: lower_hex(&[4_u8; 32]),
                    last_error_code: None,
                    last_error_message: None,
                    updated_at: now.clone(),
                },
            )
            .unwrap();
        let owner_key = SigningKey::from_bytes(&[5_u8; 32])
            .verifying_key()
            .to_bytes();
        let owner = node_id_for_public_key(owner_key);
        let session_id = format!("ses_{}", Ulid::new());
        registry
            .create_server_session(
                &RemotePeerRecord {
                    node_id: owner.clone(),
                    node_public_key: lower_hex(&owner_key),
                    alias: None,
                    last_observed_ip: Some("127.0.0.1".to_owned()),
                    catalog_generation: 0,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                },
                &ServerSessionRecord {
                    session_id: session_id.clone(),
                    client_node_id: owner.clone(),
                    access_token_digest: token_digest(ACCESS_TOKEN),
                    revoke_token_digest: token_digest("receive-recovery-revoke-test"),
                    key_generation: 1,
                    expires_at: "2100-01-01T00:00:00.000Z".to_owned(),
                    revoked_at: None,
                    created_at: now.clone(),
                },
                1,
            )
            .unwrap();
        let file = RemoteManifestFile {
            file_index: 0,
            relative_path: "flow.pt".to_owned(),
            size_bytes: u64::try_from(PAYLOAD.len()).unwrap(),
            sha256: lower_hex(&Sha256::digest(PAYLOAD)),
        };
        let mut digest = ContentDigestBuilder::new();
        digest.push(&file).unwrap();
        let content_digest = digest.finish(1, file.size_bytes, None).unwrap();
        let request = CreateTransfer {
            transfer_id: TransferId::new(),
            operation_id: OperationId::new(),
            owner_node_id: owner.clone(),
            bound_session_id: session_id.clone(),
            idempotency_key: "receive-recovery".to_owned(),
            name: local_model_name("Receive-Recovery").unwrap(),
            content_digest: content_digest.clone(),
            total_files: 1,
            total_size_bytes: file.size_bytes,
            canonical_storage_root: CanonicalPath::new(directory.path()).unwrap(),
            reserved_payload_bytes: file.size_bytes,
            reserved_metadata_bytes: 1024 * 1024,
            expires_at: "2100-01-01T00:00:00.000Z".to_owned(),
            created_at: now.clone(),
        };
        let receive = ModelshipReceiveInput {
            remote_peer_id: owner.clone(),
            name: request.name.clone(),
            content_digest,
            storage_root: request.canonical_storage_root.clone(),
            staging_key: receive_staging_key(&request.operation_id),
            operation_id: request.operation_id.clone(),
            transfer_id: request.transfer_id.clone(),
            source_endpoint: None,
            source_ip: "127.0.0.1".to_owned(),
            remote_origin: None,
        };
        let mut page = RemoteManifestPage {
            schema_version: "1".to_owned(),
            operation_id: request.transfer_id.to_string(),
            page_index: 0,
            final_page: true,
            total_files: 1,
            total_size_bytes: file.size_bytes,
            content_digest: request.content_digest.clone(),
            page_digest: String::new(),
            items: vec![file],
        };
        page.page_digest = page.computed_page_digest().unwrap();
        registry.create_or_get_transfer(&request).unwrap();
        let transfer = registry
            .append_transfer_manifest_page(
                &request.transfer_id,
                &owner,
                &session_id,
                &page,
                &receive,
                &now,
            )
            .unwrap()
            .transfer;
        let snapshot = v1_receive::snapshot_path(&receive.storage_root, &receive.staging_key);
        let state = Arc::new(HttpState {
            home: directory.path().to_path_buf(),
            registry: Arc::new(Mutex::new(registry)),
            node_id,
            public_key,
            public_key_hex: lower_hex(&public_key),
            signing_key,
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
        Self {
            _directory: directory,
            state,
            transfer,
            snapshot,
        }
    }

    fn request(offset: usize, bytes: &[u8], body: Body) -> Request {
        Request::builder()
            .header(header::AUTHORIZATION, format!("Bearer {ACCESS_TOKEN}"))
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CONTENT_LENGTH, bytes.len())
            .header("modelship-offset", offset)
            .header("modelship-length", bytes.len())
            .header("modelship-chunk-sha256", lower_hex(&Sha256::digest(bytes)))
            .body(body)
            .unwrap()
    }

    async fn upload(&self, offset: usize, bytes: &[u8]) -> Response {
        transfer_chunk_handler(
            State(Arc::clone(&self.state)),
            AxumPath((self.transfer.transfer_id.to_string(), 0)),
            Self::request(offset, bytes, Body::from(bytes.to_vec())),
        )
        .await
    }

    async fn offset(&self) -> u64 {
        self.state
            .registry
            .lock()
            .await
            .transfer_offset_page(&self.transfer.transfer_id, None, 1)
            .unwrap()
            .items[0]
            .durable_offset
    }
}

struct ChunkBody(mpsc::Receiver<Bytes>);

#[tokio::test]
async fn p36_active_receive_recovery_waits_for_shared_hash_capacity_before_touching_files() {
    let fixture = ReceiveFixture::new();
    assert_eq!(fixture.upload(0, PAYLOAD).await.status(), StatusCode::OK);
    let path = fixture.snapshot.join("flow.pt");
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let occupied = Arc::clone(&fixture.state.hash_job_slots)
        .acquire_many_owned(2)
        .await
        .unwrap();
    let mut recovery = Box::pin(recover_active_transfer(&fixture.state, &fixture.transfer));
    assert!(
        poll_fn(|context| Poll::Ready(recovery.as_mut().poll(context)))
            .await
            .is_pending()
    );
    assert_eq!(
        fixture.state.receive_stream_slots.available_permits(),
        RECEIVE_STREAM_LIMIT
    );
    assert!(fixture.state.registry.try_lock().is_ok());
    assert!(fixture.state.auth_epoch.try_lock().is_ok());
    assert_eq!(fs::read(&path).unwrap(), [PAYLOAD, b"tail"].concat());
    drop(occupied);
    timeout(Duration::from_secs(2), recovery)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fs::read(path).unwrap(), PAYLOAD);
    assert_eq!(
        fixture.state.hash_job_slots.available_permits(),
        HASH_JOB_LIMIT
    );
    assert_eq!(
        fixture.state.export_queue_slots.available_permits(),
        EXPORT_JOB_QUEUE_LIMIT
    );
}

#[tokio::test]
async fn p36_full_hash_queue_preserves_decided_commit_until_it_can_be_enqueued() {
    let fixture = ReceiveFixture::new();
    assert_eq!(fixture.upload(0, PAYLOAD).await.status(), StatusCode::OK);
    let decided = fixture
        .state
        .registry
        .lock()
        .await
        .decide_transfer_commit(
            &fixture.transfer.transfer_id,
            &fixture.transfer.owner_node_id,
            &fixture.transfer.bound_session_id,
            &now_timestamp(),
        )
        .unwrap();
    let queue = Arc::clone(&fixture.state.export_queue_slots)
        .acquire_many_owned(u32::try_from(EXPORT_JOB_QUEUE_LIMIT).unwrap())
        .await
        .unwrap();
    spawn_transfer_commit(&fixture.state, fixture.transfer.transfer_id.clone()).await;
    assert!(fixture.state.committing_transfers.lock().await.is_empty());
    assert_eq!(
        fixture.state.hash_job_slots.available_permits(),
        HASH_JOB_LIMIT
    );
    assert_eq!(
        fixture.state.receive_stream_slots.available_permits(),
        RECEIVE_STREAM_LIMIT
    );
    assert_eq!(
        fixture
            .state
            .registry
            .lock()
            .await
            .transfer(&decided.transfer_id)
            .unwrap()
            .unwrap(),
        decided
    );
    drop(queue);
    spawn_transfer_commit(&fixture.state, fixture.transfer.transfer_id.clone()).await;
    timeout(Duration::from_secs(3), async {
        loop {
            let completed = fixture
                .state
                .registry
                .lock()
                .await
                .transfer(&decided.transfer_id)
                .unwrap()
                .unwrap();
            if completed.lifecycle_state == TransferLifecycleState::Completed
                && fixture.state.committing_transfers.lock().await.is_empty()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        fixture.state.hash_job_slots.available_permits(),
        HASH_JOB_LIMIT
    );
    assert_eq!(
        fixture.state.export_queue_slots.available_permits(),
        EXPORT_JOB_QUEUE_LIMIT
    );
}

impl hyper::body::Body for ChunkBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.0
            .poll_recv(context)
            .map(|bytes| bytes.map(|bytes| Ok(Frame::data(bytes))))
    }
}

#[tokio::test]
async fn p27_receive_sweep_preserves_inflight_chunks_and_acknowledged_offsets() {
    for offset in [0, 4] {
        let fixture = ReceiveFixture::new();
        if offset != 0 {
            assert_eq!(
                fixture.upload(0, &PAYLOAD[..offset]).await.status(),
                StatusCode::OK
            );
        }
        let (sender, receiver) = mpsc::channel(1);
        let request = ReceiveFixture::request(
            offset,
            &PAYLOAD[offset..offset + 4],
            Body::new(ChunkBody(receiver)),
        );
        let upload = tokio::spawn(transfer_chunk_handler(
            State(Arc::clone(&fixture.state)),
            AxumPath((fixture.transfer.transfer_id.to_string(), 0)),
            request,
        ));
        let path = fixture.snapshot.join("flow.pt");
        sender
            .send(Bytes::copy_from_slice(&PAYLOAD[offset..offset + 2]))
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while fs::metadata(&path).map(|metadata| metadata.len()).ok()
                != Some(u64::try_from(offset + 2).unwrap())
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();

        timeout(
            Duration::from_secs(1),
            reconcile_transfer_lifecycle(&fixture.state),
        )
        .await
        .expect("the listener sweep must skip a live upload without waiting for its body");
        assert_eq!(fs::read(&path).unwrap(), PAYLOAD[..offset + 2]);
        assert_eq!(fixture.offset().await, u64::try_from(offset).unwrap());

        sender
            .send(Bytes::copy_from_slice(&PAYLOAD[offset + 2..offset + 4]))
            .await
            .unwrap();
        drop(sender);
        assert_eq!(upload.await.unwrap().status(), StatusCode::OK);
        assert_eq!(fixture.offset().await, u64::try_from(offset + 4).unwrap());
        reconcile_transfer_lifecycle(&fixture.state).await;
        assert_eq!(fs::read(&path).unwrap(), PAYLOAD[..offset + 4]);
        assert_eq!(
            fixture
                .upload(offset + 4, &PAYLOAD[offset + 4..])
                .await
                .status(),
            StatusCode::OK
        );
        reconcile_transfer_lifecycle(&fixture.state).await;
        assert_eq!(
            fixture.offset().await,
            u64::try_from(PAYLOAD.len()).unwrap()
        );
        assert_eq!(fs::read(&path).unwrap(), PAYLOAD);
    }
}

#[tokio::test]
async fn p27_receive_sweep_reloads_state_after_enumerating_candidates() {
    let fixture = ReceiveFixture::new();
    let map_guard = fixture.state.operation_locks.lock().await;
    let mut sweep = Box::pin(reconcile_transfer_lifecycle(&fixture.state));
    assert!(
        poll_fn(|context| Poll::Ready(sweep.as_mut().poll(context)))
            .await
            .is_pending()
    );
    fixture
        .state
        .registry
        .lock()
        .await
        .cancel_transfer(
            &fixture.transfer.transfer_id,
            &fixture.transfer.owner_node_id,
            &fixture.transfer.bound_session_id,
            &now_timestamp(),
        )
        .unwrap();
    drop(map_guard);
    sweep.await;
    assert!(
        !fixture.snapshot.exists(),
        "a canceled transfer must not recreate receive files"
    );
    let registry = fixture.state.registry.lock().await;
    let task = registry
        .task(fixture.transfer.current_receive_task_id.as_ref().unwrap())
        .unwrap();
    assert_eq!(task.status, TaskStatus::Canceled);
}

#[tokio::test]
async fn p27_receive_sweep_repairs_short_checkpoint_and_allows_retransmission() {
    let fixture = ReceiveFixture::new();
    assert_eq!(
        fixture.upload(0, &PAYLOAD[..4]).await.status(),
        StatusCode::OK
    );
    let path = fixture.snapshot.join("flow.pt");
    fs::write(&path, &PAYLOAD[..2]).unwrap();
    reconcile_transfer_lifecycle(&fixture.state).await;
    assert_eq!(fixture.offset().await, 0);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    assert_eq!(fixture.upload(0, PAYLOAD).await.status(), StatusCode::OK);
    assert_eq!(
        fixture.offset().await,
        u64::try_from(PAYLOAD.len()).unwrap()
    );
    assert_eq!(fs::read(path).unwrap(), PAYLOAD);
}

#[tokio::test]
async fn p36_receive_verifier_checks_digest_for_staging_and_reused_objects() {
    let fixture = ReceiveFixture::new();
    assert_eq!(fixture.upload(0, PAYLOAD).await.status(), StatusCode::OK);
    let object = fixture.state.home.join("local/reused-object");
    fs::create_dir_all(&object).unwrap();
    fs::copy(fixture.snapshot.join("flow.pt"), object.join("flow.pt")).unwrap();
    let task_id = fixture.transfer.current_receive_task_id.as_ref().unwrap();
    let wrong_digest: ContentDigest = "f".repeat(64).parse().unwrap();
    let queue = Arc::clone(&fixture.state.export_queue_slots)
        .acquire_owned()
        .await
        .unwrap();
    let slot = Arc::clone(&fixture.state.hash_job_slots)
        .acquire_owned()
        .await
        .unwrap();
    let hash = hash_pool::HashJobPermit::new("verifier-test".to_owned(), queue, slot);
    for snapshot in [&fixture.snapshot, &object] {
        verify_receive_snapshot(
            &fixture.state,
            &hash,
            task_id,
            snapshot,
            fixture.transfer.total_files,
            fixture.transfer.total_size_bytes,
            &fixture.transfer.content_digest,
        )
        .await
        .unwrap();
        let result = verify_receive_snapshot(
            &fixture.state,
            &hash,
            task_id,
            snapshot,
            fixture.transfer.total_files,
            fixture.transfer.total_size_bytes,
            &wrong_digest,
        )
        .await;
        assert!(matches!(result, Err(error) if error.code == ErrorCode::IntegrityError));
    }
    let registry = fixture.state.registry.lock().await;
    let stored = registry
        .transfer(&fixture.transfer.transfer_id)
        .unwrap()
        .unwrap();
    assert!(stored.receipt_model_id.is_none());
    let task = registry.task(task_id).unwrap();
    assert_ne!(
        registry
            .model(task.model_id.as_ref().unwrap())
            .unwrap()
            .state,
        ModelState::Ready
    );
}

#[tokio::test]
async fn p36_reclaim_waits_for_staging_owner_before_mutating_the_transfer() {
    for fresh in [false, true] {
        let fixture = ReceiveFixture::new();
        let before = fixture
            .state
            .registry
            .lock()
            .await
            .cancel_transfer(
                &fixture.transfer.transfer_id,
                &fixture.transfer.owner_node_id,
                &fixture.transfer.bound_session_id,
                &now_timestamp(),
            )
            .unwrap();
        let staging_key = receive_staging_key(&before.operation_id);
        let deletion_owner =
            lock_staging(&fixture.state, &before.canonical_storage_root, &staging_key).await;
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {ACCESS_TOKEN}")).unwrap(),
        );
        let mut reclaim = Box::pin(transfer_mutation_handler(
            Arc::clone(&fixture.state),
            before.transfer_id.to_string(),
            headers,
            true,
            fresh,
        ));
        assert!(
            poll_fn(|context| Poll::Ready(reclaim.as_mut().poll(context)))
                .await
                .is_pending()
        );
        assert_eq!(
            fixture
                .state
                .registry
                .lock()
                .await
                .transfer(&before.transfer_id)
                .unwrap(),
            Some(before.clone())
        );
        drop(deletion_owner);
        assert_eq!(reclaim.await.status(), StatusCode::OK);
        let after = fixture
            .state
            .registry
            .lock()
            .await
            .transfer(&before.transfer_id)
            .unwrap()
            .unwrap();
        assert_ne!(
            after.current_receive_task_id,
            before.current_receive_task_id
        );
    }
}
