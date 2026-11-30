use modelship_core::v1::pull::{ChecksumKind, ManifestFile};
use modelship_core::v1::registry::TransferOffsetPage;
use modelship_core::v1::remote_manifest::{ContentDigestBuilder, RemoteManifestFile};

use super::data_server::acquire_status_control_slot;
use super::*;

#[cfg(test)]
mod recovery_tests;

const TRANSFER_LEASE_HOURS: i64 = 24;

pub(super) fn router() -> Router<Arc<HttpState>> {
    Router::new()
        .route("/api/v1/transfers", post(create_transfer_handler))
        .route(
            "/api/v1/transfers/{transfer_id}",
            get(transfer_status_handler),
        )
        .route(
            "/api/v1/transfers/{transfer_id}/manifest/{page_index}",
            put(transfer_manifest_handler),
        )
        .route(
            "/api/v1/transfers/{transfer_id}/files/{file_index}",
            patch(transfer_chunk_handler),
        )
        .route(
            "/api/v1/transfers/{transfer_id}/commit",
            post(transfer_commit_handler),
        )
        .route(
            "/api/v1/transfers/{transfer_id}/cancel",
            post(transfer_cancel_handler),
        )
        .route(
            "/api/v1/transfers/{transfer_id}/reclaim",
            post(transfer_reclaim_handler),
        )
}

pub(super) async fn reconcile_transfer_lifecycle(state: &Arc<HttpState>) {
    let now = now_timestamp();
    if let Err(error) = state
        .registry
        .lock()
        .await
        .expire_transfer_placeholders(&now)
    {
        tracing::warn!(cause = %error, "cannot expire idle upload placeholders");
    }
    let transfers = match state.registry.lock().await.transfers_requiring_recovery() {
        Ok(transfers) => transfers,
        Err(error) => {
            tracing::warn!(cause = %error, "cannot query upload transfers for recovery");
            return;
        }
    };
    for transfer in transfers {
        // Recovery may truncate bytes, so serialize it with upload, reclaim and commit.
        // A periodic sweep must not wait for a live stream and stall the listener.
        let lock = operation_lock(state, &transfer.operation_id).await;
        let Ok(_operation_guard) = lock.try_lock_owned() else {
            continue;
        };
        let transfer = match state.registry.lock().await.transfer(&transfer.transfer_id) {
            Ok(Some(current))
                if matches!(
                    current.lifecycle_state,
                    TransferLifecycleState::Active | TransferLifecycleState::CommitDecided
                ) =>
            {
                current
            }
            Ok(_) => continue,
            Err(error) => {
                tracing::warn!(
                    transfer_id = %transfer.transfer_id,
                    cause = %error,
                    "cannot reload upload transfer for recovery"
                );
                continue;
            }
        };
        if let Err(error) = state
            .registry
            .lock()
            .await
            .resume_transfer_receive_task(&transfer.transfer_id, &now_timestamp())
        {
            tracing::warn!(
                transfer_id = %transfer.transfer_id,
                cause = %error,
                "cannot restore receive task state"
            );
            continue;
        }
        match transfer.lifecycle_state {
            TransferLifecycleState::Active => {
                if let Err(error) = recover_active_transfer(state, &transfer).await {
                    tracing::warn!(
                        transfer_id = %transfer.transfer_id,
                        cause_code = error.code.as_str(),
                        cause = %error.message,
                        "cannot recover receive staging"
                    );
                }
            }
            TransferLifecycleState::CommitDecided => {
                spawn_transfer_commit(state, transfer.transfer_id.clone()).await;
            }
            TransferLifecycleState::AwaitingManifest
            | TransferLifecycleState::Completed
            | TransferLifecycleState::Canceled
            | TransferLifecycleState::Expired => {}
        }
    }
}

async fn recover_active_transfer(
    state: &Arc<HttpState>,
    transfer: &TransferRecord,
) -> Result<(), v1_receive::ReceiveError> {
    let queue = Arc::clone(&state.export_queue_slots)
        .try_acquire_owned()
        .map_err(|_| v1_receive::ReceiveError {
            code: ErrorCode::TransferBusy,
            message: "the receive recovery hash queue is full".to_owned(),
        })?;
    hash_pool::record_waiter(&format!("recover-{}", transfer.transfer_id));
    let hash = Arc::clone(&state.hash_job_slots)
        .acquire_owned()
        .await
        .map_err(|_| v1_receive::ReceiveError {
            code: ErrorCode::InternalError,
            message: "the receive recovery hash pool is closed".to_owned(),
        })?;
    let hash =
        hash_pool::HashJobPermit::new(format!("recover-{}", transfer.transfer_id), queue, hash);
    let task_id =
        transfer
            .current_receive_task_id
            .as_ref()
            .ok_or_else(|| v1_receive::ReceiveError {
                code: ErrorCode::IntegrityError,
                message: "active transfer has no receive task".to_owned(),
            })?;
    let input = state
        .registry
        .lock()
        .await
        .task_input(task_id)
        .map_err(|error| registry_receive_error(&error))?;
    let TaskInput::ModelshipReceive(details) = input else {
        return Err(v1_receive::ReceiveError {
            code: ErrorCode::IntegrityError,
            message: "active transfer has invalid receive input".to_owned(),
        });
    };
    let staging = Arc::new(lock_staging(state, &details.storage_root, &details.staging_key).await);
    let mut after = None;
    loop {
        let page = state
            .registry
            .lock()
            .await
            .transfer_offset_page(&transfer.transfer_id, after, MAX_REMOTE_PAGE_ITEMS)
            .map_err(|error| registry_receive_error(&error))?;
        if page.items.is_empty() {
            break;
        }
        for file in &page.items {
            if file.completed && file.size_bytes == 0 {
                continue;
            }
            let recovery = {
                let storage_root = details.storage_root.clone();
                let staging_key = details.staging_key.clone();
                let file = file.clone();
                let staging = Arc::clone(&staging);
                hash.spawn_blocking(move || {
                    // Listener shutdown can drop the awaiting future before this worker exits.
                    let _staging = staging;
                    v1_receive::recover_receive_file(&storage_root, &staging_key, &file)
                })
                .await
                .map_err(|error| v1_receive::ReceiveError {
                    code: ErrorCode::InternalError,
                    message: format!("receive recovery worker stopped: {error}"),
                })??
            };
            if recovery == v1_receive::RecoveryOutcome::ResetRequired {
                state
                    .registry
                    .lock()
                    .await
                    .reset_transfer_progress_from(
                        &transfer.transfer_id,
                        file.file_index,
                        &now_timestamp(),
                    )
                    .map_err(|error| registry_receive_error(&error))?;
                state.changed.notify_waiters();
                return Ok(());
            }
            if !file.completed {
                return Ok(());
            }
        }
        after = page.items.last().map(|file| file.file_index);
        if !page.has_more {
            break;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn create_transfer_handler(
    State(state): State<Arc<HttpState>>,
    Extension(observed_ip): Extension<IpAddr>,
    request: Request,
) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        let headers = request.headers().clone();
        let session = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let request: CreateTransferRequest =
            match decode_control_json(request, "transfer create request").await {
                Ok(request) => request,
                Err(response) => return response,
            };
        let _ = observed_ip;
        if request.idempotency_key.is_empty()
            || request.idempotency_key.len() > 128
            || request.total_files == 0
            || request.total_files > MAX_REMOTE_FILES
        {
            return invalid_transfer_response("invalid transfer declaration");
        }
        let Ok(name) = local_model_name(&request.name) else {
            return invalid_transfer_response("invalid transfer model name");
        };
        let operation_guard = acquire_operation_lock(&state, &request.operation_id).await;
        let auth_epoch = state.auth_epoch.lock().await;
        let session = match authorize_catalog_request_without_epoch(&state, &headers).await {
            Ok(current) if current.session_id == session.session_id => current,
            Ok(_) => return auth_revoked_response(),
            Err(response) => return response,
        };
        let existing = match state
            .registry
            .lock()
            .await
            .transfer_for_operation(&request.operation_id)
        {
            Ok(existing) => existing,
            Err(error) => return registry_http_error(&error),
        };
        let (storage_root, metadata_bytes, payload_bytes) = if let Some(existing) = &existing {
            if existing.owner_node_id != session.client_node_id
                || existing.idempotency_key != request.idempotency_key
                || existing.display_name != name.display()
                || existing.normalized_name != name.normalized()
                || existing.content_digest != request.content_digest
                || existing.total_files != request.total_files
                || existing.total_size_bytes != request.total_size_bytes
            {
                return http_error(
                    StatusCode::CONFLICT,
                    ErrorCode::StateConflict,
                    "transfer operation is bound to different immutable parameters",
                    false,
                    None,
                    BTreeMap::new(),
                );
            }
            (
                existing.canonical_storage_root.clone(),
                existing.reserved_metadata_bytes,
                existing.reserved_payload_bytes,
            )
        } else {
            let configured_storage = match ConfigStore::from_home(state.home.clone()).load() {
                Ok(config) => config.storage,
                Err(error) => {
                    return http_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        error.code(),
                        &error.to_string(),
                        false,
                        None,
                        BTreeMap::new(),
                    );
                }
            };
            let storage_root = match tokio::task::spawn_blocking(move || {
                crate::v1::prepare_storage_root(configured_storage.as_path())
            })
            .await
            {
                Ok(Ok(storage_root)) => storage_root,
                Ok(Err(error)) => return cli_http_error(&error),
                Err(error) => {
                    return http_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        ErrorCode::InternalError,
                        &format!("receive storage preparation worker stopped: {error}"),
                        false,
                        None,
                        BTreeMap::new(),
                    );
                }
            };
            let Some(metadata_bytes) = transfer_metadata_reservation(request.total_files) else {
                return transfer_storage_response("metadata", 0, 0);
            };
            let registry = state.registry.lock().await;
            let payload_bytes =
                match registry.local_managed_object(&storage_root, &request.content_digest) {
                    Ok(Some(_)) => 0,
                    Ok(None) => request.total_size_bytes,
                    Err(error) => return registry_http_error(&error),
                };
            (storage_root, metadata_bytes, payload_bytes)
        };
        let staging_key = receive_staging_key(&request.operation_id);
        let _staging = lock_staging(&state, &storage_root, &staging_key).await;
        let now = now_timestamp();
        let transfer_id = TransferId::new();
        let create = CreateTransfer {
            transfer_id: transfer_id.clone(),
            operation_id: request.operation_id,
            owner_node_id: session.client_node_id,
            bound_session_id: session.session_id,
            idempotency_key: request.idempotency_key,
            name,
            content_digest: request.content_digest,
            total_files: request.total_files,
            total_size_bytes: request.total_size_bytes,
            canonical_storage_root: storage_root,
            reserved_payload_bytes: payload_bytes,
            reserved_metadata_bytes: metadata_bytes,
            expires_at: format_timestamp(
                OffsetDateTime::now_utc() + time::Duration::hours(TRANSFER_LEASE_HOURS),
            ),
            created_at: now,
        };
        let (transfer, created) = match state
            .registry
            .lock()
            .await
            .create_or_get_transfer_with_capacity(&create, |claims| {
                crate::v1_storage::check_capacity(&state.home, claims)
            }) {
            Ok(result) => result,
            Err(error) => return transfer_registry_error(&error),
        };
        let origin_root = transfer.canonical_storage_root.clone();
        let origin = request.origin.clone();
        let persisted_origin = tokio::task::spawn_blocking(move || {
            v1_receive::persist_receive_origin(&origin_root, &staging_key, origin)
        })
        .await;
        match persisted_origin {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return receive_http_error(&error),
            Err(error) => {
                return http_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ErrorCode::InternalError,
                    &format!("receive origin worker stopped: {error}"),
                    false,
                    None,
                    BTreeMap::new(),
                );
            }
        }
        drop(auth_epoch);
        drop(operation_guard);
        state.changed.notify_waiters();
        let response = match transfer_status_document(&state, transfer, None).await {
            Ok(response) => response,
            Err(response) => return response,
        };
        (
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
            Json(response),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn transfer_status_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(transfer_id): AxumPath<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let Some(_permit) = acquire_status_control_slot(&state) else {
        return control_capacity_response();
    };
    let operation = async {
        let session = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let transfer_id = match parse_transfer_id(&transfer_id) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let Some(after) = parse_offset_cursor(uri.query()) else {
            return invalid_transfer_cursor_response();
        };
        let transfer = match owned_transfer(&state, &transfer_id, &session.client_node_id).await {
            Ok(transfer) => transfer,
            Err(response) => return response,
        };
        match transfer_status_document(&state, transfer, after).await {
            Ok(response) => Json(response).into_response(),
            Err(response) => response,
        }
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

#[allow(clippy::too_many_lines)]
async fn transfer_manifest_handler(
    State(state): State<Arc<HttpState>>,
    Extension(observed_ip): Extension<IpAddr>,
    AxumPath((transfer_id, page_index)): AxumPath<(String, u32)>,
    request: Request,
) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        let headers = request.headers().clone();
        let initial = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let transfer_id = match parse_transfer_id(&transfer_id) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let page: RemoteManifestPage =
            match decode_control_json(request, "transfer manifest page").await {
                Ok(page) => page,
                Err(response) => return response,
            };
        if page.page_index != page_index {
            return transfer_manifest_response("manifest page index differs from the request path");
        }
        let transfer = match owned_transfer(&state, &transfer_id, &initial.client_node_id).await {
            Ok(transfer) => transfer,
            Err(response) => return response,
        };
        let operation_guard = acquire_operation_lock(&state, &transfer.operation_id).await;
        let auth_epoch = state.auth_epoch.lock().await;
        let session = match authorize_catalog_request_without_epoch(&state, &headers).await {
            Ok(session) if session.session_id == initial.session_id => session,
            Ok(_) => return auth_revoked_response(),
            Err(response) => return response,
        };
        if page.final_page {
            let storage_root = transfer.canonical_storage_root.clone();
            let staging_key = receive_staging_key(&transfer.operation_id);
            let _staging = lock_staging(&state, &storage_root, &staging_key).await;
            let prepare = tokio::task::spawn_blocking(move || {
                v1_receive::ensure_receive_staging(&storage_root, &staging_key)
            })
            .await;
            match prepare {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return receive_http_error(&error),
                Err(error) => {
                    return http_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        ErrorCode::InternalError,
                        &format!("receive staging worker stopped: {error}"),
                        false,
                        None,
                        BTreeMap::new(),
                    );
                }
            }
        }
        let origin_root = transfer.canonical_storage_root.clone();
        let origin_key = receive_staging_key(&transfer.operation_id);
        let remote_origin = match tokio::task::spawn_blocking(move || {
            v1_receive::read_receive_origin(&origin_root, &origin_key)
        })
        .await
        {
            Ok(Ok(origin)) => origin,
            Ok(Err(error)) => return receive_http_error(&error),
            Err(error) => {
                return http_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ErrorCode::InternalError,
                    &format!("receive origin reader stopped: {error}"),
                    false,
                    None,
                    BTreeMap::new(),
                );
            }
        };
        let receive = ModelshipReceiveInput {
            remote_peer_id: session.client_node_id.clone(),
            name: match local_model_name(&transfer.display_name) {
                Ok(name) => name,
                Err(_) => return transfer_manifest_response("transfer name is invalid"),
            },
            content_digest: transfer.content_digest.clone(),
            storage_root: transfer.canonical_storage_root.clone(),
            staging_key: receive_staging_key(&transfer.operation_id),
            operation_id: transfer.operation_id.clone(),
            transfer_id: transfer.transfer_id.clone(),
            source_endpoint: None,
            source_ip: observed_ip.to_string(),
            remote_origin,
        };
        let appended = match state.registry.lock().await.append_transfer_manifest_page(
            &transfer.transfer_id,
            &session.client_node_id,
            &session.session_id,
            &page,
            &receive,
            &now_timestamp(),
        ) {
            Ok(result) => result,
            Err(error) => return transfer_registry_error(&error),
        };
        drop(auth_epoch);
        drop(operation_guard);
        state.changed.notify_waiters();
        let response = match transfer_status_document(&state, appended.transfer, None).await {
            Ok(response) => response,
            Err(response) => return response,
        };
        (
            if appended.replayed {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            },
            Json(response),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

#[allow(clippy::too_many_lines)]
async fn transfer_chunk_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath((transfer_id, file_index)): AxumPath<(String, u64)>,
    request: Request,
) -> Response {
    let headers = request.headers().clone();
    let initial = match authorize_catalog_request(&state, &headers).await {
        Ok(session) => session,
        Err(response) => return response,
    };
    let transfer_id = match parse_transfer_id(&transfer_id) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let transfer = match owned_transfer(&state, &transfer_id, &initial.client_node_id).await {
        Ok(transfer) => transfer,
        Err(response) => return response,
    };
    let (offset, length, expected_hash) = match parse_chunk_headers(&headers) {
        Ok(values) => values,
        Err(response) => return response,
    };
    let Ok(receive_permit) = Arc::clone(&state.receive_stream_slots).try_acquire_owned() else {
        return transfer_busy_response("The receive stream limit has been reached.");
    };
    let Some(peer_permit) = acquire_receive_peer_slot(&state, &initial.client_node_id).await else {
        return transfer_busy_response("The per-peer receive stream limit has been reached.");
    };
    let operation_guard = acquire_operation_lock(&state, &transfer.operation_id).await;
    let _staging = lock_staging(
        &state,
        &transfer.canonical_storage_root,
        &receive_staging_key(&transfer.operation_id),
    )
    .await;
    let cancellation = state.active_receive_streams.register(&initial.session_id);
    if state.receive_cancel.load(Ordering::Acquire) {
        return auth_revoked_response();
    }
    let file = {
        let _auth_epoch = state.auth_epoch.lock().await;
        let session = match authorize_catalog_request_without_epoch(&state, &headers).await {
            Ok(session) if session.session_id == initial.session_id => session,
            Ok(_) => return auth_revoked_response(),
            Err(response) => return response,
        };
        match state.registry.lock().await.transfer_file_for_upload(
            &transfer.transfer_id,
            &session.client_node_id,
            &session.session_id,
            file_index,
        ) {
            Ok(Some(file)) => file,
            Ok(None) => return transfer_offset_response(file_index, offset, 0),
            Err(error) => return transfer_registry_error(&error),
        }
    };
    if offset > file.durable_offset
        || offset
            .checked_add(length)
            .is_none_or(|end| end > file.size_bytes)
    {
        return transfer_offset_response(file_index, offset, file.durable_offset);
    }
    if offset == file.durable_offset
        && let Err(error) = state
            .registry
            .lock()
            .await
            .validate_staging_capacity(|claims| {
                crate::v1_storage::check_capacity(&state.home, claims)
            })
    {
        return registry_http_error(&error);
    }
    let mut body = request.into_body();
    let replayed = offset < file.durable_offset;
    let actual_hash = if replayed {
        match consume_upload_body(&mut body, length, &cancellation, None).await {
            Ok(hash) => hash,
            Err(response) => return response,
        }
    } else {
        let storage_root = transfer.canonical_storage_root.clone();
        let staging_key = receive_staging_key(&transfer.operation_id);
        let open_file = file.clone();
        let writer = tokio::task::spawn_blocking(move || {
            v1_receive::open_chunk_writer(&storage_root, &staging_key, &open_file, offset, length)
        })
        .await;
        let mut writer = match writer {
            Ok(Ok(writer)) => writer,
            Ok(Err(error)) => return receive_http_error(&error),
            Err(error) => {
                return http_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ErrorCode::InternalError,
                    &format!("receive file worker stopped: {error}"),
                    false,
                    None,
                    BTreeMap::new(),
                );
            }
        };
        let hash =
            match consume_upload_body(&mut body, length, &cancellation, Some(&mut writer)).await {
                Ok(hash) => hash,
                Err(response) => return response,
            };
        let durable_hash = tokio::select! {
            result = timeout(STREAM_STALL_TIMEOUT, writer.finish()) => {
                match result {
                    Ok(Ok(hash)) => hash,
                    Ok(Err(error)) => return receive_http_error(&error),
                    Err(_) => return transfer_stall_response(),
                }
            }
            () = cancellation.canceled() => return auth_revoked_response(),
        };
        if durable_hash != hash {
            return receive_integrity_response("received chunk changed while being synchronized");
        }
        hash
    };
    if actual_hash != expected_hash {
        return receive_integrity_response("received chunk SHA-256 differs from its declaration");
    }
    if replayed {
        // The duplicate body is fully consumed. Waiting/reading must not retain network slots.
        drop(receive_permit);
        drop(peer_permit);
        let Ok(queue) = Arc::clone(&state.export_queue_slots).try_acquire_owned() else {
            return transfer_busy_response("The remote hash queue is full.");
        };
        let Ok(slot) = Arc::clone(&state.hash_job_slots).try_acquire_owned() else {
            return transfer_busy_response("The remote hash pool is busy.");
        };
        let hash =
            hash_pool::HashJobPermit::new(format!("replay-{}", transfer.transfer_id), queue, slot);
        let storage_root = transfer.canonical_storage_root.clone();
        let staging_key = receive_staging_key(&transfer.operation_id);
        let replay_file = file.clone();
        let disk_hash = hash
            .spawn_blocking(move || {
                v1_receive::hash_durable_range(
                    &storage_root,
                    &staging_key,
                    &replay_file,
                    offset,
                    length,
                )
            })
            .await;
        match disk_hash {
            Ok(Ok(hash)) if hash == expected_hash => {}
            Ok(Ok(_)) => return transfer_offset_response(file_index, offset, file.durable_offset),
            Ok(Err(error)) => return receive_http_error(&error),
            Err(error) => {
                return http_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    ErrorCode::InternalError,
                    &format!("receive replay worker stopped: {error}"),
                    false,
                    None,
                    BTreeMap::new(),
                );
            }
        }
        drop(operation_guard);
        return Json(chunk_ack_response(&transfer.transfer_id, &file, true)).into_response();
    }
    let acknowledged = {
        let _auth_epoch = state.auth_epoch.lock().await;
        let session = match authorize_catalog_request_without_epoch(&state, &headers).await {
            Ok(session) if session.session_id == initial.session_id => session,
            Ok(_) => return auth_revoked_response(),
            Err(response) => return response,
        };
        match state.registry.lock().await.acknowledge_transfer_chunk(
            &transfer.transfer_id,
            &session.client_node_id,
            &session.session_id,
            file_index,
            offset,
            length,
            &expected_hash,
            &now_timestamp(),
        ) {
            Ok(acknowledged) => acknowledged,
            Err(error) => return transfer_registry_error(&error),
        }
    };
    drop(operation_guard);
    state.changed.notify_waiters();
    Json(chunk_ack_response(
        &transfer.transfer_id,
        &acknowledged.file,
        acknowledged.replayed,
    ))
    .into_response()
}

async fn transfer_commit_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(transfer_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let Some(_permit) = acquire_status_control_slot(&state) else {
        return control_capacity_response();
    };
    let operation = async {
        let initial = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let transfer_id = match parse_transfer_id(&transfer_id) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let transfer = match owned_transfer(&state, &transfer_id, &initial.client_node_id).await {
            Ok(transfer) => transfer,
            Err(response) => return response,
        };
        if let Err(response) = test_commit_gate(&transfer.transfer_id, "before-decision").await {
            return response;
        }
        let operation_guard = acquire_operation_lock(&state, &transfer.operation_id).await;
        let auth_epoch = state.auth_epoch.lock().await;
        let session = match authorize_catalog_request_without_epoch(&state, &headers).await {
            Ok(session) if session.session_id == initial.session_id => session,
            Ok(_) => return auth_revoked_response(),
            Err(response) => return response,
        };
        let decided = match state.registry.lock().await.decide_transfer_commit(
            &transfer.transfer_id,
            &session.client_node_id,
            &session.session_id,
            &now_timestamp(),
        ) {
            Ok(decided) => decided,
            Err(error) => return transfer_registry_error(&error),
        };
        let completed = decided.lifecycle_state == TransferLifecycleState::Completed;
        drop(auth_epoch);
        drop(operation_guard);
        if !completed
            && let Err(response) = test_commit_gate(&decided.transfer_id, "after-decision").await
        {
            return response;
        }
        if !completed {
            spawn_transfer_commit(&state, decided.transfer_id.clone()).await;
        }
        state.changed.notify_waiters();
        let response = match transfer_status_document(&state, decided, None).await {
            Ok(response) => response,
            Err(response) => return response,
        };
        (
            if completed {
                StatusCode::OK
            } else {
                StatusCode::ACCEPTED
            },
            Json(response),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn transfer_cancel_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(transfer_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    transfer_mutation_handler(state, transfer_id, headers, false, false).await
}

async fn transfer_reclaim_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(transfer_id): AxumPath<String>,
    request: Request,
) -> Response {
    let headers = request.headers().clone();
    let reclaim: ReclaimTransferRequest =
        match decode_control_json(request, "transfer reclaim request").await {
            Ok(reclaim) => reclaim,
            Err(response) => return response,
        };
    transfer_mutation_handler(state, transfer_id, headers, true, reclaim.fresh).await
}

#[allow(clippy::too_many_lines)]
async fn transfer_mutation_handler(
    state: Arc<HttpState>,
    transfer_id: String,
    headers: HeaderMap,
    reclaim: bool,
    fresh: bool,
) -> Response {
    let Some(_permit) = acquire_status_control_slot(&state) else {
        return control_capacity_response();
    };
    let operation = async {
        let initial = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let transfer_id = match parse_transfer_id(&transfer_id) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let transfer = match owned_transfer(&state, &transfer_id, &initial.client_node_id).await {
            Ok(transfer) => transfer,
            Err(response) => return response,
        };
        if !reclaim || fresh {
            state
                .active_receive_streams
                .cancel_session(&initial.session_id);
        }
        let operation_guard = acquire_operation_lock(&state, &transfer.operation_id).await;
        let auth_epoch = state.auth_epoch.lock().await;
        let session = match authorize_catalog_request_without_epoch(&state, &headers).await {
            Ok(session) if session.session_id == initial.session_id => session,
            Ok(_) => return auth_revoked_response(),
            Err(response) => return response,
        };
        let staging_key = receive_staging_key(&transfer.operation_id);
        let _staging = lock_staging(&state, &transfer.canonical_storage_root, &staging_key).await;
        let (updated, reset_staging) = if reclaim {
            match state.registry.lock().await.reclaim_transfer(
                &transfer.transfer_id,
                &session.client_node_id,
                &session.session_id,
                fresh,
                &now_timestamp(),
            ) {
                Ok(updated) => (updated.transfer, updated.reset_staging),
                Err(error) => return transfer_registry_error(&error),
            }
        } else {
            match state.registry.lock().await.cancel_transfer(
                &transfer.transfer_id,
                &session.client_node_id,
                &session.session_id,
                &now_timestamp(),
            ) {
                Ok(updated) => (updated, false),
                Err(error) => return transfer_registry_error(&error),
            }
        };
        if reset_staging {
            let storage_root = updated.canonical_storage_root.clone();
            let staging_key = receive_staging_key(&updated.operation_id);
            let reset = tokio::task::spawn_blocking(move || {
                v1_receive::reset_receive_staging(&storage_root, &staging_key)
            })
            .await;
            match reset {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return receive_http_error(&error),
                Err(error) => {
                    return http_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        ErrorCode::InternalError,
                        &format!("receive reset worker stopped: {error}"),
                        false,
                        None,
                        BTreeMap::new(),
                    );
                }
            }
        }
        drop(auth_epoch);
        drop(operation_guard);
        state.changed.notify_waiters();
        let commit_unknown = updated.lifecycle_state == TransferLifecycleState::CommitDecided;
        let response = match transfer_status_document(&state, updated, None).await {
            Ok(response) => response,
            Err(response) => return response,
        };
        (
            if commit_unknown {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            },
            Json(response),
        )
            .into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn spawn_transfer_commit(state: &Arc<HttpState>, transfer_id: TransferId) {
    let queue = {
        let mut committing = state.committing_transfers.lock().await;
        if committing.contains(&transfer_id) {
            return;
        }
        let Ok(queue) = Arc::clone(&state.export_queue_slots).try_acquire_owned() else {
            // The decision remains durable and the lifecycle sweep can enqueue it later.
            return;
        };
        committing.insert(transfer_id.clone());
        queue
    };
    hash_pool::record_waiter(&format!("receive-{transfer_id}"));
    let state = Arc::clone(state);
    tokio::spawn(async move {
        let Ok(hash) = Arc::clone(&state.hash_job_slots).acquire_owned().await else {
            state.committing_transfers.lock().await.remove(&transfer_id);
            return;
        };
        let hash = hash_pool::HashJobPermit::new(format!("receive-{transfer_id}"), queue, hash);
        if let Err(error) = execute_transfer_commit(&state, &transfer_id, &hash).await {
            tracing::warn!(
                transfer_id = %transfer_id,
                cause_code = error.code.as_str(),
                cause = %error.message,
                "receive commit failed"
            );
            if let Err(persist_error) = state.registry.lock().await.fail_transfer_commit(
                &transfer_id,
                error.code,
                &error.message,
                error.code.default_retryable(),
                None,
                &now_timestamp(),
            ) {
                tracing::error!(
                    transfer_id = %transfer_id,
                    cause = %persist_error,
                    "cannot persist receive commit failure"
                );
            }
        }
        state.committing_transfers.lock().await.remove(&transfer_id);
        state.changed.notify_waiters();
    });
}

#[derive(Debug)]
struct TransferCommitError {
    code: ErrorCode,
    message: String,
}

#[allow(clippy::too_many_lines)]
async fn execute_transfer_commit(
    state: &Arc<HttpState>,
    transfer_id: &TransferId,
    hash: &hash_pool::HashJobPermit,
) -> Result<(), TransferCommitError> {
    let transfer = state
        .registry
        .lock()
        .await
        .transfer(transfer_id)
        .map_err(|error| commit_registry_error(&error))?
        .ok_or_else(|| TransferCommitError {
            code: ErrorCode::IntegrityError,
            message: format!("transfer {transfer_id} disappeared before commit"),
        })?;
    if transfer.lifecycle_state == TransferLifecycleState::Completed {
        return Ok(());
    }
    let task_id = transfer
        .current_receive_task_id
        .clone()
        .ok_or_else(|| TransferCommitError {
            code: ErrorCode::IntegrityError,
            message: "commit-decided transfer has no receive task".to_owned(),
        })?;
    let (details, model) = {
        let registry = state.registry.lock().await;
        let input = registry
            .task_input(&task_id)
            .map_err(|error| commit_registry_error(&error))?;
        let TaskInput::ModelshipReceive(details) = input else {
            return Err(TransferCommitError {
                code: ErrorCode::IntegrityError,
                message: "receive commit has invalid task input".to_owned(),
            });
        };
        let task = registry
            .task(&task_id)
            .map_err(|error| commit_registry_error(&error))?;
        let model_id = task.model_id.ok_or_else(|| TransferCommitError {
            code: ErrorCode::IntegrityError,
            message: "receive commit task has no model".to_owned(),
        })?;
        let model = registry
            .model(&model_id)
            .map_err(|error| commit_registry_error(&error))?;
        (details, model)
    };
    let operation_guard = acquire_operation_lock(state, &transfer.operation_id).await;
    let _object = lock_managed_object(state, &details.storage_root, &details.content_digest).await;
    let _staging = lock_staging(state, &details.storage_root, &details.staging_key).await;
    let existing = state
        .registry
        .lock()
        .await
        .local_managed_object(&details.storage_root, &details.content_digest)
        .map_err(|error| commit_registry_error(&error))?;
    let publish_staging = existing.is_none();
    let snapshot = existing.map_or_else(
        || v1_receive::snapshot_path(&details.storage_root, &details.staging_key),
        |object| object.final_path.as_path().to_path_buf(),
    );
    if publish_staging {
        materialize_empty_receive_files(state, transfer_id, &details, hash).await?;
    }
    state
        .registry
        .lock()
        .await
        .mark_transfer_committing(transfer_id, &now_timestamp())
        .map_err(|error| commit_registry_error(&error))?;
    verify_receive_snapshot(
        state,
        hash,
        &task_id,
        &snapshot,
        transfer.total_files,
        transfer.total_size_bytes,
        &transfer.content_digest,
    )
    .await?;
    let handle = if publish_staging {
        Some(
            v1_commit::prepare_and_swap(
                details.storage_root.as_path(),
                &task_id,
                &model.model_id,
                &snapshot,
                model.final_path.as_path(),
            )
            .map_err(|error| commit_filesystem_error(&error))?,
        )
    } else {
        None
    };
    let completion = state
        .registry
        .lock()
        .await
        .complete_transfer_commit(transfer_id, &now_timestamp());
    if let Err(error) = completion {
        if let Some(handle) = handle {
            handle
                .rollback()
                .map_err(|error| commit_filesystem_error(&error))?;
        }
        return Err(commit_registry_error(&error));
    }
    if let Some(handle) = handle {
        handle
            .finish()
            .map_err(|error| commit_filesystem_error(&error))?;
    }
    drop(operation_guard);
    Ok(())
}

async fn materialize_empty_receive_files(
    state: &HttpState,
    transfer_id: &TransferId,
    details: &ModelshipReceiveInput,
    hash: &hash_pool::HashJobPermit,
) -> Result<(), TransferCommitError> {
    let mut after = None;
    loop {
        let page = state
            .registry
            .lock()
            .await
            .transfer_offset_page(transfer_id, after, MAX_REMOTE_PAGE_ITEMS)
            .map_err(|error| commit_registry_error(&error))?;
        if page.items.is_empty() {
            break;
        }
        for file in page.items.iter().filter(|file| file.size_bytes == 0) {
            let storage_root = details.storage_root.clone();
            let staging_key = details.staging_key.clone();
            let file = file.clone();
            hash.spawn_blocking(move || {
                v1_receive::recover_receive_file(&storage_root, &staging_key, &file)
            })
            .await
            .map_err(|error| TransferCommitError {
                code: ErrorCode::InternalError,
                message: format!("empty receive file worker stopped: {error}"),
            })?
            .map_err(receive_commit_error)?;
        }
        after = page.items.last().map(|file| file.file_index);
        if !page.has_more {
            break;
        }
    }
    Ok(())
}

async fn verify_receive_snapshot(
    state: &HttpState,
    hash: &hash_pool::HashJobPermit,
    task_id: &TaskId,
    snapshot: &Path,
    expected_files: u64,
    expected_size: u64,
    expected_digest: &ContentDigest,
) -> Result<(), TransferCommitError> {
    let mut after_path = None;
    let mut verified = 0_u64;
    let mut digest = ContentDigestBuilder::new();
    loop {
        let page = state
            .registry
            .lock()
            .await
            .task_file_page(task_id, after_path.as_deref(), MAX_REMOTE_PAGE_ITEMS)
            .map_err(|error| commit_registry_error(&error))?;
        if page.items.is_empty() {
            break;
        }
        let files = page
            .items
            .iter()
            .map(|item| item.manifest.clone())
            .collect::<Vec<_>>();
        for file in &files {
            digest
                .push(&receive_digest_file(file, verified)?)
                .map_err(|error| TransferCommitError {
                    code: ErrorCode::IntegrityError,
                    message: error.to_string(),
                })?;
            verified = verified.checked_add(1).ok_or_else(|| TransferCommitError {
                code: ErrorCode::IntegrityError,
                message: "receive manifest file count overflow".to_owned(),
            })?;
        }
        let path = snapshot.to_path_buf();
        hash.spawn_blocking(move || v1_commit::verify_snapshot_page(&path, &files, || false))
            .await
            .map_err(|error| TransferCommitError {
                code: ErrorCode::InternalError,
                message: format!("receive verification worker stopped: {error}"),
            })?
            .map_err(|error| commit_filesystem_error(&error))?;
        after_path = page
            .items
            .last()
            .map(|item| item.manifest.relative_path.clone());
        if !page.has_more {
            break;
        }
    }
    digest
        .finish(expected_files, expected_size, Some(expected_digest))
        .map_err(|error| TransferCommitError {
            code: ErrorCode::IntegrityError,
            message: error.to_string(),
        })?;
    let snapshot = snapshot.to_path_buf();
    let actual = hash
        .spawn_blocking(move || v1_commit::snapshot_file_count(&snapshot, || false))
        .await
        .map_err(|error| TransferCommitError {
            code: ErrorCode::InternalError,
            message: format!("receive file counter stopped: {error}"),
        })?
        .map_err(|error| commit_filesystem_error(&error))?;
    if verified != expected_files || actual != expected_files {
        return Err(TransferCommitError {
            code: ErrorCode::IntegrityError,
            message: format!(
                "receive snapshot file count differs from manifest: expected {expected_files}, verified {verified}, actual {actual}"
            ),
        });
    }
    Ok(())
}

fn receive_digest_file(
    file: &ManifestFile,
    file_index: u64,
) -> Result<RemoteManifestFile, TransferCommitError> {
    let size_bytes = file.size_bytes.ok_or_else(|| TransferCommitError {
        code: ErrorCode::IntegrityError,
        message: "receive manifest has an unknown file size".to_owned(),
    })?;
    let sha256 = file
        .checksum_value
        .as_ref()
        .filter(|_| file.checksum_kind == ChecksumKind::Sha256)
        .ok_or_else(|| TransferCommitError {
            code: ErrorCode::IntegrityError,
            message: "receive manifest is missing its SHA-256".to_owned(),
        })?;
    Ok(RemoteManifestFile {
        file_index,
        relative_path: file.relative_path.clone(),
        size_bytes,
        sha256: sha256.clone(),
    })
}

async fn transfer_status_document(
    state: &HttpState,
    transfer: TransferRecord,
    after: Option<u64>,
) -> Result<TransferStatusResponse, Response> {
    let (offsets, task) = {
        let registry = state.registry.lock().await;
        // Partial manifest rows are not a durable upload checkpoint until the manifest freezes.
        let offsets = if transfer.lifecycle_state == TransferLifecycleState::AwaitingManifest {
            TransferOffsetPage {
                items: Vec::new(),
                has_more: false,
            }
        } else {
            registry
                .transfer_offset_page(&transfer.transfer_id, after, MAX_REMOTE_PAGE_ITEMS)
                .map_err(|error| registry_http_error(&error))?
        };
        let task = transfer
            .current_receive_task_id
            .as_ref()
            .map(|task_id| registry.task(task_id))
            .transpose()
            .map_err(|error| registry_http_error(&error))?;
        (offsets, task)
    };
    let state_name = match transfer.lifecycle_state {
        TransferLifecycleState::AwaitingManifest => "awaiting_manifest",
        TransferLifecycleState::Active => "receiving",
        TransferLifecycleState::CommitDecided => match task.as_ref() {
            Some(task) if task.status == TaskStatus::Failed => "failed",
            Some(task) if task.progress_phase.as_deref() == Some("committing") => "committing",
            _ => "verifying",
        },
        TransferLifecycleState::Completed => "completed",
        TransferLifecycleState::Canceled => "canceled",
        TransferLifecycleState::Expired => "expired",
    };
    let receipt = match transfer.lifecycle_state {
        TransferLifecycleState::Completed => Some(TransferReceiptResponse {
            operation_id: transfer.operation_id.clone(),
            receive_task_id: transfer.receipt_task_id.clone().ok_or_else(|| {
                registry_http_error(&RegistryError::InvalidData(
                    "completed transfer has no receipt task".to_owned(),
                ))
            })?,
            model_id: transfer.receipt_model_id.clone().ok_or_else(|| {
                registry_http_error(&RegistryError::InvalidData(
                    "completed transfer has no receipt model".to_owned(),
                ))
            })?,
            content_digest: transfer.content_digest.clone(),
            committed_at: transfer.receipt_committed_at.clone().ok_or_else(|| {
                registry_http_error(&RegistryError::InvalidData(
                    "completed transfer has no receipt timestamp".to_owned(),
                ))
            })?,
        }),
        _ => None,
    };
    let error = transfer.error_code.as_deref().map(|code| {
        let known = ErrorCode::ALL
            .iter()
            .copied()
            .find(|candidate| candidate.as_str() == code);
        json!({
            "api_version": "1",
            "error": {
                "code": code,
                "message": transfer.error_message.as_deref().unwrap_or("receive transfer failed"),
                "retryable": known.is_some_and(ErrorCode::default_retryable),
                "retry_after_seconds": null,
                "details": {},
            }
        })
    });
    let next_cursor = offsets
        .has_more
        .then(|| offsets.items.last().map(|file| file.file_index.to_string()))
        .flatten();
    Ok(TransferStatusResponse {
        api_version: "1".to_owned(),
        transfer_id: transfer.transfer_id,
        operation_id: transfer.operation_id,
        state: state_name.to_owned(),
        receive_task_id: transfer.current_receive_task_id,
        durable_offsets: offsets
            .items
            .into_iter()
            .map(|file| TransferOffsetResponse {
                file_index: file.file_index,
                durable_offset: file.durable_offset,
                completed: file.completed,
            })
            .collect(),
        next_cursor,
        receipt,
        expires_at: transfer.expires_at,
        error,
    })
}

async fn consume_upload_body(
    body: &mut Body,
    expected_length: u64,
    cancellation: &ExportStreamRegistration,
    mut writer: Option<&mut v1_receive::ChunkWriter>,
) -> Result<String, Response> {
    let mut received = 0_u64;
    let mut digest = Sha256::new();
    loop {
        let data = tokio::select! {
            result = timeout(STREAM_STALL_TIMEOUT, next_upload_data(body)) => {
                match result {
                    Ok(Ok(data)) => data,
                    Ok(Err(response)) => return Err(response),
                    Err(_) => return Err(transfer_stall_response()),
                }
            }
            () = cancellation.canceled() => return Err(auth_revoked_response()),
        };
        let Some(mut data) = data else {
            break;
        };
        received = received
            .checked_add(u64::try_from(data.len()).expect("body frame length fits u64"))
            .filter(|total| *total <= expected_length)
            .ok_or_else(|| invalid_transfer_response("chunk body exceeds declared length"))?;
        while !data.is_empty() {
            let bytes = data
                .split_to(data.len().min(v1_receive::RECEIVE_BUFFER_BYTES))
                .to_vec();
            digest.update(&bytes);
            if let Some(writer) = writer.as_deref_mut() {
                tokio::select! {
                    result = timeout(STREAM_STALL_TIMEOUT, writer.write_buffer(bytes)) => {
                        match result {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => return Err(receive_http_error(&error)),
                            Err(_) => return Err(transfer_stall_response()),
                        }
                    }
                    () = cancellation.canceled() => return Err(auth_revoked_response()),
                }
            }
        }
    }
    if received != expected_length {
        return Err(invalid_transfer_response(
            "chunk body ended before its declared length",
        ));
    }
    Ok(format!("{:x}", digest.finalize()))
}

async fn next_upload_data(body: &mut Body) -> Result<Option<Bytes>, Response> {
    loop {
        let Some(frame) = body.frame().await else {
            return Ok(None);
        };
        let frame = frame.map_err(|error| {
            invalid_transfer_response(&format!("cannot read upload body: {error}"))
        })?;
        let data = frame.into_data().map_err(|_| {
            invalid_transfer_response("upload body contains unexpected HTTP trailers")
        })?;
        if !data.is_empty() {
            return Ok(Some(data));
        }
    }
}

#[allow(clippy::result_large_err)]
fn parse_chunk_headers(headers: &HeaderMap) -> Result<(u64, u64, String), Response> {
    let integer = |name: &'static str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty() && !value.starts_with('+'))
            .and_then(|value| value.parse::<u64>().ok())
    };
    let Some(offset) = integer("modelship-offset") else {
        return Err(invalid_transfer_response("invalid ModelShip-Offset header"));
    };
    let Some(length) = integer("modelship-length") else {
        return Err(invalid_transfer_response("invalid ModelShip-Length header"));
    };
    let hash = headers
        .get("modelship-chunk-sha256")
        .and_then(|value| value.to_str().ok())
        .filter(|value| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        })
        .map(str::to_owned)
        .ok_or_else(|| invalid_transfer_response("invalid ModelShip-Chunk-SHA256 header"))?;
    if length == 0 || length > v1_receive::MAX_CHUNK_BYTES {
        return Err(invalid_transfer_response("invalid transfer chunk length"));
    }
    if headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        != Some(length)
        || headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            != Some("application/octet-stream")
    {
        return Err(invalid_transfer_response(
            "chunk Content-Length or Content-Type is invalid",
        ));
    }
    Ok((offset, length, hash))
}

async fn owned_transfer(
    state: &HttpState,
    transfer_id: &TransferId,
    owner: &NodeId,
) -> Result<TransferRecord, Response> {
    let transfer = state
        .registry
        .lock()
        .await
        .transfer(transfer_id)
        .map_err(|error| registry_http_error(&error))?
        .ok_or_else(transfer_ownership_response)?;
    if &transfer.owner_node_id != owner {
        return Err(transfer_ownership_response());
    }
    if transfer.lifecycle_state == TransferLifecycleState::Expired {
        return Err(transfer_expired_response(transfer_id));
    }
    Ok(transfer)
}

async fn acquire_operation_lock(
    state: &HttpState,
    operation_id: &OperationId,
) -> tokio::sync::OwnedMutexGuard<()> {
    operation_lock(state, operation_id).await.lock_owned().await
}

async fn operation_lock(state: &HttpState, operation_id: &OperationId) -> Arc<Mutex<()>> {
    let mut locks = state.operation_locks.lock().await;
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(operation_id).and_then(Weak::upgrade) {
        lock
    } else {
        let lock = Arc::new(Mutex::new(()));
        locks.insert(operation_id.clone(), Arc::downgrade(&lock));
        lock
    }
}

pub(super) async fn acquire_receive_peer_slot(
    state: &HttpState,
    peer: &NodeId,
) -> Option<OwnedSemaphorePermit> {
    let semaphore = {
        let mut peers = state.receive_peer_slots.lock().await;
        peers.retain(|_, value| value.strong_count() > 0);
        if let Some(semaphore) = peers.get(peer).and_then(Weak::upgrade) {
            semaphore
        } else {
            let semaphore = Arc::new(Semaphore::new(1));
            peers.insert(peer.clone(), Arc::downgrade(&semaphore));
            semaphore
        }
    };
    semaphore.try_acquire_owned().ok()
}

async fn lock_managed_object(
    state: &HttpState,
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

async fn lock_staging(
    state: &HttpState,
    storage_root: &CanonicalPath,
    staging_key: &str,
) -> tokio::sync::OwnedMutexGuard<()> {
    let key = format!("{}\0{}", storage_root.as_str(), staging_key);
    let lock = {
        let mut locks = state.staging_locks.lock().await;
        Arc::clone(locks.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
    };
    lock.lock_owned().await
}

fn receive_staging_key(operation_id: &OperationId) -> String {
    format!("receive-{operation_id}")
}

fn transfer_metadata_reservation(total_files: u64) -> Option<u64> {
    let pages = total_files.div_ceil(MAX_REMOTE_PAGE_ITEMS as u64);
    TRANSFER_METADATA_BASE_BYTES
        .checked_add(total_files.checked_mul(TRANSFER_METADATA_PER_FILE_BYTES)?)?
        .checked_add(pages.checked_mul(TRANSFER_METADATA_PER_PAGE_BYTES)?)
        .map(|bytes| bytes.min(TRANSFER_METADATA_MAX_BYTES))
}

async fn test_commit_gate(transfer_id: &TransferId, phase: &str) -> Result<(), Response> {
    if std::env::var("MODELSHIP_V1_TEST_TRANSFER_COMMIT_GATE").as_deref() != Ok(phase) {
        return Ok(());
    }
    let Some(root) = std::env::var_os("MODELSHIP_V1_TEST_TRANSFER_FAULT_DIR") else {
        return Err(test_fault_response(
            "the commit gate has no test fault directory",
        ));
    };
    let root = PathBuf::from(root);
    let entered = root.join(format!("{transfer_id}.{phase}.entered"));
    let release = root.join(format!("{transfer_id}.{phase}.release"));
    fs::write(&entered, b"entered\n")
        .and_then(|()| File::open(&entered)?.sync_all())
        .map_err(|error| {
            test_fault_response(&format!("cannot publish the test commit gate: {error}"))
        })?;
    while !release.is_file() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

fn test_fault_response(message: &str) -> Response {
    http_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::InternalError,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}

#[allow(clippy::result_large_err)]
fn parse_transfer_id(value: &str) -> Result<TransferId, Response> {
    value
        .parse()
        .map_err(|_| invalid_transfer_response("invalid transfer ID"))
}

#[allow(clippy::option_option)]
fn parse_offset_cursor(query: Option<&str>) -> Option<Option<u64>> {
    let Some(query) = query else {
        return Some(None);
    };
    if query.is_empty() {
        return Some(None);
    }
    let (name, value) = query.split_once('=')?;
    if name != "cursor"
        || value.is_empty()
        || value.starts_with('+')
        || (value.len() > 1 && value.starts_with('0'))
    {
        return None;
    }
    value.parse().ok().map(Some)
}

fn chunk_ack_response(
    transfer_id: &TransferId,
    file: &modelship_core::v1::registry::TransferFileRecord,
    replayed: bool,
) -> ChunkAckResponse {
    ChunkAckResponse {
        api_version: "1".to_owned(),
        transfer_id: transfer_id.clone(),
        file_index: file.file_index,
        durable_offset: file.durable_offset,
        completed: file.completed,
        replayed,
    }
}

fn transfer_registry_error(error: &RegistryError) -> Response {
    match error {
        RegistryError::InvalidData(message)
            if message.contains("another client node")
                || message.contains("another authenticated session") =>
        {
            transfer_ownership_response()
        }
        RegistryError::InvalidData(message) if message.contains("operation limit") => http_error(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::TransferOperationLimit,
            "The unfinished remote operation limit has been reached.",
            true,
            Some(1),
            BTreeMap::new(),
        ),
        RegistryError::InvalidData(message)
            if message.contains("offset conflict")
                || message.contains("index order")
                || message.contains("durable offset") =>
        {
            http_error(
                StatusCode::CONFLICT,
                ErrorCode::TransferOffsetConflict,
                message,
                false,
                None,
                BTreeMap::new(),
            )
        }
        RegistryError::InvalidData(message)
            if message.contains("manifest") || message.contains("page") =>
        {
            transfer_manifest_response(message)
        }
        RegistryError::InvalidData(message)
            if message.contains("idempotency") || message.contains("operation ID") =>
        {
            http_error(
                StatusCode::CONFLICT,
                ErrorCode::StateConflict,
                message,
                false,
                None,
                BTreeMap::new(),
            )
        }
        RegistryError::InvalidData(message)
            if message == "only an active transfer can decide commit" =>
        {
            http_error(
                StatusCode::CONFLICT,
                ErrorCode::StateConflict,
                message,
                false,
                None,
                BTreeMap::new(),
            )
        }
        RegistryError::InvalidData(message)
            if message == "transfer commit requires every declared byte to be durable" =>
        {
            http_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::IntegrityError,
                message,
                false,
                None,
                BTreeMap::new(),
            )
        }
        RegistryError::InvalidData(message) if message.contains("expired") => http_error(
            StatusCode::GONE,
            ErrorCode::TransferExpired,
            message,
            false,
            None,
            BTreeMap::new(),
        ),
        RegistryError::StateConflict(_) => http_error(
            StatusCode::CONFLICT,
            ErrorCode::StateConflict,
            &error.to_string(),
            false,
            None,
            BTreeMap::new(),
        ),
        _ => registry_http_error(error),
    }
}

fn invalid_transfer_response(message: &str) -> Response {
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidArgument,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}

fn transfer_manifest_response(message: &str) -> Response {
    http_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::RemoteManifestInvalid,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}

fn transfer_ownership_response() -> Response {
    http_error(
        StatusCode::FORBIDDEN,
        ErrorCode::SessionOwnershipRequired,
        "The transfer belongs to another client node or authenticated session.",
        false,
        None,
        BTreeMap::new(),
    )
}

fn transfer_expired_response(transfer_id: &TransferId) -> Response {
    let mut details = BTreeMap::new();
    details.insert("transfer_id".to_owned(), json!(transfer_id));
    http_error(
        StatusCode::GONE,
        ErrorCode::TransferExpired,
        "The upload transfer has expired.",
        false,
        None,
        details,
    )
}

fn invalid_transfer_cursor_response() -> Response {
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidCursor,
        "The transfer offset cursor is invalid.",
        false,
        None,
        BTreeMap::new(),
    )
}

fn transfer_offset_response(file_index: u64, requested: u64, durable: u64) -> Response {
    let mut details = BTreeMap::new();
    details.insert("file_index".to_owned(), json!(file_index));
    details.insert("requested_offset".to_owned(), json!(requested));
    details.insert("durable_offset".to_owned(), json!(durable));
    http_error(
        StatusCode::CONFLICT,
        ErrorCode::TransferOffsetConflict,
        "The chunk does not match the durable transfer offset.",
        false,
        None,
        details,
    )
}

fn transfer_busy_response(message: &str) -> Response {
    http_error(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::TransferBusy,
        message,
        true,
        Some(1),
        BTreeMap::new(),
    )
}

fn transfer_storage_response(resource: &str, required: u64, available: u64) -> Response {
    let mut details = BTreeMap::new();
    details.insert("resource".to_owned(), json!(resource));
    details.insert("required_bytes".to_owned(), json!(required));
    details.insert("available_bytes".to_owned(), json!(available));
    http_error(
        StatusCode::INSUFFICIENT_STORAGE,
        ErrorCode::TransferStorageLimit,
        &format!("The transfer does not have enough {resource} space."),
        true,
        None,
        details,
    )
}

fn transfer_stall_response() -> Response {
    http_error(
        StatusCode::REQUEST_TIMEOUT,
        ErrorCode::NetworkError,
        "The upload stream made no progress for 60 seconds.",
        true,
        None,
        BTreeMap::new(),
    )
}

fn receive_integrity_response(message: &str) -> Response {
    http_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::IntegrityError,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}

fn receive_http_error(error: &v1_receive::ReceiveError) -> Response {
    let status = if error.code == ErrorCode::DiskFull {
        StatusCode::INSUFFICIENT_STORAGE
    } else if error.code == ErrorCode::TransferOffsetConflict {
        StatusCode::CONFLICT
    } else {
        StatusCode::UNPROCESSABLE_ENTITY
    };
    http_error(
        status,
        if error.code == ErrorCode::DiskFull {
            ErrorCode::TransferStorageLimit
        } else {
            error.code
        },
        &error.message,
        error.code.default_retryable(),
        None,
        BTreeMap::new(),
    )
}

fn registry_receive_error(error: &RegistryError) -> v1_receive::ReceiveError {
    v1_receive::ReceiveError {
        code: error.code(),
        message: error.to_string(),
    }
}

fn commit_registry_error(error: &RegistryError) -> TransferCommitError {
    TransferCommitError {
        code: error.code(),
        message: error.to_string(),
    }
}

fn commit_filesystem_error(error: &v1_commit::CommitError) -> TransferCommitError {
    let code = match error {
        v1_commit::CommitError::ChecksumMismatch(_)
        | v1_commit::CommitError::SizeMismatch(_)
        | v1_commit::CommitError::MissingFile(_)
        | v1_commit::CommitError::UnexpectedFile(_)
        | v1_commit::CommitError::InvalidFileType(_)
        | v1_commit::CommitError::SymbolicLink(_) => ErrorCode::IntegrityError,
        v1_commit::CommitError::AtomicExchangeUnsupported(_) => ErrorCode::AtomicReplaceUnsupported,
        v1_commit::CommitError::InvalidJournal { .. } => ErrorCode::CommitRecoveryRequired,
        v1_commit::CommitError::Canceled => ErrorCode::StateConflict,
        v1_commit::CommitError::UnsafePath(_) => ErrorCode::PathOutsideRoot,
        v1_commit::CommitError::Io { source, .. }
            if source.raw_os_error() == Some(nix::libc::ENOSPC) =>
        {
            ErrorCode::DiskFull
        }
        v1_commit::CommitError::Io { .. } => ErrorCode::PathNotWritable,
    };
    TransferCommitError {
        code,
        message: error.to_string(),
    }
}

fn receive_commit_error(error: v1_receive::ReceiveError) -> TransferCommitError {
    TransferCommitError {
        code: error.code,
        message: error.message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_metadata_budget_matches_frozen_limits() {
        assert_eq!(transfer_metadata_reservation(1), Some(1_053_696));
        assert_eq!(transfer_metadata_reservation(1_000), Some(2_088_960));
        assert_eq!(transfer_metadata_reservation(100_000), Some(105_050_112));
    }

    #[test]
    fn transfer_cursor_and_chunk_headers_are_closed() {
        assert_eq!(parse_offset_cursor(None), Some(None));
        assert_eq!(parse_offset_cursor(Some("cursor=19")), Some(Some(19)));
        assert_eq!(parse_offset_cursor(Some("cursor=019")), None);
        assert_eq!(parse_offset_cursor(Some("limit=19")), None);

        let mut headers = HeaderMap::new();
        headers.insert("modelship-offset", HeaderValue::from_static("0"));
        headers.insert("modelship-length", HeaderValue::from_static("7"));
        headers.insert(
            "modelship-chunk-sha256",
            HeaderValue::from_str(&"a".repeat(64)).unwrap(),
        );
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("7"));
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        assert_eq!(
            parse_chunk_headers(&headers).unwrap(),
            (0, 7, "a".repeat(64))
        );
        headers.insert("modelship-length", HeaderValue::from_static("8388609"));
        assert!(parse_chunk_headers(&headers).is_err());

        assert_eq!(
            transfer_registry_error(&RegistryError::InvalidData(
                "only an active transfer can decide commit".to_owned(),
            ))
            .status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            transfer_registry_error(&RegistryError::InvalidData(
                "transfer commit requires every declared byte to be durable".to_owned(),
            ))
            .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
}
