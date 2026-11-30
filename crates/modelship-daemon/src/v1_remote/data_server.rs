use super::*;

pub(super) fn router() -> Router<Arc<HttpState>> {
    Router::new()
        .route("/api/v1/exports", post(create_export_handler))
        .route(
            "/api/v1/exports/{export_id}",
            get(export_status_handler).delete(release_export_handler),
        )
        .route(
            "/api/v1/exports/{export_id}/manifest",
            get(export_manifest_handler),
        )
        .route(
            "/api/v1/exports/{export_id}/files/{file_index}",
            get(export_file_handler),
        )
}

pub(super) async fn reconcile_export_lifecycle(state: &Arc<HttpState>) {
    let pending_cleanup = match state
        .registry
        .lock()
        .await
        .exports_pending_staging_cleanup()
    {
        Ok(exports) => exports,
        Err(error) => {
            tracing::warn!(cause = %error, "cannot query exports pending staging cleanup");
            Vec::new()
        }
    };
    for export in pending_cleanup {
        let _ = begin_export_release(state, export).await;
    }
    let expired = match state
        .registry
        .lock()
        .await
        .expired_exports(&now_timestamp())
    {
        Ok(exports) => exports,
        Err(error) => {
            tracing::warn!(cause = %error, "cannot query expired exports");
            Vec::new()
        }
    };
    for export in expired {
        let _ = begin_export_release(state, export).await;
    }
    let exports = match state.registry.lock().await.preparing_exports() {
        Ok(exports) => exports,
        Err(error) => {
            tracing::warn!(cause = %error, "cannot query export preparations to resume");
            return;
        }
    };
    for export in exports {
        spawn_export_job(state, export).await;
    }
}

async fn spawn_export_job(state: &Arc<HttpState>, export: ExportRecord) {
    let preparation = Arc::new(ExportPreparation::new());
    {
        let closing = state.closing_exports.lock().await;
        if closing.contains_key(&export.export_id) {
            return;
        }
        let mut preparing = state.preparing_exports.lock().await;
        if preparing.contains_key(&export.export_id) {
            return;
        }
        preparing.insert(export.export_id.clone(), Arc::clone(&preparation));
    }
    let state = Arc::clone(state);
    tokio::spawn(async move {
        let export_id = export.export_id.clone();
        let queue =
            acquire_export_permit(Arc::clone(&state.export_queue_slots), preparation.as_ref())
                .await;
        let job =
            acquire_export_permit(Arc::clone(&state.export_job_slots), preparation.as_ref()).await;
        if queue.is_some() && job.is_some() {
            hash_pool::record_waiter(&format!("export-{export_id}"));
        }
        let hash =
            acquire_export_permit(Arc::clone(&state.hash_job_slots), preparation.as_ref()).await;
        if let (Some(queue), Some(_job), Some(hash)) = (queue, job, hash)
            && !state.export_cancel.load(Ordering::Acquire)
            && !preparation.canceled.load(Ordering::Acquire)
        {
            let hash = hash_pool::HashJobPermit::new(format!("export-{export_id}"), queue, hash);
            let changed_at = now_timestamp();
            let expires_at = format_timestamp(
                OffsetDateTime::now_utc() + time::Duration::hours(EXPORT_LEASE_HOURS),
            );
            if let Err(error) = v1_export::prepare_export(
                &state.registry,
                &state.home,
                &export,
                &hash,
                v1_export::ExportCancellation::new(
                    Arc::clone(&state.export_cancel),
                    Arc::clone(&preparation.canceled),
                ),
                &expires_at,
                &changed_at,
            )
            .await
                && !error.canceled
            {
                tracing::warn!(
                    export_id = %export_id,
                    cause_code = error.code.as_str(),
                    cause = %error.message,
                    "export preparation failed"
                );
                if let Err(persist_error) = state.registry.lock().await.fail_export(
                    &export_id,
                    error.code,
                    &error.message,
                    &now_timestamp(),
                ) {
                    tracing::error!(
                        export_id = %export_id,
                        cause = %persist_error,
                        "cannot persist export preparation failure"
                    );
                }
            }
        }
        preparation.finished.send_replace(true);
        state.preparing_exports.lock().await.remove(&export_id);
    });
}

async fn acquire_export_permit(
    semaphore: Arc<Semaphore>,
    preparation: &ExportPreparation,
) -> Option<OwnedSemaphorePermit> {
    let mut canceled = preparation.cancel_signal.subscribe();
    if preparation.canceled.load(Ordering::Acquire) {
        return None;
    }
    tokio::select! {
        permit = semaphore.acquire_owned() => permit.ok(),
        changed = canceled.changed() => {
            let _ = changed;
            None
        }
    }
}

async fn cancel_export_preparation(state: &HttpState, export_id: &ExportId) {
    let preparation = state.preparing_exports.lock().await.get(export_id).cloned();
    let Some(preparation) = preparation else {
        return;
    };
    let mut finished = preparation.finished.subscribe();
    preparation.cancel();
    if !*finished.borrow() {
        let _ = finished.changed().await;
    }
}

async fn begin_export_release(state: &Arc<HttpState>, export: ExportRecord) -> Arc<ExportClose> {
    let close = Arc::new(ExportClose::new());
    {
        let mut closing = state.closing_exports.lock().await;
        if let Some(existing) = closing.get(&export.export_id) {
            return Arc::clone(existing);
        }
        closing.insert(export.export_id.clone(), Arc::clone(&close));
    }
    let state = Arc::clone(state);
    let worker_close = Arc::clone(&close);
    tokio::spawn(async move {
        let export_id = export.export_id.clone();
        state
            .active_export_streams
            .cancel_export_and_wait(&export_id)
            .await;
        cancel_export_preparation(&state, &export_id).await;
        let release = state.registry.lock().await.release_export(
            &export_id,
            &export.owner_node_id,
            &now_timestamp(),
        );
        let result = match release {
            Ok(released) => match v1_export::cleanup_export_staging(&released).await {
                Ok(()) => state
                    .registry
                    .lock()
                    .await
                    .complete_export_staging_cleanup(&export_id, &now_timestamp())
                    .map(|_| ())
                    .map_err(|error| ExportCloseFailure {
                        code: error.code(),
                        message: error.to_string(),
                    }),
                Err(error) => Err(ExportCloseFailure {
                    code: error.code,
                    message: error.message,
                }),
            },
            Err(error) => Err(ExportCloseFailure {
                code: error.code(),
                message: error.to_string(),
            }),
        };
        if let Err(error) = &result {
            tracing::warn!(
                export_id = %export_id,
                cause_code = error.code.as_str(),
                cause = %error.message,
                "export release or staging cleanup remains incomplete"
            );
        }
        worker_close.result.send_replace(Some(result));
        state.closing_exports.lock().await.remove(&export_id);
    });
    close
}

async fn release_export_and_wait(
    state: &Arc<HttpState>,
    export: ExportRecord,
) -> Result<ExportRecord, ExportCloseFailure> {
    let export_id = export.export_id.clone();
    let owner = export.owner_node_id.clone();
    let close = begin_export_release(state, export).await;
    let mut result = close.result.subscribe();
    let pending = result.borrow().is_none();
    if pending && result.changed().await.is_err() {
        return Err(ExportCloseFailure {
            code: ErrorCode::InternalError,
            message: "export cleanup stopped without a durable result".to_owned(),
        });
    }
    if let Some(Err(error)) = result.borrow().clone() {
        return Err(error);
    }
    state
        .registry
        .lock()
        .await
        .export_for_owner(&export_id, &owner)
        .map_err(|error| ExportCloseFailure {
            code: error.code(),
            message: error.to_string(),
        })?
        .ok_or_else(|| ExportCloseFailure {
            code: ErrorCode::InternalError,
            message: format!("released export {export_id} is not readable"),
        })
}

#[allow(clippy::too_many_lines)]
async fn create_export_handler(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async move {
        let headers = request.headers().clone();
        let session = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let request: CreateExportRequest =
            match decode_control_json(request, "export create request").await {
                Ok(request) => request,
                Err(response) => return response,
            };
        if request.idempotency_key.is_empty() || request.idempotency_key.len() > 128 {
            return invalid_export_request_response("invalid export idempotency key");
        }

        let now = now_timestamp();
        let expires_at =
            format_timestamp(OffsetDateTime::now_utc() + time::Duration::hours(EXPORT_LEASE_HOURS));
        let create = {
            let registry = state.registry.lock().await;
            let model = match registry.model(&request.model_id) {
                Ok(model) => model,
                Err(RegistryError::ModelNotFound(_)) => {
                    return export_model_not_found_response();
                }
                Err(error) => return registry_http_error(&error),
            };
            let (staging_root, staging_key) = if model.ownership == Ownership::External {
                let Some(latest_task_id) = model.latest_task_id.as_ref() else {
                    return registry_http_error(&RegistryError::InvalidData(
                        "external export model has no acquisition task".to_owned(),
                    ));
                };
                let input = match registry.task_input(latest_task_id) {
                    Ok(input) => input,
                    Err(error) => return registry_http_error(&error),
                };
                let root = match input {
                    TaskInput::Pull { storage_root, .. }
                    | TaskInput::Import { storage_root, .. } => storage_root,
                    TaskInput::ModelshipPull(details) => details.storage_root,
                    TaskInput::ModelshipPush(details) => details.storage_root,
                    TaskInput::ModelshipReceive(details) => details.storage_root,
                };
                let mut digest = Sha256::new();
                digest.update(b"modelship-export-staging-v1\0");
                digest.update(session.client_node_id.as_str().as_bytes());
                digest.update([0]);
                digest.update(request.idempotency_key.as_bytes());
                (Some(root), Some(format!("export-{:x}", digest.finalize())))
            } else {
                (None, None)
            };
            CreateExport {
                owner_node_id: session.client_node_id.clone(),
                idempotency_key: request.idempotency_key.clone(),
                local_task_id: None,
                preparation_generation: 1,
                source_model_id: request.model_id.clone(),
                expected_content_digest: request.expected_content_digest.clone(),
                staging_root,
                staging_key,
                lease_expires_at: expires_at,
                created_at: now,
            }
        };
        let (export, _) = match state
            .registry
            .lock()
            .await
            .create_or_get_export_with_capacity(&create, |claims| {
                crate::v1_storage::check_capacity(&state.home, claims)
            }) {
            Ok(result) => result,
            Err(error) => return create_export_registry_error(&error),
        };
        if state
            .closing_exports
            .lock()
            .await
            .contains_key(&export.export_id)
        {
            return export_expired_response(&export.export_id);
        }
        if export_is_expired(&export) {
            let export_id = export.export_id.clone();
            let _ = begin_export_release(&state, export).await;
            return export_expired_response(&export_id);
        }
        if export.state == ExportState::Preparing {
            spawn_export_job(&state, export.clone()).await;
        }
        let status = if export.state == ExportState::Preparing {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        };
        (status, Json(export_status_response(export))).into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn export_status_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(export_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let Some(_permit) = acquire_status_control_slot(&state) else {
        return control_capacity_response();
    };
    let operation = async {
        let session = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let Ok(export_id) = export_id.parse::<ExportId>() else {
            return invalid_export_request_response("invalid export ID");
        };
        let export = match owned_export(&state, &export_id, &session.client_node_id).await {
            Ok(export) => export,
            Err(response) => return response,
        };
        if state.closing_exports.lock().await.contains_key(&export_id) {
            return export_expired_response(&export_id);
        }
        if export_is_expired(&export) {
            let _ = begin_export_release(&state, export).await;
            return export_expired_response(&export_id);
        }
        let export = match renew_active_export(&state, export).await {
            Ok(export) => export,
            Err(response) => return response,
        };
        Json(export_status_response(export)).into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn release_export_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(export_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let Some(_permit) = acquire_status_control_slot(&state) else {
        return control_capacity_response();
    };
    let operation = async {
        let session = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let Ok(export_id) = export_id.parse::<ExportId>() else {
            return invalid_export_request_response("invalid export ID");
        };
        let export = match owned_export(&state, &export_id, &session.client_node_id).await {
            Ok(export) => export,
            Err(response) => return response,
        };
        let export = match release_export_and_wait(&state, export).await {
            Ok(export) => export,
            Err(error) => return export_cleanup_conflict_response(&export_id, &error),
        };
        Json(export_status_response(export)).into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

async fn export_manifest_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath(export_id): AxumPath<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let Ok(_permit) = Arc::clone(&state.control_slots).try_acquire_owned() else {
        return control_capacity_response();
    };
    let operation = async {
        let session = match authorize_catalog_request(&state, &headers).await {
            Ok(session) => session,
            Err(response) => return response,
        };
        let Ok(export_id) = export_id.parse::<ExportId>() else {
            return invalid_export_request_response("invalid export ID");
        };
        let Some(page_index) = parse_manifest_cursor(uri.query()) else {
            return invalid_manifest_cursor_response();
        };
        let export = match owned_export(&state, &export_id, &session.client_node_id).await {
            Ok(export) => export,
            Err(response) => return response,
        };
        if state.closing_exports.lock().await.contains_key(&export_id) {
            return export_expired_response(&export_id);
        }
        if export_is_expired(&export) {
            let _ = begin_export_release(&state, export).await;
            return export_expired_response(&export_id);
        }
        if export.state != ExportState::Ready {
            return export_not_ready_response(export.state);
        }
        let page = match state.registry.lock().await.export_manifest_page(
            &export_id,
            &session.client_node_id,
            page_index,
        ) {
            Ok(Some(page)) => page,
            Ok(None) => return invalid_manifest_cursor_response(),
            Err(error) => return registry_http_error(&error),
        };
        if let Err(response) = renew_active_export(&state, export).await {
            return response;
        }
        Json(page).into_response()
    };
    timeout(CONTROL_REQUEST_TIMEOUT, operation)
        .await
        .unwrap_or_else(|_| control_timeout_response())
}

#[allow(clippy::too_many_lines)]
async fn export_file_handler(
    State(state): State<Arc<HttpState>>,
    AxumPath((export_id, file_index)): AxumPath<(String, u64)>,
    Extension(connection): Extension<ConnectionAbort>,
    headers: HeaderMap,
) -> Response {
    let session = match authorize_catalog_request(&state, &headers).await {
        Ok(session) => session,
        Err(response) => return response,
    };
    let Ok(export_id) = export_id.parse::<ExportId>() else {
        return invalid_export_request_response("invalid export ID");
    };
    let Ok(global_permit) = Arc::clone(&state.export_stream_slots).try_acquire_owned() else {
        return export_busy_response();
    };
    let Some(peer_permit) = acquire_export_peer_slot(&state, &session.client_node_id).await else {
        return export_busy_response();
    };
    let export = match owned_export(&state, &export_id, &session.client_node_id).await {
        Ok(export) => export,
        Err(response) => return response,
    };
    let closing = state.closing_exports.lock().await;
    if closing.contains_key(&export_id) {
        return export_expired_response(&export_id);
    }
    if export_is_expired(&export) {
        drop(closing);
        let _ = begin_export_release(&state, export).await;
        return export_expired_response(&export_id);
    }
    if export.state != ExportState::Ready {
        return export_not_ready_response(export.state);
    }
    let (file, root) = {
        let registry = state.registry.lock().await;
        let file = match registry.export_file(&export_id, &session.client_node_id, file_index) {
            Ok(Some(file)) => file,
            Ok(None) => return range_error_response(file_index, 0, 0),
            Err(error) => return registry_http_error(&error),
        };
        let root = if let (Some(staging_root), Some(staging_key)) =
            (export.staging_root.as_ref(), export.staging_key.as_deref())
        {
            staging_root
                .as_path()
                .join(".modelship-staging-v1")
                .join(staging_key)
                .join("export")
        } else {
            match registry.model(&export.source_model_id) {
                Ok(model) => model.final_path.as_path().to_path_buf(),
                Err(error) => return registry_http_error(&error),
            }
        };
        (file, root)
    };
    let etag = format!("\"sha256:{}\"", file.sha256);
    let (offset, partial) = match requested_file_range(&headers, &etag, file.size_bytes, file_index)
    {
        Ok(range) => range,
        Err(response) => return response,
    };
    let length = file.size_bytes.saturating_sub(offset);
    let source = match open_export_file(&root, &file.relative_path, file.size_bytes, offset) {
        Ok(source) => source,
        Err(response) => return response,
    };
    if let Err(response) = renew_active_export(&state, export).await {
        return response;
    }
    test_export_registration_gate(&export_id).await;
    let auth_epoch = state.auth_epoch.lock().await;
    match authorize_catalog_request_without_epoch(&state, &headers).await {
        Ok(current) if current.session_id == session.session_id => {}
        Ok(_) => return auth_revoked_response(),
        Err(response) => return response,
    }
    let cancellation = state.active_export_streams.register_export(
        &session.session_id,
        Some(export_id.clone()),
        Some(connection.clone()),
    );
    let global_permit = Arc::new(global_permit);
    let peer_permit = Arc::new(peer_permit);
    if !connection
        .0
        .attach(&export_id, &cancellation, &global_permit, &peer_permit)
    {
        return export_busy_response();
    }
    drop(auth_epoch);
    drop(closing);
    let body = Body::new(ExportFileBody {
        reader: Some(source),
        pending_read: None,
        remaining: length,
        buffer: vec![0_u8; STREAM_BUFFER_SIZE],
        cancellation,
        global_permit,
        peer_permit,
    });
    let mut response = Response::new(body);
    *response.status_mut() = if partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    // Bound the file stream to this driver, including TLS's final buffered writes.
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    response.headers_mut().insert(
        header::ETAG,
        HeaderValue::from_str(&etag).expect("validated SHA-256 ETag is an HTTP header"),
    );
    response
        .headers_mut()
        .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&length.to_string()).expect("file length is an HTTP header"),
    );
    if partial {
        let end = file.size_bytes.saturating_sub(1);
        let content_range = format!("bytes {offset}-{end}/{}", file.size_bytes);
        response.headers_mut().insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&content_range).expect("validated range is an HTTP header"),
        );
    }
    response
}

pub(super) fn acquire_status_control_slot(state: &HttpState) -> Option<OwnedSemaphorePermit> {
    Arc::clone(&state.control_slots)
        .try_acquire_owned()
        .or_else(|_| Arc::clone(&state.reserved_control_slots).try_acquire_owned())
        .ok()
}

async fn test_export_registration_gate(export_id: &ExportId) {
    let Some(root) = std::env::var_os("MODELSHIP_V1_TEST_EXPORT_STREAM_DIR").map(PathBuf::from)
    else {
        return;
    };
    if !root.join("hold-registration").is_file() {
        return;
    }
    let _ = fs::write(
        root.join(format!("{export_id}.registration.entered")),
        "entered",
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while !root
        .join(format!("{export_id}.registration.release"))
        .is_file()
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(super) async fn acquire_export_peer_slot(
    state: &HttpState,
    peer: &NodeId,
) -> Option<OwnedSemaphorePermit> {
    let semaphore = {
        let mut peers = state.export_peer_slots.lock().await;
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

async fn owned_export(
    state: &HttpState,
    export_id: &ExportId,
    owner: &NodeId,
) -> Result<ExportRecord, Response> {
    match state
        .registry
        .lock()
        .await
        .export_for_owner(export_id, owner)
    {
        Ok(Some(export)) => Ok(export),
        Ok(None) => Err(export_ownership_response()),
        Err(error) => Err(registry_http_error(&error)),
    }
}

async fn renew_active_export(
    state: &HttpState,
    export: ExportRecord,
) -> Result<ExportRecord, Response> {
    if !matches!(export.state, ExportState::Preparing | ExportState::Ready) {
        return Ok(export);
    }
    let expires_at =
        format_timestamp(OffsetDateTime::now_utc() + time::Duration::hours(EXPORT_LEASE_HOURS));
    state
        .registry
        .lock()
        .await
        .renew_export_lease(
            &export.export_id,
            &export.owner_node_id,
            &expires_at,
            &now_timestamp(),
        )
        .map_err(|error| registry_http_error(&error))
}

fn export_status_response(export: ExportRecord) -> ExportStatusResponse {
    let visible_content_digest = matches!(export.state, ExportState::Ready | ExportState::Released)
        .then(|| export.content_digest.clone())
        .flatten();
    let error = export.error_code.as_deref().map(|code| {
        let known = ErrorCode::ALL
            .iter()
            .copied()
            .find(|candidate| candidate.as_str() == code);
        json!({
            "api_version": "1",
            "error": {
                "code": code,
                "message": export.error_message.as_deref().unwrap_or("export preparation failed"),
                "retryable": known.is_some_and(ErrorCode::default_retryable),
                "retry_after_seconds": null,
                "details": {},
            }
        })
    });
    ExportStatusResponse {
        api_version: "1".to_owned(),
        export_id: export.export_id,
        state: export.state,
        model_id: export.source_model_id,
        content_digest: visible_content_digest,
        file_count: export.file_count,
        size_bytes: export.size_bytes,
        progress: ExportProgressResponse {
            bytes_total: export.size_bytes,
            bytes_completed: export.progress_bytes,
            files_total: export.file_count,
            files_completed: export.progress_files,
        },
        expires_at: export.lease_expires_at,
        error,
    }
}

fn export_is_expired(export: &ExportRecord) -> bool {
    matches!(export.state, ExportState::Preparing | ExportState::Ready)
        && OffsetDateTime::parse(&export.lease_expires_at, &Rfc3339)
            .is_ok_and(|expires| expires <= OffsetDateTime::now_utc())
}

fn parse_manifest_cursor(query: Option<&str>) -> Option<u32> {
    let Some(query) = query else {
        return Some(0);
    };
    if query.is_empty() {
        return Some(0);
    }
    let (name, value) = query.split_once('=')?;
    if name != "cursor"
        || value.is_empty()
        || value.starts_with('+')
        || (value.len() > 1 && value.starts_with('0'))
    {
        return None;
    }
    value.parse().ok()
}

#[allow(clippy::result_large_err)]
fn requested_file_range(
    headers: &HeaderMap,
    etag: &str,
    size_bytes: u64,
    file_index: u64,
) -> Result<(u64, bool), Response> {
    let Some(range) = headers.get(header::RANGE) else {
        return Ok((0, false));
    };
    let range = range
        .to_str()
        .ok()
        .and_then(|value| value.strip_prefix("bytes="))
        .and_then(|value| value.strip_suffix('-'))
        .filter(|value| !value.is_empty() && !value.starts_with('+'))
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| range_error_response(file_index, 0, size_bytes))?;
    if headers
        .get(header::IF_RANGE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value != etag)
    {
        return Ok((0, false));
    }
    if range >= size_bytes {
        return Err(range_error_response(file_index, range, size_bytes));
    }
    Ok((range, true))
}

#[allow(clippy::result_large_err)]
fn open_export_file(
    root: &Path,
    relative_path: &str,
    expected_size: u64,
    offset: u64,
) -> Result<File, Response> {
    v1_export::open_export_file(root, relative_path, expected_size, offset)
        .map_err(|_| integrity_response("export file cannot be opened safely"))
}

fn create_export_registry_error(error: &RegistryError) -> Response {
    match error {
        RegistryError::ModelNotFound(_) => export_model_not_found_response(),
        RegistryError::LocalContentChanged(_) => http_error(
            StatusCode::CONFLICT,
            ErrorCode::SourceChanged,
            "The requested model content no longer matches the expected digest.",
            false,
            None,
            BTreeMap::new(),
        ),
        RegistryError::InvalidData(message) if message.contains("operation limit") => http_error(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::TransferOperationLimit,
            "The unfinished export operation limit has been reached.",
            true,
            Some(1),
            BTreeMap::new(),
        ),
        RegistryError::InvalidData(message) if message.contains("idempotency key") => http_error(
            StatusCode::CONFLICT,
            ErrorCode::StateConflict,
            "The export idempotency key is bound to different parameters.",
            false,
            None,
            BTreeMap::new(),
        ),
        _ => registry_http_error(error),
    }
}

fn invalid_export_request_response(message: &str) -> Response {
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidArgument,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}

fn export_model_not_found_response() -> Response {
    http_error(
        StatusCode::NOT_FOUND,
        ErrorCode::ModelNotFound,
        "The requested model is not available for export.",
        false,
        None,
        BTreeMap::new(),
    )
}

fn export_ownership_response() -> Response {
    http_error(
        StatusCode::FORBIDDEN,
        ErrorCode::SessionOwnershipRequired,
        "The export belongs to another authenticated client node.",
        false,
        None,
        BTreeMap::new(),
    )
}

fn export_expired_response(export_id: &ExportId) -> Response {
    let mut details = BTreeMap::new();
    details.insert("export_id".to_owned(), json!(export_id));
    http_error(
        StatusCode::GONE,
        ErrorCode::TransferExpired,
        "The export lease has expired.",
        false,
        None,
        details,
    )
}

fn invalid_manifest_cursor_response() -> Response {
    http_error(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidCursor,
        "The export manifest cursor is invalid.",
        false,
        None,
        BTreeMap::new(),
    )
}

fn export_cleanup_conflict_response(
    export_id: &ExportId,
    failure: &ExportCloseFailure,
) -> Response {
    tracing::warn!(
        export_id = %export_id,
        cause_code = failure.code.as_str(),
        cause = %failure.message,
        "export staging cleanup remains pending"
    );
    let mut details = BTreeMap::new();
    details.insert("export_id".to_owned(), json!(export_id));
    details.insert("cause_code".to_owned(), json!(failure.code));
    http_error(
        StatusCode::CONFLICT,
        ErrorCode::StateConflict,
        "The export was released, but its staging cleanup remains pending.",
        false,
        None,
        details,
    )
}

fn export_not_ready_response(state: ExportState) -> Response {
    let mut details = BTreeMap::new();
    details.insert("state".to_owned(), json!(state));
    http_error(
        StatusCode::CONFLICT,
        ErrorCode::StateConflict,
        "The export is not ready for data access.",
        state == ExportState::Preparing,
        state.eq(&ExportState::Preparing).then_some(1),
        details,
    )
}

fn export_busy_response() -> Response {
    http_error(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::TransferBusy,
        "The export stream limit has been reached.",
        true,
        Some(1),
        BTreeMap::new(),
    )
}

fn range_error_response(file_index: u64, requested_offset: u64, size_bytes: u64) -> Response {
    let mut details = BTreeMap::new();
    details.insert("file_index".to_owned(), json!(file_index));
    details.insert("requested_offset".to_owned(), json!(requested_offset));
    details.insert("size_bytes".to_owned(), json!(size_bytes));
    http_error(
        StatusCode::RANGE_NOT_SATISFIABLE,
        ErrorCode::TransferRangeNotSatisfiable,
        "The requested offset is outside the immutable export file.",
        false,
        None,
        details,
    )
}

fn integrity_response(message: &str) -> Response {
    http_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::IntegrityError,
        message,
        false,
        None,
        BTreeMap::new(),
    )
}
