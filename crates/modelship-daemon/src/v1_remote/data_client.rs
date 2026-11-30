use super::*;

impl RemoteServer {
    pub(crate) async fn create_modelship_export(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        task_id: &TaskId,
        preparation_generation: u64,
        remote_model_id: &ModelId,
        expected_content_digest: Option<&ContentDigest>,
    ) -> Result<ExportStatusResponse, CliError> {
        let (_, verified, access_token) = self
            .authenticated_remote_for(registry, remote, &["info", "auth", "catalog", "export"])
            .await?;
        let response: ExportStatusResponse = remote_json_request(
            &verified,
            Method::POST,
            "/api/v1/exports",
            Some(&CreateExportRequest {
                idempotency_key: format!("{}:{preparation_generation}", task_id.as_str()),
                model_id: remote_model_id.clone(),
                expected_content_digest: expected_content_digest.cloned(),
            }),
            Some(&access_token),
        )
        .await?;
        export_validation::validate_export_status(
            &response,
            remote_model_id,
            expected_content_digest,
        )?;
        Ok(response)
    }

    pub(crate) async fn modelship_export_status(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        export_id: &ExportId,
        remote_model_id: &ModelId,
        expected_content_digest: Option<&ContentDigest>,
    ) -> Result<ExportStatusResponse, CliError> {
        let (_, verified, access_token) = self
            .authenticated_remote_for(registry, remote, &["info", "auth", "catalog", "export"])
            .await?;
        let response: ExportStatusResponse = remote_json_request::<(), _>(
            &verified,
            Method::GET,
            &format!("/api/v1/exports/{export_id}"),
            None,
            Some(&access_token),
        )
        .await?;
        export_validation::validate_export_status(
            &response,
            remote_model_id,
            expected_content_digest,
        )?;
        Ok(response)
    }

    pub(crate) async fn modelship_export_manifest_page(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        export_id: &ExportId,
        page_index: u32,
    ) -> Result<RemoteManifestPage, CliError> {
        let (_, verified, access_token) = self
            .authenticated_remote_for(registry, remote, &["info", "auth", "catalog", "export"])
            .await?;
        let page: RemoteManifestPage = remote_json_request::<(), _>(
            &verified,
            Method::GET,
            &format!("/api/v1/exports/{export_id}/manifest?cursor={page_index}"),
            None,
            Some(&access_token),
        )
        .await?;
        page.validate().map_err(|error| {
            remote_error(
                ErrorCode::RemoteManifestInvalid,
                format!("the peer returned an invalid manifest page: {error}"),
            )
        })?;
        if page.operation_id != export_id.to_string() || page.page_index != page_index {
            return Err(remote_error(
                ErrorCode::RemoteManifestInvalid,
                "the manifest page does not match the requested export cursor",
            ));
        }
        Ok(page)
    }

    pub(crate) async fn release_modelship_export(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        export_id: &ExportId,
    ) -> Result<(), CliError> {
        let (_, verified, access_token) = self
            .authenticated_remote_for(registry, remote, &["info", "auth", "catalog", "export"])
            .await?;
        let response: ExportStatusResponse = remote_json_request::<(), _>(
            &verified,
            Method::DELETE,
            &format!("/api/v1/exports/{export_id}"),
            None,
            Some(&access_token),
        )
        .await?;
        if response.api_version != "1"
            || response.export_id != *export_id
            || response.state != ExportState::Released
        {
            return Err(remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer returned an invalid export release response",
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stream_modelship_export_file(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        export_id: &ExportId,
        file_index: u64,
        expected_size: u64,
        expected_sha256: &str,
        offset: u64,
        chunks: mpsc::Sender<Vec<u8>>,
        mut stop: watch::Receiver<Option<modelship_core::v1::domain::TaskStatus>>,
    ) -> Result<(), CliError> {
        if offset > expected_size
            || expected_sha256.len() != 64
            || !expected_sha256
                .bytes()
                .all(|value| value.is_ascii_digit() || matches!(value, b'a'..=b'f'))
        {
            return Err(remote_error(
                ErrorCode::InternalError,
                "invalid persisted download parameters",
            ));
        }
        let (peer, verified, access_token) = self
            .authenticated_remote_for(
                registry,
                remote,
                &["info", "auth", "catalog", "export", "download"],
            )
            .await?;
        let global_permit = tokio::select! {
            permit = Arc::clone(&self.download_slots).acquire_owned() => permit.map_err(|_| {
                remote_error(ErrorCode::InternalError, "download resource pool was closed")
            })?,
            changed = stop.changed() => {
                let _ = changed;
                return Err(remote_error(ErrorCode::StateConflict, "download was canceled"));
            }
        };
        let peer_slots = {
            let mut peers = self.download_peer_slots.lock().await;
            peers.retain(|_, value| value.strong_count() > 0);
            if let Some(slots) = peers.get(&peer.node_id).and_then(Weak::upgrade) {
                slots
            } else {
                let slots = Arc::new(Semaphore::new(1));
                peers.insert(peer.node_id.clone(), Arc::downgrade(&slots));
                slots
            }
        };
        let peer_permit = tokio::select! {
            permit = peer_slots.acquire_owned() => permit.map_err(|_| {
                remote_error(ErrorCode::InternalError, "peer download resource pool was closed")
            })?,
            changed = stop.changed() => {
                let _ = changed;
                return Err(remote_error(ErrorCode::StateConflict, "download was canceled"));
            }
        };
        let result = download_stream::remote_download_stream(
            &verified,
            &peer.node_id,
            &access_token,
            export_id,
            file_index,
            expected_size,
            expected_sha256,
            offset,
            chunks,
            stop,
        )
        .await;
        drop(peer_permit);
        drop(global_permit);
        result
    }

    pub(crate) async fn create_modelship_transfer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        request: &CreateTransferRequest,
    ) -> Result<TransferStatusResponse, CliError> {
        if request.idempotency_key.is_empty()
            || request.idempotency_key.len() > 128
            || request.name.is_empty()
            || request.total_files == 0
            || request.total_files > MAX_REMOTE_FILES
            || request.total_size_bytes > TRANSFER_OPERATION_BYTES_LIMIT
        {
            return Err(remote_error(
                ErrorCode::InternalError,
                "invalid persisted transfer declaration",
            ));
        }
        let (_, verified, access_token) =
            self.authenticated_upload_remote(registry, remote).await?;
        let response: TransferStatusResponse = remote_json_request(
            &verified,
            Method::POST,
            "/api/v1/transfers",
            Some(request),
            Some(&access_token),
        )
        .await?;
        validate_transfer_status(
            &response,
            None,
            &request.operation_id,
            &request.content_digest,
            request.total_files,
            None,
            None,
        )?;
        Ok(response)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn modelship_transfer_status(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        operation_id: &OperationId,
        content_digest: &ContentDigest,
        total_files: u64,
        after: Option<u64>,
        expected_files: Option<&[modelship_core::v1::remote_manifest::RemoteManifestFile]>,
    ) -> Result<TransferStatusResponse, CliError> {
        let (_, verified, access_token) =
            self.authenticated_upload_remote(registry, remote).await?;
        let path = after.map_or_else(
            || format!("/api/v1/transfers/{transfer_id}"),
            |cursor| format!("/api/v1/transfers/{transfer_id}?cursor={cursor}"),
        );
        let response: TransferStatusResponse =
            remote_json_request::<(), _>(&verified, Method::GET, &path, None, Some(&access_token))
                .await?;
        validate_transfer_status(
            &response,
            Some(transfer_id),
            operation_id,
            content_digest,
            total_files,
            after,
            expected_files,
        )?;
        Ok(response)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn upload_modelship_transfer_manifest(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        operation_id: &OperationId,
        content_digest: &ContentDigest,
        total_files: u64,
        page: &RemoteManifestPage,
    ) -> Result<TransferStatusResponse, CliError> {
        page.validate().map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("invalid persisted push manifest page: {error}"),
            )
        })?;
        if page.operation_id != transfer_id.to_string()
            || page.content_digest != *content_digest
            || page.total_files != total_files
        {
            return Err(remote_error(
                ErrorCode::InternalError,
                "push manifest page differs from its persisted transfer",
            ));
        }
        let (_, verified, access_token) =
            self.authenticated_upload_remote(registry, remote).await?;
        let response: TransferStatusResponse = remote_json_request(
            &verified,
            Method::PUT,
            &format!(
                "/api/v1/transfers/{transfer_id}/manifest/{}",
                page.page_index
            ),
            Some(page),
            Some(&access_token),
        )
        .await?;
        validate_transfer_status(
            &response,
            Some(transfer_id),
            operation_id,
            content_digest,
            total_files,
            None,
            None,
        )?;
        Ok(response)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_modelship_transfer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        operation_id: &OperationId,
        content_digest: &ContentDigest,
        total_files: u64,
    ) -> Result<TransferStatusResponse, CliError> {
        self.mutate_modelship_transfer(
            registry,
            remote,
            transfer_id,
            operation_id,
            content_digest,
            total_files,
            "commit",
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn cancel_modelship_transfer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        operation_id: &OperationId,
        content_digest: &ContentDigest,
        total_files: u64,
    ) -> Result<TransferStatusResponse, CliError> {
        self.mutate_modelship_transfer(
            registry,
            remote,
            transfer_id,
            operation_id,
            content_digest,
            total_files,
            "cancel",
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn reclaim_modelship_transfer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        operation_id: &OperationId,
        content_digest: &ContentDigest,
        total_files: u64,
        fresh: bool,
    ) -> Result<TransferStatusResponse, CliError> {
        let reclaim = ReclaimTransferRequest { fresh };
        self.mutate_modelship_transfer(
            registry,
            remote,
            transfer_id,
            operation_id,
            content_digest,
            total_files,
            "reclaim",
            Some(&reclaim),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn mutate_modelship_transfer(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        operation_id: &OperationId,
        content_digest: &ContentDigest,
        total_files: u64,
        action: &str,
        body: Option<&ReclaimTransferRequest>,
    ) -> Result<TransferStatusResponse, CliError> {
        let (_, verified, access_token) =
            self.authenticated_upload_remote(registry, remote).await?;
        let response: TransferStatusResponse = remote_json_request(
            &verified,
            Method::POST,
            &format!("/api/v1/transfers/{transfer_id}/{action}"),
            body,
            Some(&access_token),
        )
        .await?;
        if action == "commit" && inject_commit_response_loss(&self.home, transfer_id)? {
            return Err(remote_error(
                ErrorCode::NetworkError,
                "the destination commit response was lost after it was received",
            ));
        }
        validate_transfer_status(
            &response,
            Some(transfer_id),
            operation_id,
            content_digest,
            total_files,
            None,
            None,
        )?;
        Ok(response)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stream_modelship_transfer_chunk(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
        transfer_id: &TransferId,
        file_index: u64,
        expected_file_size: u64,
        offset: u64,
        length: u64,
        expected_sha256: &str,
        source: File,
        mut stop: watch::Receiver<Option<TaskStatus>>,
    ) -> Result<ChunkAckResponse, CliError> {
        let (peer, verified, access_token) =
            self.authenticated_upload_remote(registry, remote).await?;
        let global_permit = tokio::select! {
            permit = Arc::clone(&self.upload_slots).acquire_owned() => permit.map_err(|_| {
                remote_error(ErrorCode::InternalError, "upload resource pool was closed")
            })?,
            changed = stop.changed() => {
                let _ = changed;
                return Err(remote_error(ErrorCode::StateConflict, "upload was canceled"));
            }
        };
        let peer_slots = {
            let mut peers = self.upload_peer_slots.lock().await;
            peers.retain(|_, value| value.strong_count() > 0);
            if let Some(slots) = peers.get(&peer.node_id).and_then(Weak::upgrade) {
                slots
            } else {
                let slots = Arc::new(Semaphore::new(1));
                peers.insert(peer.node_id.clone(), Arc::downgrade(&slots));
                slots
            }
        };
        let peer_permit = tokio::select! {
            permit = peer_slots.acquire_owned() => permit.map_err(|_| {
                remote_error(ErrorCode::InternalError, "peer upload resource pool was closed")
            })?,
            changed = stop.changed() => {
                let _ = changed;
                return Err(remote_error(ErrorCode::StateConflict, "upload was canceled"));
            }
        };
        let result = upload_stream::remote_upload_stream(
            &verified,
            &peer.node_id,
            &access_token,
            transfer_id,
            file_index,
            expected_file_size,
            offset,
            length,
            expected_sha256,
            source,
            stop,
        )
        .await;
        drop(peer_permit);
        drop(global_permit);
        result
    }

    async fn authenticated_upload_remote(
        &self,
        registry: &Arc<Mutex<Registry>>,
        remote: &str,
    ) -> Result<(RemotePeerRecord, VerifiedEndpoint, String), CliError> {
        self.authenticated_remote_for(registry, remote, &["info", "auth", "catalog", "upload"])
            .await
    }
}

fn inject_commit_response_loss(home: &Path, transfer_id: &TransferId) -> Result<bool, CliError> {
    let Some(marker) = std::env::var_os("MODELSHIP_V1_TEST_DROP_COMMIT_RESPONSE_MARKER") else {
        return Ok(false);
    };
    let marker = PathBuf::from(marker);
    if !marker.starts_with(home) {
        return Err(remote_error(
            ErrorCode::InternalError,
            "the test commit-response marker must be inside the ModelShip home",
        ));
    }
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(mut file) => {
            file.write_all(transfer_id.as_str().as_bytes())
                .and_then(|()| file.sync_all())
                .map_err(|error| {
                    remote_error(
                        ErrorCode::InternalError,
                        format!("cannot persist the test commit-response marker: {error}"),
                    )
                })?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(remote_error(
            ErrorCode::InternalError,
            format!("cannot create the test commit-response marker: {error}"),
        )),
    }
}

impl TransferReceiptResponse {
    pub(crate) fn into_receipt(self) -> TransferReceipt {
        TransferReceipt {
            operation_id: self.operation_id,
            receive_task_id: self.receive_task_id,
            model_id: self.model_id,
            content_digest: self.content_digest,
            committed_at: self.committed_at,
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) fn validate_transfer_status(
    response: &TransferStatusResponse,
    expected_transfer_id: Option<&TransferId>,
    expected_operation_id: &OperationId,
    expected_content_digest: &ContentDigest,
    total_files: u64,
    requested_after: Option<u64>,
    expected_files: Option<&[modelship_core::v1::remote_manifest::RemoteManifestFile]>,
) -> Result<(), CliError> {
    let invalid = |message: &str| remote_error(ErrorCode::RemoteProtocolMismatch, message);
    if response.api_version != "1"
        || expected_transfer_id.is_some_and(|expected| expected != &response.transfer_id)
        || response.operation_id != *expected_operation_id
        || !(1..=MAX_REMOTE_FILES).contains(&total_files)
    {
        return Err(invalid(
            "the peer returned a transfer status for different immutable parameters",
        ));
    }
    parse_timestamp(&response.expires_at, "transfer expiry")?;
    let state = response.state.as_str();
    if !matches!(
        state,
        "awaiting_manifest"
            | "receiving"
            | "verifying"
            | "committing"
            | "completed"
            | "failed"
            | "canceled"
            | "expired"
    ) {
        return Err(invalid("the peer returned an unknown transfer state"));
    }
    if state == "awaiting_manifest" && response.receive_task_id.is_some()
        || matches!(
            state,
            "receiving" | "verifying" | "committing" | "completed" | "failed"
        ) && response.receive_task_id.is_none()
    {
        return Err(invalid(
            "the peer returned an invalid receive task/state combination",
        ));
    }
    match (&response.receipt, state) {
        (Some(receipt), "completed")
            if receipt.operation_id == *expected_operation_id
                && receipt.content_digest == *expected_content_digest
                && response.receive_task_id.as_ref() == Some(&receipt.receive_task_id) =>
        {
            parse_timestamp(&receipt.committed_at, "transfer receipt timestamp")?;
        }
        (None, "completed") | (Some(_), _) => {
            return Err(invalid(
                "the peer returned an invalid transfer receipt/state combination",
            ));
        }
        (None, _) => {}
    }
    match (&response.error, state) {
        (Some(error), "failed") => validate_transfer_error(error)?,
        (None, "failed") | (Some(_), _) => {
            return Err(invalid(
                "the peer returned an invalid transfer error/state combination",
            ));
        }
        (None, _) => {}
    }
    if response.durable_offsets.len() > MAX_REMOTE_PAGE_ITEMS {
        return Err(invalid("the peer returned too many transfer offsets"));
    }
    if state == "awaiting_manifest"
        && (!response.durable_offsets.is_empty() || response.next_cursor.is_some())
    {
        return Err(invalid(
            "an awaiting-manifest transfer returned durable offsets",
        ));
    }
    let expected_start = requested_after.map_or(Some(0), |value| value.checked_add(1));
    if expected_start.is_none_or(|value| value >= total_files)
        && (!response.durable_offsets.is_empty() || response.next_cursor.is_some())
    {
        return Err(invalid(
            "the peer returned offsets beyond the transfer manifest",
        ));
    }
    let mut expected_index = expected_start.unwrap_or(total_files);
    for offset in &response.durable_offsets {
        if offset.file_index != expected_index || offset.file_index >= total_files {
            return Err(invalid(
                "the peer returned non-consecutive transfer offsets",
            ));
        }
        expected_index = expected_index
            .checked_add(1)
            .ok_or_else(|| invalid("the peer returned an overflowing transfer offset"))?;
    }
    if let Some(files) = expected_files {
        if files.len() != response.durable_offsets.len() {
            return Err(invalid(
                "the peer returned an incomplete transfer offset page",
            ));
        }
        for (offset, file) in response.durable_offsets.iter().zip(files) {
            if offset.file_index != file.file_index
                || offset.durable_offset > file.size_bytes
                || offset.completed != (offset.durable_offset == file.size_bytes)
                || matches!(state, "verifying" | "committing" | "completed") && !offset.completed
            {
                return Err(invalid("the peer returned an invalid durable file offset"));
            }
        }
    }
    match (&response.next_cursor, response.durable_offsets.last()) {
        (Some(cursor), Some(last)) => {
            let parsed = parse_canonical_cursor(cursor)
                .ok_or_else(|| invalid("the peer returned an invalid transfer cursor"))?;
            if parsed != last.file_index || parsed + 1 >= total_files {
                return Err(invalid(
                    "the peer returned a transfer cursor that does not match its offset page",
                ));
            }
        }
        (Some(_), None) => {
            return Err(invalid(
                "the peer returned a cursor without transfer offsets",
            ));
        }
        (None, Some(last)) if last.file_index + 1 != total_files => {
            return Err(invalid(
                "the peer truncated a transfer offset page without a cursor",
            ));
        }
        (None, _) => {}
    }
    if expected_files.is_some()
        && !matches!(state, "awaiting_manifest" | "canceled" | "expired")
        && response.durable_offsets.is_empty()
    {
        return Err(invalid("the peer omitted the expected transfer offsets"));
    }
    Ok(())
}

fn validate_transfer_error(value: &Value) -> Result<(), CliError> {
    let invalid = || {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an invalid embedded transfer error",
        )
    };
    let decoded: RemoteErrorEnvelope =
        serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    if decoded.api_version != "1"
        || decoded.error.message.is_empty()
        || decoded.error.retry_after_seconds == Some(0)
        || decoded.error.retryable != decoded.error.code.default_retryable()
    {
        return Err(invalid());
    }
    Ok(())
}

fn parse_canonical_cursor(value: &str) -> Option<u64> {
    if value.is_empty() || value.starts_with('+') || value.len() > 1 && value.starts_with('0') {
        return None;
    }
    value.parse().ok()
}

pub(crate) fn transfer_status_failure(
    status: &TransferStatusResponse,
) -> Result<Option<CliError>, CliError> {
    match status.state.as_str() {
        "awaiting_manifest" | "receiving" | "verifying" | "committing" | "completed" => Ok(None),
        "canceled" => Ok(Some(remote_error(
            ErrorCode::StateConflict,
            "the destination transfer was canceled before this push completed",
        ))),
        "expired" => Ok(Some(remote_error(
            ErrorCode::TransferExpired,
            "the destination transfer expired before this push completed",
        ))),
        "failed" => decode_embedded_remote_error(status.error.as_ref(), "transfer").map(Some),
        _ => Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned an unknown transfer state",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use modelship_core::v1::remote_manifest::RemoteManifestFile;

    #[test]
    fn p36_independent_offset_pages_still_reject_corruption_and_missing_files() {
        let files = (0..2)
            .map(|index| RemoteManifestFile {
                file_index: index,
                relative_path: format!("{index}.bin"),
                size_bytes: index * 10,
                sha256: "a".repeat(64),
            })
            .collect::<Vec<_>>();
        let response = TransferStatusResponse {
            api_version: "1".to_owned(),
            transfer_id: TransferId::new(),
            operation_id: OperationId::new(),
            state: "receiving".to_owned(),
            receive_task_id: Some(TaskId::new()),
            durable_offsets: vec![
                TransferOffsetResponse {
                    file_index: 0,
                    durable_offset: 0,
                    completed: true,
                },
                TransferOffsetResponse {
                    file_index: 1,
                    durable_offset: 3,
                    completed: false,
                },
            ],
            next_cursor: Some("1".to_owned()),
            receipt: None,
            expires_at: "2100-01-01T00:00:00.000Z".to_owned(),
            error: None,
        };
        let check = |response: &TransferStatusResponse, files: &[RemoteManifestFile]| {
            validate_transfer_status(
                response,
                Some(&response.transfer_id),
                &response.operation_id,
                &"a".repeat(64).parse().unwrap(),
                3,
                None,
                Some(files),
            )
        };
        check(&response, &files).unwrap();
        assert!(check(&response, &files[..1]).is_err());
        for fault in 0..7 {
            let mut bad = response.clone();
            match fault {
                0 => {
                    bad.durable_offsets.remove(0);
                }
                1 => bad.durable_offsets[1].file_index = 0,
                2 => bad.durable_offsets[1].durable_offset = 11,
                3 => bad.durable_offsets[1].completed = true,
                4 => bad.next_cursor = Some("0".to_owned()),
                5 => bad.next_cursor = None,
                6 => bad.state = "verifying".to_owned(),
                _ => unreachable!(),
            }
            assert_eq!(
                check(&bad, &files).unwrap_err().code,
                ErrorCode::RemoteProtocolMismatch
            );
        }
    }
}
