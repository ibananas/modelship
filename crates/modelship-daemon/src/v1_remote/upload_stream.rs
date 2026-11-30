use super::*;

struct UploadBody {
    receiver: mpsc::Receiver<Result<Frame<Bytes>, io::Error>>,
    remaining: u64,
}

impl hyper::body::Body for UploadBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let body = self.get_mut();
        match body.receiver.poll_recv(context) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    body.remaining = body
                        .remaining
                        .saturating_sub(u64::try_from(data.len()).expect("frame length fits u64"));
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                body.remaining = 0;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                body.remaining = 0;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0 && self.receiver.is_closed() && self.receiver.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
}

enum UploadRequestBody {
    Empty,
    Stream(UploadBody),
}

impl hyper::body::Body for UploadRequestBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Empty => Poll::Ready(None),
            Self::Stream(body) => Pin::new(body).poll_frame(context),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Stream(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Empty => SizeHint::with_exact(0),
            Self::Stream(body) => body.size_hint(),
        }
    }
}

#[derive(Debug)]
struct UploadProducerResult {
    bytes: u64,
    sha256: String,
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn remote_upload_stream(
    verified: &VerifiedEndpoint,
    expected_node_id: &NodeId,
    access_token: &str,
    transfer_id: &TransferId,
    file_index: u64,
    expected_file_size: u64,
    offset: u64,
    length: u64,
    expected_sha256: &str,
    source: File,
    mut stop: watch::Receiver<Option<TaskStatus>>,
) -> Result<ChunkAckResponse, CliError> {
    if length == 0
        || length > v1_receive::MAX_CHUNK_BYTES
        || offset
            .checked_add(length)
            .is_none_or(|end| end > expected_file_size)
        || expected_sha256.len() != 64
        || !expected_sha256
            .bytes()
            .all(|value| value.is_ascii_digit() || matches!(value, b'a'..=b'f'))
    {
        return Err(remote_error(
            ErrorCode::InternalError,
            "invalid persisted upload parameters",
        ));
    }
    let endpoint = &verified.endpoint;
    let stream = connect_remote_tcp(endpoint).await?;
    let (tls, actual_spki) =
        connect_remote_tls(endpoint, stream, &verified.trust, Some(verified.tls_spki)).await?;
    let (mut request_sender, connection) =
        timeout(CONNECT_TIMEOUT, client_http1::handshake(TokioIo::new(tls)))
            .await
            .map_err(|_| remote_error(ErrorCode::NetworkError, "HTTP handshake timed out"))?
            .map_err(|error| {
                remote_error(
                    ErrorCode::NetworkError,
                    format!("cannot start the remote HTTP connection: {error}"),
                )
            })?;
    let mut driver = tokio::spawn(connection);
    let authority = endpoint.url.trim_start_matches("https://");

    let result = async {
        verify_upload_connection(
            &mut request_sender,
            authority,
            actual_spki,
            expected_node_id,
        )
        .await?;

        let (body_sender, body_receiver) = mpsc::channel(1);
        let (progress_sender, mut progress_receiver) = watch::channel(0_u64);
        let producer_stop = stop.clone();
        let expected_hash = expected_sha256.to_owned();
        let mut producer = Some(tokio::spawn(produce_upload_body(
            source,
            length,
            expected_hash.clone(),
            body_sender,
            progress_sender,
            producer_stop,
        )));
        let body = UploadRequestBody::Stream(UploadBody {
            receiver: body_receiver,
            remaining: length,
        });
        let request = HyperRequest::builder()
            .method(Method::PATCH)
            .uri(format!(
                "/api/v1/transfers/{transfer_id}/files/{file_index}"
            ))
            .header(header::HOST, authority)
            .header(header::ACCEPT, "application/json")
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CONTENT_LENGTH, length)
            .header("modelship-offset", offset)
            .header("modelship-length", length)
            .header("modelship-chunk-sha256", expected_sha256)
            .header(
                header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {access_token}")).map_err(|_| {
                    remote_error(
                        ErrorCode::AuthInvalid,
                        "the persisted access token is invalid",
                    )
                })?,
            )
            .body(body)
            .map_err(|error| {
                remote_error(
                    ErrorCode::InternalError,
                    format!("cannot build remote upload request: {error}"),
                )
            })?;
        let exchange = async {
            let mut response_future = Box::pin(request_sender.send_request(request));
            let mut progress_open = true;
            let response = loop {
                tokio::select! {
                    response = &mut response_future => {
                        break response.map_err(|error| remote_error(
                            ErrorCode::NetworkError,
                            format!("remote upload request failed: {error}"),
                        ))?;
                    }
                    changed = progress_receiver.changed(), if progress_open => {
                        if changed.is_err() {
                            progress_open = false;
                            if !producer.as_ref().is_some_and(JoinHandle::is_finished) {
                                return Err(remote_error(
                                    ErrorCode::NetworkError,
                                    "local upload producer stopped before the request completed",
                                ));
                            }
                        }
                    }
                    changed = stop.changed() => {
                        let _ = changed;
                        return Err(remote_error(ErrorCode::StateConflict, "upload was canceled"));
                    }
                    () = tokio::time::sleep(STREAM_STALL_TIMEOUT) => {
                        return Err(remote_error(
                            ErrorCode::NetworkError,
                            "remote upload made no progress for 60 seconds",
                        ));
                    }
                }
            };
            let status = response.status();
            let body = timeout(
                CONTROL_REQUEST_TIMEOUT,
                http_body_util::Limited::new(response.into_body(), CONTROL_JSON_LIMIT).collect(),
            )
            .await
            .map_err(|_| remote_error(ErrorCode::NetworkError, "remote upload response timed out"))?
            .map_err(|error| {
                remote_error(
                    ErrorCode::RemoteProtocolMismatch,
                    format!("cannot read bounded upload response: {error}"),
                )
            })?
            .to_bytes();
            let response: ChunkAckResponse =
                decode_remote_control_response(&RemoteControlResponse { status, body })?;
            let producer_result = timeout(
                Duration::from_secs(1),
                producer.as_mut().expect("upload producer is present"),
            )
            .await
            .map_err(|_| {
                remote_error(
                    ErrorCode::NetworkError,
                    "local upload producer did not stop after the response",
                )
            })?
            .map_err(|error| {
                remote_error(
                    ErrorCode::NetworkError,
                    format!("local upload producer stopped unexpectedly: {error}"),
                )
            })??;
            producer.take();
            if producer_result.bytes != length || producer_result.sha256 != expected_hash {
                return Err(remote_error(
                    ErrorCode::SourceChanged,
                    "export source changed while the upload chunk was streamed",
                ));
            }
            let expected_offset = offset + length;
            if response.api_version != "1"
                || response.transfer_id != *transfer_id
                || response.file_index != file_index
                || response.durable_offset != expected_offset
                || response.completed != (expected_offset == expected_file_size)
            {
                return Err(remote_error(
                    ErrorCode::RemoteProtocolMismatch,
                    "the peer returned an invalid upload chunk acknowledgement",
                ));
            }
            Ok(response)
        }
        .await;
        if let Some(producer) = producer.take() {
            producer.abort();
            let _ = producer.await;
        }
        exchange
    }
    .await;

    drop(request_sender);
    let driver_result = if let Ok(joined) = timeout(Duration::from_secs(1), &mut driver).await {
        Some(joined)
    } else {
        driver.abort();
        let _ = driver.await;
        None
    };
    if result.is_ok()
        && let Some(driver_result) = driver_result
    {
        driver_result
            .map_err(|error| {
                remote_error(
                    ErrorCode::NetworkError,
                    format!("remote upload connection task stopped unexpectedly: {error}"),
                )
            })?
            .map_err(|error| {
                remote_error(
                    ErrorCode::NetworkError,
                    format!("remote upload connection failed: {error}"),
                )
            })?;
    }
    result
}

async fn verify_upload_connection(
    request_sender: &mut hyper::client::conn::http1::SendRequest<UploadRequestBody>,
    authority: &str,
    actual_spki: [u8; 32],
    expected_node_id: &NodeId,
) -> Result<(), CliError> {
    let mut nonce = [0_u8; 32];
    getrandom::fill(&mut nonce).map_err(|error| {
        remote_error(
            ErrorCode::InternalError,
            format!("cannot generate an info proof nonce: {error}"),
        )
    })?;
    let nonce_text = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(nonce);
    let request = HyperRequest::builder()
        .method(Method::GET)
        .uri(format!("/api/v1/info?nonce={nonce_text}"))
        .header(header::HOST, authority)
        .header(header::ACCEPT, "application/json")
        .body(UploadRequestBody::Empty)
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("cannot build remote info request: {error}"),
            )
        })?;
    let response = timeout(
        CONTROL_REQUEST_TIMEOUT,
        request_sender.send_request(request),
    )
    .await
    .map_err(|_| remote_error(ErrorCode::NetworkError, "remote info request timed out"))?
    .map_err(|error| {
        remote_error(
            ErrorCode::NetworkError,
            format!("remote info request failed: {error}"),
        )
    })?;
    let status = response.status();
    let body = timeout(
        CONTROL_REQUEST_TIMEOUT,
        http_body_util::Limited::new(response.into_body(), CONTROL_JSON_LIMIT).collect(),
    )
    .await
    .map_err(|_| remote_error(ErrorCode::NetworkError, "remote info body timed out"))?
    .map_err(|error| {
        remote_error(
            ErrorCode::RemoteProtocolMismatch,
            format!("cannot read bounded remote info: {error}"),
        )
    })?
    .to_bytes();
    let info: InfoResponse =
        decode_remote_control_response(&RemoteControlResponse { status, body })?;
    verify_info_response(
        &info,
        nonce,
        &nonce_text,
        actual_spki,
        Some(expected_node_id),
        &["info", "auth", "catalog", "upload"],
    )
}

async fn produce_upload_body(
    source: File,
    length: u64,
    expected_sha256: String,
    sender: mpsc::Sender<Result<Frame<Bytes>, io::Error>>,
    progress: watch::Sender<u64>,
    mut stop: watch::Receiver<Option<TaskStatus>>,
) -> Result<UploadProducerResult, CliError> {
    let mut source = source;
    let mut remaining = length;
    let mut sent = 0_u64;
    let mut digest = Sha256::new();
    while remaining > 0 {
        let requested = usize::try_from(remaining.min(STREAM_BUFFER_SIZE as u64))
            .expect("bounded upload read fits usize");
        let (returned, buffer, read_result) = tokio::task::spawn_blocking(move || {
            let mut source = source;
            let mut buffer = vec![0_u8; requested];
            let result = source.read_exact(&mut buffer);
            (source, buffer, result)
        })
        .await
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("local upload reader stopped unexpectedly: {error}"),
            )
        })?;
        source = returned;
        read_result.map_err(|error| {
            remote_error(
                ErrorCode::SourceChanged,
                format!("cannot read export source: {error}"),
            )
        })?;
        digest.update(&buffer);
        tokio::select! {
            result = timeout(
                STREAM_STALL_TIMEOUT,
                sender.send(Ok(Frame::data(Bytes::from(buffer)))),
            ) => {
                result
                    .map_err(|_| remote_error(ErrorCode::NetworkError, "remote upload made no progress for 60 seconds"))?
                    .map_err(|_| remote_error(ErrorCode::NetworkError, "remote upload connection stopped consuming data"))?;
            }
            changed = stop.changed() => {
                let _ = changed;
                return Err(remote_error(ErrorCode::StateConflict, "upload was canceled"));
            }
        }
        let count = u64::try_from(requested).expect("buffer length fits u64");
        sent += count;
        remaining -= count;
        progress.send_replace(sent);
    }
    drop(sender);
    let sha256 = format!("{:x}", digest.finalize());
    if sha256 != expected_sha256 {
        return Err(remote_error(
            ErrorCode::SourceChanged,
            "export source changed between chunk hashing and upload",
        ));
    }
    Ok(UploadProducerResult {
        bytes: sent,
        sha256,
    })
}

#[cfg(test)]
mod tests {
    use std::io::Seek as _;

    use super::*;
    use tempfile::NamedTempFile;

    #[tokio::test]
    async fn upload_producer_uses_bounded_frames_and_hashes_the_stream() {
        let mut source = NamedTempFile::new().unwrap();
        let payload = vec![7_u8; STREAM_BUFFER_SIZE * 2 + 3];
        source.write_all(&payload).unwrap();
        source
            .as_file_mut()
            .seek(std::io::SeekFrom::Start(0))
            .unwrap();
        let expected = format!("{:x}", Sha256::digest(&payload));
        let file = source.reopen().unwrap();
        let (sender, mut receiver) = mpsc::channel(1);
        let (progress, _) = watch::channel(0_u64);
        let (_stop_sender, stop) = watch::channel(None);
        let expected_for_task = expected.clone();
        let producer = tokio::spawn(produce_upload_body(
            file,
            u64::try_from(payload.len()).unwrap(),
            expected_for_task,
            sender,
            progress,
            stop,
        ));
        let mut actual = Vec::new();
        while let Some(frame) = receiver.recv().await {
            let frame = frame.unwrap();
            let data = frame.into_data().unwrap();
            assert!(data.len() <= STREAM_BUFFER_SIZE);
            actual.extend_from_slice(&data);
        }
        let result = producer.await.unwrap().unwrap();
        assert_eq!(actual, payload);
        assert_eq!(result.sha256, expected);
        assert_eq!(result.bytes, u64::try_from(actual.len()).unwrap());
    }
}
