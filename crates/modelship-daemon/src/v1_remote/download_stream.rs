use super::*;

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn remote_download_stream(
    verified: &VerifiedEndpoint,
    expected_node_id: &NodeId,
    access_token: &str,
    export_id: &ExportId,
    file_index: u64,
    expected_size: u64,
    expected_sha256: &str,
    offset: u64,
    chunks: mpsc::Sender<Vec<u8>>,
    mut stop: watch::Receiver<Option<modelship_core::v1::domain::TaskStatus>>,
) -> Result<(), CliError> {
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
    let mut nonce = [0_u8; 32];
    getrandom::fill(&mut nonce).map_err(|error| {
        remote_error(
            ErrorCode::InternalError,
            format!("cannot generate an info proof nonce: {error}"),
        )
    })?;
    let nonce_text = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(nonce);
    let info_request = HyperRequest::builder()
        .method(Method::GET)
        .uri(format!("/api/v1/info?nonce={nonce_text}"))
        .header(header::HOST, authority)
        .header(header::ACCEPT, "application/json")
        .body(Full::new(Bytes::new()))
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("cannot build remote info request: {error}"),
            )
        })?;
    let info_response = timeout(
        CONTROL_REQUEST_TIMEOUT,
        request_sender.send_request(info_request),
    )
    .await
    .map_err(|_| remote_error(ErrorCode::NetworkError, "remote info request timed out"))?
    .map_err(|error| {
        remote_error(
            ErrorCode::NetworkError,
            format!("remote info request failed: {error}"),
        )
    })?;
    let info_status = info_response.status();
    let info_body = timeout(
        CONTROL_REQUEST_TIMEOUT,
        http_body_util::Limited::new(info_response.into_body(), CONTROL_JSON_LIMIT).collect(),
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
    let info: InfoResponse = decode_remote_control_response(&RemoteControlResponse {
        status: info_status,
        body: info_body,
    })?;
    verify_info_response(
        &info,
        nonce,
        &nonce_text,
        actual_spki,
        Some(expected_node_id),
        &["info", "auth", "catalog", "export", "download"],
    )?;

    let etag = format!("\"sha256:{expected_sha256}\"");
    let mut builder = HyperRequest::builder()
        .method(Method::GET)
        .uri(format!(
            "/api/v1/exports/{export_id}/files/{file_index}"
        ))
        .header(header::HOST, authority)
        .header(header::ACCEPT, "application/octet-stream")
        .header(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {access_token}")).map_err(|_| {
                remote_error(ErrorCode::AuthInvalid, "the persisted access token is invalid")
            })?,
        );
    if offset > 0 {
        builder = builder
            .header(header::RANGE, format!("bytes={offset}-"))
            .header(header::IF_RANGE, &etag);
    }
    let request = builder
        .body(Full::new(Bytes::new()))
        .map_err(|error| {
            remote_error(
                ErrorCode::InternalError,
                format!("cannot build remote download request: {error}"),
            )
        })?;
    let response = tokio::select! {
        response = timeout(STREAM_STALL_TIMEOUT, request_sender.send_request(request)) => {
            response
                .map_err(|_| remote_error(ErrorCode::NetworkError, "remote download made no progress for 60 seconds"))?
                .map_err(|error| remote_error(ErrorCode::NetworkError, format!("remote download request failed: {error}")))?
        }
        changed = stop.changed() => {
            let _ = changed;
            return Err(remote_error(ErrorCode::StateConflict, "download was canceled"));
        }
    };
    let status = response.status();
    let headers = response.headers().clone();
    if !status.is_success() {
        let body = timeout(
            CONTROL_REQUEST_TIMEOUT,
            http_body_util::Limited::new(response.into_body(), CONTROL_JSON_LIMIT).collect(),
        )
        .await
        .map_err(|_| remote_error(ErrorCode::NetworkError, "remote error body timed out"))?
        .map_err(|error| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                format!("cannot read bounded remote error: {error}"),
            )
        })?
        .to_bytes();
        return match decode_remote_control_response::<Value>(&RemoteControlResponse {
            status,
            body,
        }) {
            Err(error) => Err(error),
            Ok(_) => Err(remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer returned a success document for a failed download",
            )),
        };
    }
    validate_download_response(
        &RemoteDownloadResponse { status, headers },
        offset,
        expected_size,
        &etag,
    )?;
    let expected_length = expected_size.saturating_sub(offset);
    let mut body = response.into_body();
    forward_download_body(
        &mut body,
        expected_length,
        &chunks,
        &mut stop,
        STREAM_STALL_TIMEOUT,
    )
    .await?;
    Ok(())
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
                    format!("remote download connection task stopped unexpectedly: {error}"),
                )
            })?
            .map_err(|error| {
                remote_error(
                    ErrorCode::NetworkError,
                    format!("remote download connection failed: {error}"),
                )
            })?;
    }
    result
}

async fn forward_download_body<B>(
    body: &mut B,
    expected_length: u64,
    chunks: &mpsc::Sender<Vec<u8>>,
    stop: &mut watch::Receiver<Option<modelship_core::v1::domain::TaskStatus>>,
    stall_timeout: Duration,
) -> Result<(), CliError>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let mut received = 0_u64;
    loop {
        let data = tokio::select! {
            data = timeout(stall_timeout, next_download_data(body)) => {
                data.map_err(|_| remote_error(
                    ErrorCode::NetworkError,
                    "remote download made no progress for 60 seconds",
                ))??
            }
            changed = stop.changed() => {
                let _ = changed;
                return Err(remote_error(ErrorCode::StateConflict, "download was canceled"));
            }
        };
        let Some(mut data) = data else {
            break;
        };
        received = received
            .checked_add(u64::try_from(data.len()).expect("stream frame length fits u64"))
            .ok_or_else(|| {
                remote_error(
                    ErrorCode::RemoteProtocolMismatch,
                    "download length overflow",
                )
            })?;
        if received > expected_length {
            return Err(remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer sent more file bytes than declared",
            ));
        }
        while !data.is_empty() {
            let chunk = data.split_to(data.len().min(STREAM_BUFFER_SIZE)).to_vec();
            tokio::select! {
                sent = timeout(stall_timeout, chunks.send(chunk)) => {
                    sent.map_err(|_| remote_error(
                        ErrorCode::NetworkError,
                        "local download consumer made no progress for 60 seconds",
                    ))?
                    .map_err(|_| remote_error(ErrorCode::StateConflict, "download consumer stopped"))?;
                }
                changed = stop.changed() => {
                    let _ = changed;
                    return Err(remote_error(ErrorCode::StateConflict, "download was canceled"));
                }
            }
        }
    }
    if received != expected_length {
        return Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the remote file stream ended before its declared length",
        ));
    }
    Ok(())
}

async fn next_download_data<B>(body: &mut B) -> Result<Option<Bytes>, CliError>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    loop {
        let Some(frame) = body.frame().await else {
            return Ok(None);
        };
        let frame = frame.map_err(|error| {
            remote_error(
                ErrorCode::NetworkError,
                format!("remote download stream failed: {error}"),
            )
        })?;
        let data = frame.into_data().map_err(|_| {
            remote_error(
                ErrorCode::RemoteProtocolMismatch,
                "the peer returned unexpected HTTP trailers in a file stream",
            )
        })?;
        if !data.is_empty() {
            return Ok(Some(data));
        }
    }
}

fn validate_download_response(
    response: &RemoteDownloadResponse,
    offset: u64,
    total: u64,
    expected_etag: &str,
) -> Result<(), CliError> {
    let expected_status = if offset == 0 {
        StatusCode::OK
    } else {
        StatusCode::PARTIAL_CONTENT
    };
    let expected_length = total.saturating_sub(offset);
    let content_length = response
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let etag = response
        .headers
        .get(header::ETAG)
        .and_then(|value| value.to_str().ok());
    let content_type = response
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    let expected_range = (offset > 0).then(|| format!("bytes {offset}-{}/{total}", total - 1));
    let range_valid = if offset == 0 {
        response.headers.get(header::CONTENT_RANGE).is_none()
    } else {
        response
            .headers
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            == expected_range.as_deref()
    };
    if response.status != expected_status
        || content_length != Some(expected_length)
        || etag != Some(expected_etag)
        || content_type != Some("application/octet-stream")
        || !range_valid
    {
        return Err(remote_error(
            ErrorCode::RemoteProtocolMismatch,
            "the peer returned invalid Range, ETag, or length metadata",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ChannelBody {
        receiver: mpsc::Receiver<Result<Frame<Bytes>, io::Error>>,
    }

    impl hyper::body::Body for ChannelBody {
        type Data = Bytes;
        type Error = io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            self.get_mut().receiver.poll_recv(context)
        }
    }

    #[tokio::test]
    async fn download_body_stops_after_a_continuous_stall() {
        let (_body_sender, body_receiver) = mpsc::channel(1);
        let mut body = ChannelBody {
            receiver: body_receiver,
        };
        let (chunk_sender, _chunk_receiver) = mpsc::channel(1);
        let (_stop_sender, mut stop) = watch::channel(None);

        let error = forward_download_body(
            &mut body,
            1,
            &chunk_sender,
            &mut stop,
            Duration::from_millis(50),
        )
        .await
        .expect_err("a body without byte progress must time out");

        assert_eq!(error.code, ErrorCode::NetworkError);
        assert!(error.message.contains("no progress for 60 seconds"));
    }

    #[tokio::test]
    async fn download_body_can_outlive_the_stall_window_while_bytes_progress() {
        const FRAME_COUNT: usize = 10;
        let (body_sender, body_receiver) = mpsc::channel(FRAME_COUNT);
        let mut body = ChannelBody {
            receiver: body_receiver,
        };
        let producer = tokio::spawn(async move {
            for value in 0..FRAME_COUNT {
                tokio::time::sleep(Duration::from_millis(60)).await;
                body_sender
                    .send(Ok(Frame::data(Bytes::from(vec![
                        u8::try_from(value).unwrap(),
                    ]))))
                    .await
                    .unwrap();
            }
        });
        let (chunk_sender, mut chunk_receiver) = mpsc::channel(FRAME_COUNT);
        let (_stop_sender, mut stop) = watch::channel(None);
        let stall_timeout = Duration::from_millis(300);
        let started = Instant::now();

        forward_download_body(
            &mut body,
            u64::try_from(FRAME_COUNT).unwrap(),
            &chunk_sender,
            &mut stop,
            stall_timeout,
        )
        .await
        .expect("regular byte progress must reset the stall window");
        producer.await.unwrap();

        assert!(started.elapsed() > stall_timeout);
        let mut received = Vec::new();
        while let Ok(chunk) = chunk_receiver.try_recv() {
            received.extend_from_slice(&chunk);
        }
        assert_eq!(
            received,
            (0..u8::try_from(FRAME_COUNT).unwrap()).collect::<Vec<_>>()
        );
    }
}
