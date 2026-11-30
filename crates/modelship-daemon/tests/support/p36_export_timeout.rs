#[allow(clippy::wildcard_imports)]
use super::*;

const PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

async fn raw_export(
    port: u16,
    certificate: &[u8],
    token: &str,
    export_id: &str,
) -> (tokio_rustls::client::TlsStream<TcpStream>, Vec<u8>) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(64 * 1024).unwrap();
    let tcp = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut tls = TlsConnector::from(trusted_tls_config(certificate))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    tls.write_all(format!("GET /api/v1/exports/{export_id}/files/0 HTTP/1.1\r\nHost: localhost:{port}\r\nAuthorization: Bearer {token}\r\n\r\n").as_bytes()).await.unwrap();
    let mut received = Vec::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let count = timeout(Duration::from_secs(10), tls.read(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert!(count > 0);
        received.extend_from_slice(&buffer[..count]);
        if let Some(end) = received.windows(4).position(|window| window == b"\r\n\r\n")
            && received.len() > end + 4
        {
            assert!(
                std::str::from_utf8(&received[..end])
                    .unwrap()
                    .starts_with("HTTP/1.1 200")
            );
            return (tls, received[end + 4..].to_vec());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p36_export_tcp_stalls_release_both_slots_and_continuous_writes_outlive_sixty_seconds() {
    let source_home = TempDir::new().unwrap();
    let homes = [
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
    ];
    let gates = source_home.path().join("write-observer");
    fs::create_dir(&gates).unwrap();
    let guard = ProcessGuard::default();
    let source = v1_client(&source_home)
        .with_daemon_environment("MODELSHIP_V1_TEST_EXPORT_STREAM_DIR", gates.clone());
    guard.track(source.ensure_ready().await.unwrap().daemon_pid);
    let payload = source_home.path().join("write-source");
    fs::create_dir(&payload).unwrap();
    fs::write(payload.join("weights.bin"), vec![34_u8; PAYLOAD_BYTES]).unwrap();
    let import_id = import_submitted(
        source
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(payload).unwrap(),
                name: Some(local_model_name("write-source").unwrap()),
                recursive: false,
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
        source.watch(import_id.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_path = source.paths().home.join("registry-v2.db");
    let model_id = Registry::open(&registry_path)
        .unwrap()
        .task(&import_id)
        .unwrap()
        .model_id
        .unwrap();
    let server = server_action(
        source
            .request(server_start(Some("127.0.0.1"), Some(0), false))
            .await
            .unwrap(),
    )
    .server;
    let key = secret(
        source
            .request(IpcMethod::ServerKeyShow(EmptyParams::default()))
            .await
            .unwrap(),
    );
    let certificate = managed_tls_certificate(&source_home);
    let mut clients = Vec::new();
    let mut tokens = Vec::new();
    let mut exports = Vec::new();
    for (index, home) in homes.iter().enumerate() {
        let client = v1_client(home);
        guard.track(client.ensure_ready().await.unwrap().daemon_pid);
        let session = login_result(
            client
                .request(login(
                    &server.connect_endpoints[0],
                    Some("source"),
                    &key,
                    Some(&server.tls_spki_sha256),
                ))
                .await
                .unwrap(),
        );
        let token = fs::read_to_string(
            home.path()
                .join("remote/credentials")
                .join(format!("{}.access", session.session_id)),
        )
        .unwrap()
        .trim()
        .to_owned();
        exports.push(
            create_ready_export(
                server.port,
                &certificate,
                &token,
                model_id.as_str(),
                None,
                &format!("write-{index}"),
            )
            .await,
        );
        clients.push(client);
        tokens.push(token);
    }
    let (first, _) = raw_export(server.port, &certificate, &tokens[0], &exports[0]).await;
    let (second, _) = raw_export(server.port, &certificate, &tokens[1], &exports[1]).await;
    for export in &exports[..2] {
        wait_for_file(&gates.join(format!("{export}.write-blocked"))).await;
    }
    let third_path = format!("/api/v1/exports/{}/files/0", exports[2]);
    let blocked = https_request(
        server.port,
        &certificate,
        Method::GET,
        &third_path,
        Some(&tokens[2]),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    eprintln!(
        "P36-C14 two authenticated TCP readers stopped; both socket writers are under backpressure"
    );
    let deadline = Instant::now() + Duration::from_secs(70);
    loop {
        if exports[..2]
            .iter()
            .all(|export| gates.join(format!("{export}.timed-out")).is_file())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stopped TCP readers did not time out after the fixed 60-second window"
        );
        sleep(Duration::from_millis(100)).await;
    }
    drop(first);
    drop(second);
    eprintln!("P36-C14 both TCP writers timed out; validating a third peer and reauthentication");
    assert_eq!(
        Registry::open(&registry_path)
            .unwrap()
            .export_staging_reserved_bytes()
            .unwrap(),
        3 * u64::try_from(PAYLOAD_BYTES).unwrap()
    );
    let manifest = https_request(
        server.port,
        &certificate,
        Method::GET,
        &format!("/api/v1/exports/{}/manifest", exports[2]),
        Some(&tokens[2]),
        &[],
        Vec::new(),
    )
    .await;
    assert_eq!(manifest.status(), StatusCode::OK);
    let manifest: serde_json::Value = serde_json::from_slice(manifest.body()).unwrap();
    let etag = format!(
        "\"sha256:{}\"",
        manifest["items"][0]["sha256"].as_str().unwrap()
    );
    let range = format!("bytes={}-", PAYLOAD_BYTES - 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let third = https_request(
            server.port,
            &certificate,
            Method::GET,
            &third_path,
            Some(&tokens[2]),
            &[("range", &range), ("if-range", &etag)],
            Vec::new(),
        )
        .await;
        if third.status() == StatusCode::PARTIAL_CONTENT {
            assert_eq!(third.body().as_ref(), &[34]);
            break;
        }
        assert_eq!(third.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            Instant::now() < deadline,
            "the third peer could not acquire the released export slots"
        );
        sleep(Duration::from_millis(10)).await;
    }
    clients[0]
        .request(IpcMethod::AuthLogout(AuthLogoutParams {
            remote: Some("source".to_owned()),
            all: false,
        }))
        .await
        .unwrap();
    let renewed = login_result(
        clients[0]
            .request(login("source", None, &key, None))
            .await
            .unwrap(),
    );
    let token = fs::read_to_string(
        homes[0]
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", renewed.session_id)),
    )
    .unwrap();
    let resumed = https_request(
        server.port,
        &certificate,
        Method::GET,
        &format!("/api/v1/exports/{}/files/0", exports[0]),
        Some(token.trim()),
        &[("range", &range), ("if-range", &etag)],
        Vec::new(),
    )
    .await;
    assert_eq!(resumed.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resumed.body().as_ref(), &[34]);
    let started = Instant::now();
    let (mut continuous, initial) =
        raw_export(server.port, &certificate, &tokens[2], &exports[2]).await;
    assert!(initial.iter().all(|byte| *byte == 34));
    let mut received = initial.len();
    let mut next_pause = 1024 * 1024;
    let mut buffer = vec![0_u8; 64 * 1024];
    eprintln!(
        "P36-C14 continuous slow TCP transfer started with the production 60-second stall limit"
    );
    while received < PAYLOAD_BYTES {
        let count = timeout(Duration::from_secs(10), continuous.read(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert!(count > 0, "a progressing transfer was closed prematurely");
        assert!(buffer[..count].iter().all(|byte| *byte == 34));
        received += count;
        if received >= next_pause {
            sleep(Duration::from_millis(1100)).await;
            next_pause += 1024 * 1024;
        }
    }
    assert_eq!(received, PAYLOAD_BYTES);
    assert!(started.elapsed() > Duration::from_secs(60));
    assert!(
        gates
            .join(format!("{}.progress-after-window", exports[2]))
            .is_file(),
        "TCP writes did not actually continue beyond the first 60 seconds"
    );
    assert!(
        !gates.join(format!("{}.timed-out", exports[2])).is_file(),
        "continuous progress incorrectly used an absolute connection deadline"
    );
    drop(continuous);
    eprintln!(
        "P36-C14 continuous TCP transfer completed after {:?}",
        started.elapsed()
    );
    for (index, export) in exports.iter().enumerate() {
        let token = if index == 0 {
            token.trim()
        } else {
            &tokens[index]
        };
        let released = https_request(
            server.port,
            &certificate,
            Method::DELETE,
            &format!("/api/v1/exports/{export}"),
            Some(token),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(released.status(), StatusCode::OK);
    }
    assert_eq!(
        Registry::open(&registry_path)
            .unwrap()
            .export_staging_reserved_bytes()
            .unwrap(),
        0
    );
}
