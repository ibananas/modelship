#[allow(clippy::wildcard_imports)]
use super::*;

struct OpenExportStream {
    response: HyperResponse<Incoming>,
    sender: client_http1::SendRequest<Full<Bytes>>,
    driver: tokio::task::JoinHandle<Result<(), hyper::Error>>,
}

async fn open_export_stream(
    port: u16,
    certificate: &[u8],
    token: &str,
    export_id: &str,
) -> Result<OpenExportStream, hyper::Error> {
    let tls = trusted_tls_connection(port, trusted_tls_config(certificate)).await;
    let (mut sender, connection) = client_http1::handshake(TokioIo::new(tls)).await.unwrap();
    let driver = tokio::spawn(connection);
    let response = sender
        .send_request(
            HyperRequest::builder()
                .method(Method::GET)
                .uri(format!("/api/v1/exports/{export_id}/files/0"))
                .header(header::HOST, format!("localhost:{port}"))
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await;
    match response {
        Ok(response) => Ok(OpenExportStream {
            response,
            sender,
            driver,
        }),
        Err(error) => {
            drop(sender);
            let _ = timeout(Duration::from_secs(2), driver).await.unwrap();
            Err(error)
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p36_export_release_expiry_and_registration_wait_for_real_readers() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let gates = home_b.path().join("stream-gates");
    fs::create_dir(&gates).unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_EXPORT_STREAM_DIR", gates.clone());
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);
    let source = home_b.path().join("stream-source");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("weights.bin"), vec![21_u8; 4 * 1024 * 1024]).unwrap();
    let import_id = import_submitted(
        client_b
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source).unwrap(),
                name: Some(local_model_name("stream-source").unwrap()),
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
        client_b
            .watch(import_id.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_path = client_b.paths().home.join("registry-v2.db");
    let model_id = Registry::open(&registry_path)
        .unwrap()
        .task(&import_id)
        .unwrap()
        .model_id
        .unwrap();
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
                Some("source"),
                &key,
                Some(&server.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", session.session_id)),
    )
    .unwrap()
    .trim()
    .to_owned();
    let certificate = managed_tls_certificate(&home_b);
    let other_id = create_ready_export(
        server.port,
        &certificate,
        &token,
        model_id.as_str(),
        None,
        "other-export",
    )
    .await;
    for mode in ["release", "expiry", "registration-race"] {
        let export_id = create_ready_export(
            server.port,
            &certificate,
            &token,
            model_id.as_str(),
            None,
            mode,
        )
        .await;
        fs::write(gates.join("hold-read"), "hold").unwrap();
        let stream = if mode == "registration-race" {
            fs::write(gates.join("hold-registration"), "hold").unwrap();
            None
        } else {
            let mut stream = open_export_stream(server.port, &certificate, &token, &export_id)
                .await
                .unwrap();
            assert_eq!(stream.response.status(), StatusCode::OK);
            let frame = stream.response.body_mut().frame().await.unwrap().unwrap();
            assert!(!frame.into_data().unwrap().is_empty());
            wait_for_file(&gates.join(format!("{export_id}.read.entered"))).await;
            Some(stream)
        };
        let race_stream = if mode == "registration-race" {
            let certificate = certificate.clone();
            let token = token.clone();
            let opening_export = export_id.clone();
            let opening = tokio::spawn(async move {
                open_export_stream(server.port, &certificate, &token, &opening_export).await
            });
            wait_for_file(&gates.join(format!("{export_id}.registration.entered"))).await;
            Some(opening)
        } else {
            None
        };
        if mode == "expiry" {
            let python =
                std::env::var_os("MODELSHIP_WORKER_PYTHON").unwrap_or_else(|| "python3".into());
            assert!(std::process::Command::new(python).arg("-c").arg(
                "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('UPDATE export_sessions SET lease_expires_at=? WHERE export_id=?',('2000-01-01T00:00:00.000Z',sys.argv[2])); c.commit()")
                .arg(&registry_path).arg(&export_id).status().unwrap().success());
        }
        let closing = {
            let certificate = certificate.clone();
            let token = token.clone();
            let export_id = export_id.clone();
            tokio::spawn(async move {
                https_request(
                    server.port,
                    &certificate,
                    if mode == "expiry" {
                        Method::GET
                    } else {
                        Method::DELETE
                    },
                    &format!("/api/v1/exports/{export_id}"),
                    Some(&token),
                    &[],
                    Vec::new(),
                )
                .await
            })
        };
        if mode == "registration-race" {
            fs::write(
                gates.join(format!("{export_id}.registration.release")),
                "release",
            )
            .unwrap();
            fs::remove_file(gates.join("hold-registration")).unwrap();
        }
        wait_for_file(&gates.join(format!("{export_id}.canceled"))).await;
        if mode != "registration-race" {
            assert_eq!(
                Registry::open(&registry_path)
                    .unwrap()
                    .export_staging_reserved_bytes()
                    .unwrap(),
                8 * 1024 * 1024,
                "budget was released while a real blocking reader still owned the fd"
            );
            if mode == "release" {
                assert!(!closing.is_finished());
            }
        }
        assert!(matches!(
            timeout(
                Duration::from_secs(2),
                client_b.request(IpcMethod::DaemonHealth(EmptyParams::default()))
            )
            .await
            .unwrap()
            .unwrap(),
            IpcResult::Health(_)
        ));
        fs::write(gates.join(format!("{export_id}.read.release")), "release").unwrap();
        fs::remove_file(gates.join("hold-read")).unwrap();
        let closed = timeout(Duration::from_secs(5), closing)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            closed.status(),
            if mode == "expiry" {
                StatusCode::GONE
            } else {
                StatusCode::OK
            }
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if Registry::open(&registry_path)
                .unwrap()
                .export_staging_reserved_bytes()
                .unwrap()
                == 4 * 1024 * 1024
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "export expiry retained its staging budget"
            );
            sleep(Duration::from_millis(10)).await;
        }
        let stream = if let Some(opening) = race_stream {
            opening.await.unwrap().ok()
        } else {
            stream
        };
        if let Some(stream) = stream {
            let OpenExportStream {
                response,
                sender,
                driver,
            } = stream;
            assert!(
                timeout(Duration::from_secs(2), response.into_body().collect())
                    .await
                    .unwrap()
                    .is_err()
            );
            drop(sender);
            let _ = timeout(Duration::from_secs(2), driver)
                .await
                .unwrap()
                .unwrap();
        }
        let denied = https_request(
            server.port,
            &certificate,
            Method::GET,
            &format!("/api/v1/exports/{export_id}/files/0"),
            Some(&token),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(denied.status(), StatusCode::CONFLICT);
        let other = https_request(
            server.port,
            &certificate,
            Method::GET,
            &format!("/api/v1/exports/{other_id}/files/0"),
            Some(&token),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(other.status(), StatusCode::OK);
        assert_eq!(
            other.body().len(),
            4 * 1024 * 1024,
            "same-session unrelated export was canceled"
        );
    }
}
