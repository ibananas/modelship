#[allow(clippy::wildcard_imports)]
use super::*;

fn hash_markers(root: &std::path::Path, suffix: &str) -> Vec<String> {
    fs::read_dir(root)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            name.strip_suffix(suffix).map(str::to_owned)
        })
        .collect()
}

async fn wait_for_hash_contention(root: &std::path::Path, labels: &[String]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let queued = hash_markers(root, ".queued");
        let entered = hash_markers(root, ".entered");
        if labels.iter().all(|label| queued.contains(label)) && entered.len() == 2 {
            return;
        }
        assert!(
            entered.len() <= 2,
            "more than two actual blocking jobs entered the shared pool: {entered:?}"
        );
        assert!(
            Instant::now() < deadline,
            "all receive/export jobs did not join the same bounded pool: queued={queued:?}, entered={entered:?}"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

fn assert_hash_events(root: &std::path::Path, pid: u32) -> Vec<String> {
    let mut entered = Vec::new();
    for line in fs::read_to_string(root.join("events.tsv")).unwrap().lines() {
        let columns = line.split('\t').collect::<Vec<_>>();
        assert_eq!(columns.len(), 4);
        let active = columns[2].parse::<usize>().unwrap();
        assert!(
            active <= 2,
            "shared pool exceeded the fixed two-job limit: {line}"
        );
        if columns[0] == "enter" && columns[1] == pid.to_string() {
            entered.push(columns[3].to_owned());
        }
    }
    entered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn p36_receive_recovery_retains_staging_ownership_after_listener_stop() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let gates = home_b.path().join("hash-pool");
    fs::create_dir(&gates).unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_HASH_POOL_DIR", gates.clone());
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    let pid = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid);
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
    let transfer =
        prepare_direct_transfer_for_commit(server.port, &certificate, &token, "Recovery-Owner")
            .await;
    client_b
        .request(IpcMethod::ServerStop(EmptyParams::default()))
        .await
        .unwrap();
    fs::write(gates.join("hold"), "hold").unwrap();
    client_b
        .request(server_start(None, None, false))
        .await
        .unwrap();
    wait_for_file(&gates.join(format!("recover-{}.entered", transfer.transfer_id))).await;
    assert_eq!(assert_hash_events(&gates, pid).len(), 1);
    timeout(
        Duration::from_secs(2),
        client_b.request(IpcMethod::ServerStop(EmptyParams::default())),
    )
    .await
    .unwrap()
    .unwrap();
    client_b
        .request(server_start(None, None, false))
        .await
        .unwrap();
    let mut reclaim = tokio::spawn(async move {
        https_request(
            server.port,
            &certificate,
            Method::POST,
            &format!("/api/v1/transfers/{}/reclaim", transfer.transfer_id),
            Some(&token),
            &[],
            serde_json::to_vec(&json!({"fresh": true})).unwrap(),
        )
        .await
    });
    assert!(
        timeout(Duration::from_millis(100), &mut reclaim)
            .await
            .is_err()
    );
    assert_eq!(assert_hash_events(&gates, pid).len(), 1);
    fs::remove_file(gates.join("hold")).unwrap();
    let response = timeout(Duration::from_secs(5), reclaim)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)]
async fn p36_receive_commit_and_restart_share_two_hash_jobs_with_export_preparation() {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let gates = home_b.path().join("hash-pool");
    fs::create_dir(&gates).unwrap();
    fs::write(gates.join("hold"), "hold").unwrap();
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a);
    let client_b = v1_client(&home_b)
        .with_daemon_environment("MODELSHIP_V1_TEST_HASH_POOL_DIR", gates.clone());
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    let initial_pid = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(initial_pid);
    let source = home_b.path().join("pool-source");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("weights.bin"), b"separate export digest").unwrap();
    let import_id = import_submitted(
        client_b
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source).unwrap(),
                name: Some(local_model_name("pool-source").unwrap()),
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
    let source_model = Registry::open(&registry_path)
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
    let mut transfers = Vec::new();
    let mut receive_task_ids = Vec::new();
    for index in 0..3 {
        let transfer = prepare_direct_transfer_for_commit(
            server.port,
            &certificate,
            &token,
            &format!("Pool-Receive-{index}"),
        )
        .await;
        let response = https_request(
            server.port,
            &certificate,
            Method::POST,
            &format!("/api/v1/transfers/{}/commit", transfer.transfer_id),
            Some(&token),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let registry = Registry::open(&registry_path).unwrap();
        let row = registry
            .transfer_for_operation(&transfer.operation_id)
            .unwrap()
            .unwrap();
        assert_eq!(row.lifecycle_state, TransferLifecycleState::CommitDecided);
        receive_task_ids.push(row.current_receive_task_id.unwrap());
        transfers.push(transfer);
    }
    let export_id = create_export(
        server.port,
        &certificate,
        &token,
        source_model.as_str(),
        None,
        "pool-export",
    )
    .await;
    let mut labels = transfers
        .iter()
        .map(|transfer| format!("receive-{}", transfer.transfer_id))
        .collect::<Vec<_>>();
    labels.push(format!("export-{export_id}"));
    wait_for_hash_contention(&gates, &labels).await;
    assert_eq!(assert_hash_events(&gates, initial_pid).len(), 2);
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
    let revoked = timeout(
        Duration::from_secs(2),
        client_a.request(IpcMethod::AuthLogout(AuthLogoutParams {
            remote: Some("source".to_owned()),
            all: false,
        })),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        logout_result(revoked).items[0].server_revocation,
        ServerRevocationState::Revoked
    );
    for transfer in &transfers {
        assert_eq!(
            direct_transfer_status(server.port, &certificate, &token, &transfer.transfer_id)
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    kill(Pid::from_raw(initial_pid.cast_signed()), Signal::SIGKILL).unwrap();
    wait_for_process_exit(initial_pid).await;
    for entry in fs::read_dir(&gates).unwrap() {
        let path = entry.unwrap().path();
        if matches!(
            path.extension().and_then(|value| value.to_str()),
            Some("queued" | "entered")
        ) {
            fs::remove_file(path).unwrap();
        }
    }
    let restarted_pid = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(restarted_pid);
    wait_for_server_state(&client_b, ServerRuntimeState::Running).await;
    wait_for_hash_contention(&gates, &labels).await;
    let renewed = timeout(
        Duration::from_secs(2),
        client_a.request(login("source", None, &key, None)),
    )
    .await
    .unwrap()
    .unwrap();
    let renewed = login_result(renewed);
    let token = fs::read_to_string(
        home_a
            .path()
            .join("remote/credentials")
            .join(format!("{}.access", renewed.session_id)),
    )
    .unwrap()
    .trim()
    .to_owned();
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
    for transfer in &transfers {
        assert_eq!(
            direct_transfer_status(server.port, &certificate, &token, &transfer.transfer_id)
                .await
                .status(),
            StatusCode::OK
        );
    }
    fs::remove_file(gates.join("hold")).unwrap();
    for (index, transfer) in transfers.iter().enumerate() {
        let status = wait_for_transfer_state(
            server.port,
            &certificate,
            &token,
            &transfer.transfer_id,
            "completed",
        )
        .await;
        assert_eq!(
            status["receipt"]["operation_id"],
            transfer.operation_id.as_str()
        );
        assert_eq!(
            status["receipt"]["receive_task_id"],
            receive_task_ids[index].as_str()
        );
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = https_request(
            server.port,
            &certificate,
            Method::GET,
            &format!("/api/v1/exports/{export_id}"),
            Some(&token),
            &[],
            Vec::new(),
        )
        .await;
        assert_eq!(status.status(), StatusCode::OK);
        let status: serde_json::Value = serde_json::from_slice(status.body()).unwrap();
        if status["state"] == "ready" {
            break;
        }
        assert_eq!(status["state"], "preparing");
        assert!(
            Instant::now() < deadline,
            "export did not finish after the shared hash barrier was released"
        );
        sleep(Duration::from_millis(10)).await;
    }
    let entered = assert_hash_events(&gates, restarted_pid);
    assert!(
        labels.iter().all(|label| entered.contains(label)),
        "not all receive/export paths used the instrumented shared pool: {entered:?}"
    );
    let registry = Registry::open(&registry_path).unwrap();
    assert_eq!(registry.models().unwrap().len(), 4);
    assert_eq!(registry.tasks().unwrap().len(), 4);
}
