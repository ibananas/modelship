#[allow(clippy::wildcard_imports)]
use super::*;

fn long_path_source(root: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let prefix = (0..15)
        .map(|level| format!("level-{level:02}-{}", "x".repeat(180)))
        .collect::<Vec<_>>()
        .join("/");
    fs::create_dir_all(root.join(&prefix)).unwrap();
    (0..300)
        .map(|index| {
            let path = format!("{prefix}/file-{index:04}.bin");
            assert!(path.len() > 2800 && path.len() < 3200);
            let bytes = if index == 0 {
                vec![7_u8; 16 * 1024 * 1024 + 10]
            } else if index % 17 == 0 {
                Vec::new()
            } else {
                format!("long-path-payload-{index}").into_bytes()
            };
            fs::write(root.join(&path), &bytes).unwrap();
            (path, bytes)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn p36_push_long_paths_align_independent_pages_on_resume_fresh_and_restart() {
    for fresh in [false, true] {
        long_path_push_attempt(fresh).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn long_path_push_attempt(fresh: bool) {
    let home_a = TempDir::new().unwrap();
    let home_b = TempDir::new().unwrap();
    let gates = home_a.path().join("upload-gates");
    fs::create_dir(&gates).unwrap();
    let source = home_a.path().join("long-source");
    let files = long_path_source(&source);
    let guard = ProcessGuard::default();
    let client_a = v1_client(&home_a)
        .with_daemon_environment("MODELSHIP_V1_TEST_PUSH_ACK_GATE_DIR", gates.clone());
    let client_b = v1_client(&home_b);
    let pid_a = client_a.ensure_ready().await.unwrap().daemon_pid;
    let pid_b = client_b.ensure_ready().await.unwrap().daemon_pid;
    guard.track(pid_a);
    guard.track(pid_b);
    let import = import_submitted(
        client_a
            .request(IpcMethod::ImportSubmit(ImportRequest {
                source_path: CanonicalPath::new(source).unwrap(),
                name: Some(local_model_name("Long-Pages").unwrap()),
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
        client_a.watch(import.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let path_a = client_a.paths().home.join("registry-v2.db");
    let path_b = client_b.paths().home.join("registry-v2.db");
    let model_id = Registry::open(&path_a)
        .unwrap()
        .task(&import)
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
    login_result(
        client_a
            .request(login(
                &server.connect_endpoints[0],
                Some("destination"),
                &key,
                Some(&server.tls_spki_sha256),
            ))
            .await
            .unwrap(),
    );
    let push = submitted(
        client_a
            .request(IpcMethod::PushSubmit(PushSubmitParams {
                model_id,
                remote: "destination".to_owned(),
                background: true,
            }))
            .await
            .unwrap(),
    );
    wait_for_file(&gates.join(format!("{push}.entered"))).await;
    let operation = {
        let registry = Registry::open(&path_a).unwrap();
        let page = registry
            .modelship_push_manifest_page(&push, 0)
            .unwrap()
            .unwrap();
        assert!(page.items.len() < 128 && !page.final_page);
        let second = registry
            .modelship_push_manifest_page(&push, 1)
            .unwrap()
            .unwrap();
        assert!(page.items.len() + second.items.len() < 256);
        let TaskInput::ModelshipPush(details) = registry.task_input(&push).unwrap() else {
            unreachable!()
        };
        details.operation_id
    };
    let transfer = Registry::open(&path_b)
        .unwrap()
        .transfer_for_operation(&operation)
        .unwrap()
        .unwrap();
    let offsets = Registry::open(&path_b)
        .unwrap()
        .transfer_offset_page(&transfer.transfer_id, None, 256)
        .unwrap();
    assert_eq!(offsets.items.len(), 256);
    assert_eq!(offsets.items[0].durable_offset, 8 * 1024 * 1024);
    assert!(!offsets.items[0].completed && offsets.has_more);
    client_a
        .request(IpcMethod::TaskCancel(ExactTaskParams {
            task_id: push.clone(),
        }))
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal_task(&client_a, &push).await.status,
        TaskStatus::Canceled
    );
    for pid in [pid_a, pid_b] {
        kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL).unwrap();
        wait_for_process_exit(pid).await;
    }
    guard.track(client_b.ensure_ready().await.unwrap().daemon_pid);
    guard.track(client_a.ensure_ready().await.unwrap().daemon_pid);
    wait_for_server_state(&client_b, ServerRuntimeState::Running).await;
    let retry = submitted(
        client_a
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: push,
                fresh,
                background: true,
            }))
            .await
            .unwrap(),
    );
    wait_for_file(&gates.join(format!("{retry}.entered"))).await;
    let registry_b = Registry::open(&path_b).unwrap();
    let retained = registry_b
        .transfer_for_operation(&operation)
        .unwrap()
        .unwrap();
    assert_eq!(retained.transfer_id, transfer.transfer_id);
    let offset = registry_b
        .transfer_offset_page(&retained.transfer_id, None, 1)
        .unwrap();
    assert_eq!(
        offset.items[0].durable_offset,
        if fresh { 8 } else { 16 } * 1024 * 1024
    );
    drop(registry_b);
    fs::write(gates.join(format!("{retry}.release")), "release").unwrap();
    let documents = client_a.watch(retry.clone(), None).await.unwrap();
    assert!(
        matches!(documents.last(), Some(OutputDocument::TaskCompleted(_))),
        "{documents:#?}"
    );
    let receipts = documents
        .iter()
        .filter_map(|document| match document {
            OutputDocument::TransferReceipt(receipt) => Some(&receipt.data),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].operation_id, operation);
    let registry_b = Registry::open(&path_b).unwrap();
    let model = registry_b.model(&receipts[0].remote_model_id).unwrap();
    assert_eq!(model.file_count, Some(300));
    for (path, expected) in &files {
        assert_eq!(
            fs::read(model.final_path.as_path().join(path)).unwrap(),
            *expected
        );
    }
    assert_eq!(registry_b.models().unwrap().len(), 1);
    assert_eq!(
        registry_b.task(&receipts[0].remote_task_id).unwrap().status,
        TaskStatus::Completed
    );
}
