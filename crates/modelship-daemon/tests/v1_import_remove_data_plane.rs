use std::fs::{self, FileTimes, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use modelship_cli::v1::client::ClientError;
use modelship_cli::v1::client::V1Client;
use modelship_core::v1::config::{ConfigStore, ConfigUpdate};
use modelship_core::v1::contract::{False, OutputDocument, RemovedModel, TaskDetail};
use modelship_core::v1::domain::{
    CanonicalPath, ErrorCode, ModelId, ModelSource, Ownership, TaskId, TaskStatus,
};
use modelship_core::v1::ipc::{
    ExactTaskParams, IpcMethod, IpcResult, MAX_PAGE_SIZE, RemoveCommitRequest, RemovePlanRequest,
};
use modelship_core::v1::registry::{Registry, TaskInput};
use modelship_core::v1::request::{ImportRequest, PullRequest, TargetQuery, local_model_name};
use tempfile::TempDir;
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};

const WAIT: Duration = Duration::from_secs(15);

fn daemon_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_modelshipd"))
}

fn client(home: &TempDir) -> V1Client {
    V1Client::new(home.path(), daemon_binary())
}

fn start_daemon(
    home: &TempDir,
    import_crash: Option<&str>,
    commit_crash: Option<&str>,
    import_fault: Option<&str>,
) -> Child {
    start_daemon_with_delay(home, import_crash, commit_crash, import_fault, None)
}

fn start_daemon_with_delay(
    home: &TempDir,
    import_crash: Option<&str>,
    commit_crash: Option<&str>,
    import_fault: Option<&str>,
    chunk_delay_ms: Option<u64>,
) -> Child {
    let mut command = Command::new(daemon_binary());
    command
        .arg("--v1")
        .arg("--home")
        .arg(home.path())
        .env_remove("MODELSHIP_V1_FAKE_STEP_MS")
        .env_remove("MODELSHIP_V1_IMPORT_CRASH_POINT")
        .env_remove("MODELSHIP_V1_COMMIT_CRASH_POINT")
        .env_remove("MODELSHIP_V1_IMPORT_FAULT")
        .env_remove("MODELSHIP_V1_IMPORT_CHUNK_DELAY_MS")
        .env_remove("MODELSHIP_V1_IMPORT_METRICS_PATH")
        .env(
            "MODELSHIP_V1_IMPORT_METRICS_PATH",
            home.path().join("import-io.jsonl"),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(point) = import_crash {
        command.env("MODELSHIP_V1_IMPORT_CRASH_POINT", point);
    }
    if let Some(point) = commit_crash {
        command.env("MODELSHIP_V1_COMMIT_CRASH_POINT", point);
    }
    if let Some(fault) = import_fault {
        command.env("MODELSHIP_V1_IMPORT_FAULT", fault);
    }
    if let Some(milliseconds) = chunk_delay_ms {
        command.env(
            "MODELSHIP_V1_IMPORT_CHUNK_DELAY_MS",
            milliseconds.to_string(),
        );
    }
    command.spawn().unwrap()
}

fn start_daemon_with_concurrency_hooks(home: &TempDir) -> Child {
    let fixture = home.path().join("pull-fixture.json");
    fs::write(
        &fixture,
        serde_json::to_vec(&serde_json::json!({
            "huggingface": {
                "revision": "revision-1",
                "download_release_file": home.path().join("download.release"),
                "files": [{"relative_path": "model.bin", "content": "verified weights"}]
            }
        }))
        .unwrap(),
    )
    .unwrap();
    Command::new(daemon_binary())
        .arg("--v1")
        .arg("--home")
        .arg(home.path())
        .env("MODELSHIP_ADAPTER_FIXTURE", fixture)
        .env_remove("MODELSHIP_V1_FAKE_STEP_MS")
        .env("MODELSHIP_V1_IMPORT_CHUNK_DELAY_MS", "50")
        .env(
            "MODELSHIP_V1_IMPORT_METRICS_PATH",
            home.path().join("import-io.jsonl"),
        )
        .env_remove("MODELSHIP_V1_IMPORT_CRASH_POINT")
        .env_remove("MODELSHIP_V1_COMMIT_CRASH_POINT")
        .env_remove("MODELSHIP_V1_IMPORT_FAULT")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn wait_ready(home: &TempDir, child: &mut Child) {
    let socket = home.path().join("daemon-v1.sock");
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(
            child.try_wait().unwrap().is_none(),
            "import daemon exited before becoming ready"
        );
        if UnixStream::connect(&socket).await.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "import daemon did not become ready"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_exit(child: &mut Child) {
    tokio::time::timeout(WAIT, child.wait())
        .await
        .expect("crashing import daemon did not exit")
        .unwrap();
}

async fn stop_daemon(child: &mut Child) {
    if child.try_wait().unwrap().is_none() {
        child.start_kill().unwrap();
    }
    let _ = child.wait().await;
}

fn write_model(path: &Path, payload: &[u8]) {
    fs::create_dir_all(path.join("weights")).unwrap();
    fs::write(path.join(".modelship-model"), b"").unwrap();
    fs::write(path.join("config.json"), b"{}").unwrap();
    fs::write(path.join("weights/model.safetensors"), payload).unwrap();
}

fn import_request(
    source: &Path,
    storage_root: Option<&Path>,
    recursive: bool,
    replace: bool,
) -> ImportRequest {
    ImportRequest {
        source_path: CanonicalPath::new(source.canonicalize().unwrap()).unwrap(),
        recursive,
        name: (!recursive)
            .then(|| local_model_name(source.file_name().unwrap().to_str().unwrap()).unwrap()),
        label: None,
        copy: storage_root.is_some(),
        storage_root: storage_root.map(|root| CanonicalPath::new(root).unwrap()),
        background: true,
        replace,
    }
}

fn copy_import_request(source: &Path, storage_root: Option<&Path>) -> ImportRequest {
    ImportRequest {
        source_path: CanonicalPath::new(source.canonicalize().unwrap()).unwrap(),
        recursive: false,
        name: Some(local_model_name(source.file_name().unwrap().to_str().unwrap()).unwrap()),
        label: None,
        copy: true,
        storage_root: storage_root.map(|root| CanonicalPath::new(root).unwrap()),
        background: true,
        replace: false,
    }
}

fn named_copy_import_request(
    source: &Path,
    storage_root: &Path,
    name: &str,
    replace: bool,
) -> ImportRequest {
    let mut request = import_request(source, Some(storage_root), false, replace);
    request.name = Some(local_model_name(name).unwrap());
    request
}

fn configure_storage(home: &TempDir, storage_root: &Path) {
    ConfigStore::from_home(home.path().to_path_buf())
        .update(&ConfigUpdate {
            storage: Some(CanonicalPath::new(storage_root).unwrap()),
            ..ConfigUpdate::default()
        })
        .unwrap();
}

fn submitted(result: IpcResult) -> Vec<TaskId> {
    let IpcResult::Documents(documents) = result else {
        panic!("expected import document batch");
    };
    assert!(matches!(
        documents.first(),
        Some(OutputDocument::ImportPlan(_))
    ));
    let Some(OutputDocument::ImportSubmitted(envelope)) = documents.get(1) else {
        panic!("expected import_submitted after import_plan");
    };
    envelope
        .data
        .items
        .iter()
        .map(|item| item.task_id.clone())
        .collect()
}

fn submitted_pull(result: IpcResult) -> TaskId {
    let IpcResult::Document(document) = result else {
        panic!("expected pull task document");
    };
    let OutputDocument::TaskSubmitted(envelope) = *document else {
        panic!("expected task_submitted");
    };
    envelope.data.task.task_id
}

fn removed_items(result: IpcResult) -> Vec<RemovedModel> {
    let IpcResult::Document(document) = result else {
        panic!("expected remove document");
    };
    let OutputDocument::ModelsRemoved(envelope) = *document else {
        panic!("expected models_removed");
    };
    envelope.data.items
}

fn task_target(task_id: &TaskId) -> ExactTaskParams {
    ExactTaskParams {
        task_id: task_id.clone(),
    }
}

async fn terminal(client: &V1Client, task_id: &TaskId) -> TaskDetail {
    let documents = client
        .watch(task_id.clone(), None)
        .await
        .expect("task watch failed");
    match documents.last().expect("task watch returned no documents") {
        OutputDocument::TaskCompleted(envelope) => envelope.data.task.clone(),
        OutputDocument::TaskFailed(envelope) => envelope.data.task.clone(),
        OutputDocument::TaskCanceled(envelope) => envelope.data.task.clone(),
        other => panic!("task watch did not terminate: {other:?}"),
    }
}

async fn wait_for_status(home: &TempDir, task_id: &TaskId, expected: TaskStatus) {
    let deadline = Instant::now() + WAIT;
    loop {
        if registry(home).task(task_id).unwrap().status == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "task {task_id} did not reach {expected}"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

fn registry(home: &TempDir) -> Registry {
    Registry::open(&home.path().join("registry-v2.db")).unwrap()
}

fn model_size(path: &Path) -> u64 {
    let mut total = 0_u64;
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                pending.push(entry.path());
            } else {
                total += metadata.len();
            }
        }
    }
    total
}

async fn import_metrics(home: &TempDir, task_id: &TaskId) -> serde_json::Value {
    let path = home.path().join("import-io.jsonl");
    let deadline = Instant::now() + WAIT;
    loop {
        if let Ok(contents) = fs::read_to_string(&path)
            && let Some(metrics) = contents
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .find(|value| value["task_id"] == task_id.as_str())
        {
            return metrics;
        }
        assert!(
            Instant::now() < deadline,
            "missing I/O metrics for {task_id}"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(target_os = "linux")]
fn process_rss_kib(child: &Child) -> u64 {
    let status = fs::read_to_string(format!("/proc/{}/status", child.id().unwrap())).unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.split_whitespace().next())
        .unwrap()
        .parse()
        .unwrap()
}

async fn remove(client: &V1Client, model_id: &ModelId) -> RemovedModel {
    let query = TargetQuery::model_id_filter(model_id.as_str().parse().unwrap());
    let plan = client
        .request(IpcMethod::ModelRemovePlan(RemovePlanRequest {
            query,
            all_revisions: false,
            cursor: None,
            limit: MAX_PAGE_SIZE,
            expected_plan_digest: None,
        }))
        .await
        .unwrap();
    let IpcResult::RemovePlan(plan) = plan else {
        panic!("expected remove plan");
    };
    let item = plan.items.first().expect("single remove plan item");
    let result = client
        .request(IpcMethod::ModelRemove(RemoveCommitRequest::One {
            model_id: item.model_id.clone(),
            expected_state_version: item.expected_state_version,
        }))
        .await
        .unwrap();
    let mut items = removed_items(result);
    assert_eq!(items.len(), 1);
    items.remove(0)
}

async fn remove_all(client: &V1Client, query: TargetQuery) -> Vec<RemovedModel> {
    let plan = client
        .request(IpcMethod::ModelRemovePlan(RemovePlanRequest {
            query: query.clone(),
            all_revisions: true,
            cursor: None,
            limit: MAX_PAGE_SIZE,
            expected_plan_digest: None,
        }))
        .await
        .unwrap();
    let IpcResult::RemovePlan(plan) = plan else {
        panic!("expected remove plan");
    };
    removed_items(
        client
            .request(IpcMethod::ModelRemove(RemoveCommitRequest::All {
                query,
                plan_digest: plan.plan_digest,
            }))
            .await
            .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_capacity_does_not_limit_or_block_imports() {
    let home = TempDir::new().unwrap();
    ConfigStore::from_home(home.path().to_path_buf())
        .update(&ConfigUpdate {
            pull_concurrency: Some(1),
            ..ConfigUpdate::default()
        })
        .unwrap();
    let first_source = home.path().join("local-a");
    let second_source = home.path().join("local-b");
    write_model(&first_source, &vec![b'a'; 16 * 1024 * 1024]);
    write_model(&second_source, &vec![b'b'; 16 * 1024 * 1024]);
    let pull_storage = home.path().join("pull-storage");

    let mut daemon = start_daemon_with_concurrency_hooks(&home);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);
    let first_pull = submitted_pull(
        client
            .request(IpcMethod::PullSubmit(PullRequest {
                model: "huggingface:Acme/First@revision-1".parse().unwrap(),
                storage_root: Some(CanonicalPath::new(pull_storage.clone()).unwrap()),
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );
    let second_pull = submitted_pull(
        client
            .request(IpcMethod::PullSubmit(PullRequest {
                model: "huggingface:Acme/Second@revision-1".parse().unwrap(),
                storage_root: Some(CanonicalPath::new(pull_storage.clone()).unwrap()),
                background: true,
                replace: false,
            }))
            .await
            .unwrap(),
    );

    let deadline = Instant::now() + WAIT;
    loop {
        let registry = registry(&home);
        if registry.task(&first_pull).unwrap().status.is_active()
            && registry.task(&second_pull).unwrap().status == TaskStatus::Queued
        {
            break;
        }
        assert!(Instant::now() < deadline, "pull limit was not enforced");
        sleep(Duration::from_millis(10)).await;
    }

    let first_import = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &first_source,
                None,
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let second_import = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &second_source,
                None,
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);

    let deadline = Instant::now() + WAIT;
    loop {
        let registry = registry(&home);
        let first_status = registry.task(&first_import).unwrap().status;
        let second_status = registry.task(&second_import).unwrap().status;
        let blocked_pull = registry.task(&second_pull).unwrap().status;
        if first_status.is_active()
            && second_status.is_active()
            && blocked_pull == TaskStatus::Queued
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "imports did not bypass full pull capacity: {first_status}, {second_status}, {blocked_pull}"
        );
        sleep(Duration::from_millis(10)).await;
    }

    for task_id in [first_pull, second_pull, first_import, second_import] {
        client
            .request(IpcMethod::TaskCancel(task_target(&task_id)))
            .await
            .unwrap();
    }
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_recursive_import_rejects_before_creating_any_task() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("oversized-batch");
    fs::create_dir(&source).unwrap();
    for index in 0..4096 {
        let name = format!("m{index:04}-{}", "x".repeat(120));
        let model = source.join(name);
        fs::create_dir(&model).unwrap();
        fs::write(model.join(".modelship-model"), b"").unwrap();
    }
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let error = client
        .request(IpcMethod::ImportSubmit(import_request(
            &source, None, true, false,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::IpcFrameTooLarge);
    assert!(registry(&home).tasks().unwrap().is_empty());
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_import_rehashes_reuses_and_requires_replace_for_changes() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("External-Model");
    write_model(&source, b"one");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let first_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let first = terminal(&client, &first_task).await;
    assert_eq!(first.status, TaskStatus::Completed);
    let first_model = first.model_id.unwrap();
    let first_record = registry(&home).model(&first_model).unwrap();
    assert_eq!(first_record.resolved_revision.len(), 40);
    assert_eq!(first_record.content_digest.unwrap().as_str().len(), 64);
    assert_eq!(first_record.file_count, Some(3));

    let repeated_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &repeated_task).await.model_id,
        Some(first_model.clone())
    );

    let weight = source.join("weights/model.safetensors");
    let old_modified = weight.metadata().unwrap().modified().unwrap();
    fs::write(&weight, b"two").unwrap();
    OpenOptions::new()
        .write(true)
        .open(&weight)
        .unwrap()
        .set_times(FileTimes::new().set_modified(old_modified))
        .unwrap();
    let changed_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let changed = terminal(&client, &changed_task).await;
    assert_eq!(changed.status, TaskStatus::Failed);
    assert!(changed.model_id.is_none());
    assert_eq!(
        changed.error.as_ref().unwrap().code,
        ErrorCode::LocalContentChanged
    );
    assert!(changed.error.unwrap().action.unwrap().contains("--replace"));

    let replacement_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, true,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let replacement = terminal(&client, &replacement_task).await;
    let replacement_model = replacement.model_id.unwrap();
    assert_ne!(replacement_model, first_model);
    let db = registry(&home);
    assert!(db.model(&first_model).unwrap().superseded_at.is_some());
    assert_eq!(
        db.visible_models().unwrap()[0].model_id,
        replacement_model.clone()
    );
    drop(db);

    fs::write(&weight, b"one").unwrap();
    let superseded_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, true,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let superseded = terminal(&client, &superseded_task).await;
    assert_eq!(superseded.status, TaskStatus::Failed);
    assert_eq!(superseded.error.unwrap().code, ErrorCode::StateConflict);
    assert_eq!(
        registry(&home).visible_models().unwrap()[0].model_id,
        replacement_model
    );
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_import_reloads_configured_storage_and_honors_explicit_to() {
    let home = TempDir::new().unwrap();
    let configured_a = home.path().join("configured-a");
    let configured_b = home.path().join("configured-b");
    let explicit = home.path().join("explicit");
    let source_a = home.path().join("Configured-A");
    let source_b = home.path().join("Configured-B");
    let source_explicit = home.path().join("Explicit");
    write_model(&source_a, b"a");
    write_model(&source_b, b"b");
    write_model(&source_explicit, b"explicit");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    configure_storage(&home, &configured_a);
    let first_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(copy_import_request(
                &source_a, None,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &first_task).await.status,
        TaskStatus::Completed
    );

    configure_storage(&home, &configured_b);
    let second_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(copy_import_request(
                &source_b, None,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &second_task).await.status,
        TaskStatus::Completed
    );

    let explicit_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(copy_import_request(
                &source_explicit,
                Some(&explicit),
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &explicit_task).await.status,
        TaskStatus::Completed
    );

    let registry = registry(&home);
    for (task_id, expected) in [
        (&first_task, &configured_a),
        (&second_task, &configured_b),
        (&explicit_task, &explicit),
    ] {
        let TaskInput::Import { storage_root, .. } = registry.task_input(task_id).unwrap() else {
            panic!("expected import input");
        };
        assert_eq!(storage_root.as_path(), expected);
        let model_id = registry.task(task_id).unwrap().model_id.unwrap();
        assert!(
            registry
                .model(&model_id)
                .unwrap()
                .final_path
                .as_path()
                .starts_with(expected)
        );
    }
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recursive_preflight_wraps_candidate_errors_and_creates_no_tasks() {
    let home = TempDir::new().unwrap();
    let root = home.path().join("batch");
    let first_source = root.join("Model-A");
    let second_source = root.join("Model-B");
    write_model(&first_source, b"a");
    write_model(&second_source, b"b");
    std::os::unix::fs::symlink("config.json", second_source.join("unsafe-link")).unwrap();
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let error = client
        .request(IpcMethod::ImportSubmit(import_request(
            &root, None, true, false,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::ImportBatchInvalid);
    assert!(registry(&home).tasks().unwrap().is_empty());

    fs::remove_file(second_source.join("unsafe-link")).unwrap();
    let invalid_name = root.join("Invalid Name");
    write_model(&invalid_name, b"invalid-name");
    let error = client
        .request(IpcMethod::ImportSubmit(import_request(
            &root, None, true, false,
        )))
        .await
        .unwrap_err();
    let ClientError::Remote(error) = error else {
        panic!("expected recursive preflight error from daemon");
    };
    assert_eq!(error.code, ErrorCode::ImportBatchInvalid);
    assert_eq!(error.details["cause_code"], "INVALID_NAME");
    assert!(registry(&home).tasks().unwrap().is_empty());
    fs::remove_dir_all(invalid_name).unwrap();

    let nested_storage = first_source.join("managed");
    let error = client
        .request(IpcMethod::ImportSubmit(import_request(
            &root,
            Some(&nested_storage),
            true,
            false,
        )))
        .await
        .unwrap_err();
    let ClientError::Remote(error) = error else {
        panic!("expected recursive storage preflight error from daemon");
    };
    assert_eq!(error.code, ErrorCode::ImportBatchInvalid);
    assert_eq!(error.details["cause_code"], "PATH_OUTSIDE_ROOT");
    assert!(registry(&home).tasks().unwrap().is_empty());
    fs::remove_dir_all(nested_storage).unwrap();
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recursive_batch_and_remove_recovery_keep_every_file() {
    let home = TempDir::new().unwrap();
    let root = home.path().join("batch");
    let first_source = root.join("Model-A");
    let second_source = root.join("Model-B");
    write_model(&first_source, b"a");
    write_model(&second_source, b"b");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);
    let tasks = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &root, None, true, false,
            )))
            .await
            .unwrap(),
    );
    assert_eq!(tasks.len(), 2);
    let mut completed = Vec::new();
    for task in &tasks {
        let detail = terminal(&client, task).await;
        assert_eq!(detail.status, TaskStatus::Completed);
        completed.push(detail);
    }
    assert_eq!(registry(&home).visible_models().unwrap().len(), 2);

    let first_source_path = CanonicalPath::new(first_source.canonicalize().unwrap()).unwrap();
    let db = registry(&home);
    let first_detail = completed
        .iter()
        .find(|detail| {
            matches!(
                db.task_input(&detail.task_id).unwrap(),
                TaskInput::Import { source_path, .. } if source_path == first_source_path
            )
        })
        .unwrap();
    let first_model = db.model(first_detail.model_id.as_ref().unwrap()).unwrap();
    let removed = remove(&client, &first_model.model_id).await;
    assert!(removed.changed);
    assert!(removed.path_existed);
    assert_eq!(removed.files_deleted, False);
    assert_eq!(
        fs::read(first_source.join("weights/model.safetensors")).unwrap(),
        b"a"
    );
    assert!(!remove(&client, &first_model.model_id).await.changed);

    let recovery_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &first_source,
                None,
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let first_model_id = first_model.model_id.clone();
    assert_eq!(
        terminal(&client, &recovery_task).await.model_id,
        Some(first_model_id.clone())
    );

    assert!(remove(&client, &first_model_id).await.changed);
    fs::write(first_source.join("weights/model.safetensors"), b"changed").unwrap();
    let changed_recovery = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &first_source,
                None,
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let changed_model = terminal(&client, &changed_recovery).await.model_id.unwrap();
    assert_ne!(changed_model, first_model_id);
    assert!(
        registry(&home)
            .model(&first_model_id)
            .unwrap()
            .removed_at
            .is_some()
    );
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn import_paths_have_bounded_logical_io() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("IO-Model");
    let storage = home.path().join("storage");
    write_model(&source, &vec![1_u8; 2 * 1024 * 1024]);
    let size = model_size(&source);
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let external = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &external).await.status,
        TaskStatus::Completed
    );
    let metrics = import_metrics(&home, &external).await;
    assert_eq!(metrics["source_bytes_read"].as_u64(), Some(size));
    assert_eq!(metrics["staging_bytes_read"].as_u64(), Some(0));
    assert_eq!(metrics["target_bytes_read"].as_u64(), Some(0));
    assert_eq!(metrics["staging_bytes_written"].as_u64(), Some(0));

    let first_managed = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &first_managed).await.status,
        TaskStatus::Completed
    );
    let metrics = import_metrics(&home, &first_managed).await;
    assert_eq!(metrics["source_bytes_read"].as_u64(), Some(size));
    assert_eq!(metrics["staging_bytes_read"].as_u64(), Some(size));
    assert_eq!(metrics["target_bytes_read"].as_u64(), Some(0));
    assert_eq!(metrics["staging_bytes_written"].as_u64(), Some(size));

    let repeated = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &repeated).await.status,
        TaskStatus::Completed
    );
    let metrics = import_metrics(&home, &repeated).await;
    assert_eq!(metrics["source_bytes_read"].as_u64(), Some(size));
    assert_eq!(metrics["staging_bytes_read"].as_u64(), Some(0));
    assert_eq!(metrics["target_bytes_read"].as_u64(), Some(0));
    assert_eq!(metrics["staging_bytes_written"].as_u64(), Some(0));

    fs::write(
        source.join("weights/model.safetensors"),
        vec![2_u8; 2 * 1024 * 1024],
    )
    .unwrap();
    let candidate_miss = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &candidate_miss).await.status,
        TaskStatus::Completed
    );
    let metrics = import_metrics(&home, &candidate_miss).await;
    assert_eq!(metrics["source_bytes_read"].as_u64(), Some(size * 2));
    assert_eq!(metrics["staging_bytes_read"].as_u64(), Some(size));
    assert_eq!(metrics["target_bytes_read"].as_u64(), Some(0));
    assert_eq!(metrics["staging_bytes_written"].as_u64(), Some(size));
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_candidate_miss_keeps_large_copy_progress_monotonic() {
    let home = TempDir::new().unwrap();
    let storage = home.path().join("storage");
    let seed = home.path().join("Seed-Model");
    write_model(&seed, b"existing managed object");
    let mut daemon = start_daemon_with_delay(&home, None, None, None, Some(100));
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);
    let seed_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &seed,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let seed_model = terminal(&client, &seed_task).await.model_id.unwrap();

    let source = home.path().join("Large-Candidate-Miss");
    let payload = vec![7_u8; 8 * 1024 * 1024];
    write_model(&source, &payload);
    fs::write(source.join("zempty"), b"").unwrap();
    let task_id = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let task = terminal(&client, &task_id).await;
    assert_eq!(task.status, TaskStatus::Completed, "{task:?}");
    assert_eq!(task.progress.bytes_completed, model_size(&source));
    let model = registry(&home).model(&task.model_id.unwrap()).unwrap();
    assert_eq!(
        fs::read(model.final_path.as_path().join("weights/model.safetensors")).unwrap(),
        payload
    );
    assert_eq!(
        fs::metadata(model.final_path.as_path().join("zempty"))
            .unwrap()
            .len(),
        0
    );
    let seed = registry(&home).model(&seed_model).unwrap();
    assert_eq!(
        fs::read(seed.final_path.as_path().join("weights/model.safetensors")).unwrap(),
        b"existing managed object"
    );
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn import_cancel_stops_resolving_copying_and_verifying_work() {
    for (expected, managed, delay_ms) in [
        (TaskStatus::Resolving, false, 500),
        (TaskStatus::Copying, true, 100),
        (TaskStatus::Verifying, true, 100),
    ] {
        let home = TempDir::new().unwrap();
        let source = home.path().join(format!("Cancel-{expected}"));
        let storage = home.path().join("storage");
        write_model(&source, &vec![3_u8; 16 * 1024 * 1024]);
        let mut daemon = start_daemon_with_delay(&home, None, None, None, Some(delay_ms));
        wait_ready(&home, &mut daemon).await;
        let client = client(&home);
        let task_id = submitted(
            client
                .request(IpcMethod::ImportSubmit(import_request(
                    &source,
                    managed.then_some(storage.as_path()),
                    false,
                    false,
                )))
                .await
                .unwrap(),
        )
        .remove(0);
        wait_for_status(&home, &task_id, expected).await;
        client
            .request(IpcMethod::TaskCancel(task_target(&task_id)))
            .await
            .unwrap();
        let task = terminal(&client, &task_id).await;
        assert_eq!(task.status, TaskStatus::Canceled);
        assert_eq!(task.model_id, None);
        if managed {
            let staging = storage
                .join(".modelship-staging-v1")
                .join(task_id.as_str())
                .join("import");
            let deadline = Instant::now() + WAIT;
            while staging.exists() && Instant::now() < deadline {
                sleep(Duration::from_millis(20)).await;
            }
            assert!(!staging.exists(), "staging survived cancel in {expected}");
        }
        stop_daemon(&mut daemon).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_external_import_keeps_daemon_rss_bounded() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("Large-RSS-Model");
    write_model(&source, &vec![4_u8; 64 * 1024 * 1024]);
    let mut daemon = start_daemon_with_delay(&home, None, None, None, Some(50));
    wait_ready(&home, &mut daemon).await;
    let baseline = process_rss_kib(&daemon);
    let client = client(&home);
    let submitted_at = Instant::now();
    let task_id = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source, None, false, false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    wait_for_status(&home, &task_id, TaskStatus::Verifying).await;
    assert!(
        submitted_at.elapsed() < Duration::from_secs(1),
        "external import did not expose verifying within one second"
    );
    let verifying_at = Instant::now();
    let deadline = Instant::now() + WAIT;
    let mut peak = baseline;
    loop {
        peak = peak.max(process_rss_kib(&daemon));
        let status = registry(&home).task(&task_id).unwrap().status;
        if status.is_terminal() {
            assert_eq!(status, TaskStatus::Completed);
            break;
        }
        assert!(Instant::now() < deadline, "large import did not complete");
        sleep(Duration::from_millis(25)).await;
    }
    assert!(
        peak.saturating_sub(baseline) <= 16 * 1024,
        "daemon RSS grew from {baseline} KiB to {peak} KiB"
    );
    let progress_events = registry(&home)
        .task_events(&task_id, None)
        .unwrap()
        .into_iter()
        .filter(|event| event.event_type == "task_progress")
        .count();
    let allowed_progress_events =
        usize::try_from(verifying_at.elapsed().as_millis().div_ceil(500)).unwrap() + 1;
    assert!(
        progress_events <= allowed_progress_events,
        "persisted {progress_events} progress events; expected at most {allowed_progress_events}"
    );
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_copy_coexists_and_failed_rebuild_preserves_the_ready_snapshot() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("Managed-Model");
    let storage = home.path().join("storage");
    write_model(&source, b"old");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let first_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let first_model = terminal(&client, &first_task).await.model_id.unwrap();
    let first_path = registry(&home).model(&first_model).unwrap().final_path;
    assert_eq!(
        fs::read(first_path.as_path().join("weights/model.safetensors")).unwrap(),
        b"old"
    );

    stop_daemon(&mut daemon).await;
    daemon = start_daemon(&home, None, None, Some("corrupt_after_copy"));
    wait_ready(&home, &mut daemon).await;
    let failed_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                true,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let failed = terminal(&client, &failed_task).await;
    assert_eq!(failed.status, TaskStatus::Failed);
    assert_eq!(failed.error.unwrap().code, ErrorCode::IntegrityError);
    assert!(
        !storage
            .join(".modelship-staging-v1")
            .join(failed_task.as_str())
            .join("import")
            .exists()
    );
    assert_eq!(
        fs::read(first_path.as_path().join("weights/model.safetensors")).unwrap(),
        b"old"
    );

    stop_daemon(&mut daemon).await;
    daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    fs::write(source.join("weights/model.safetensors"), b"new").unwrap();
    let second_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let second_model = terminal(&client, &second_task).await.model_id.unwrap();
    assert_ne!(second_model, first_model);
    let records = registry(&home).visible_models().unwrap();
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|model| model.ownership == Ownership::Managed)
    );
    assert_eq!(
        fs::read(first_path.as_path().join("weights/model.safetensors")).unwrap(),
        b"old"
    );
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_names_reuse_one_content_addressed_managed_object() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("Shared-Content");
    let storage = home.path().join("storage");
    write_model(&source, b"shared-content");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let first_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(named_copy_import_request(
                &source,
                &storage,
                "First-Name",
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let first_model_id = terminal(&client, &first_task).await.model_id.unwrap();
    let second_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(named_copy_import_request(
                &source,
                &storage,
                "Second-Name",
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let second_model_id = terminal(&client, &second_task).await.model_id.unwrap();

    let database = registry(&home);
    let first = database.model(&first_model_id).unwrap();
    let second = database.model(&second_model_id).unwrap();
    assert_ne!(first.model_id, second.model_id);
    assert_eq!(first.final_path, second.final_path);
    assert_eq!(first.content_digest, second.content_digest);
    assert_eq!(
        first.final_path.as_path().parent(),
        Some(storage.join("local").as_path())
    );
    let digest_component = first
        .final_path
        .as_path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(digest_component.len(), 64);
    assert!(
        digest_component
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
    let object = database
        .local_managed_object(
            first.canonical_storage_root.as_ref().unwrap(),
            first.content_digest.as_ref().unwrap(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(object.final_path, first.final_path);
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_publication_converges_on_one_digest_directory() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("Concurrent-Content");
    let storage = home.path().join("storage");
    write_model(&source, &vec![5_u8; 2 * 1024 * 1024]);
    let mut daemon = start_daemon_with_delay(&home, None, None, None, Some(5));
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let first_request = client.request(IpcMethod::ImportSubmit(named_copy_import_request(
        &source,
        &storage,
        "Concurrent-A",
        false,
    )));
    let second_request = client.request(IpcMethod::ImportSubmit(named_copy_import_request(
        &source,
        &storage,
        "Concurrent-B",
        false,
    )));
    let (first, second) = tokio::join!(first_request, second_request);
    let first_task = submitted(first.unwrap()).remove(0);
    let second_task = submitted(second.unwrap()).remove(0);
    let first_model_id = terminal(&client, &first_task).await.model_id.unwrap();
    let second_model_id = terminal(&client, &second_task).await.model_id.unwrap();

    let database = registry(&home);
    let first_model = database.model(&first_model_id).unwrap();
    let second_model = database.model(&second_model_id).unwrap();
    assert_eq!(first_model.final_path, second_model.final_path);
    assert_eq!(fs::read_dir(storage.join("local")).unwrap().count(), 1);
    assert_eq!(
        fs::read(
            first_model
                .final_path
                .as_path()
                .join("weights/model.safetensors")
        )
        .unwrap(),
        vec![5_u8; 2 * 1024 * 1024]
    );
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_shared_object_requires_replace_and_rebuilds_in_place() {
    let home = TempDir::new().unwrap();
    let source = home.path().join("Repairable-Content");
    let storage = home.path().join("storage");
    write_model(&source, b"shared-content");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    let first_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(named_copy_import_request(
                &source, &storage, "Shared-A", false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let first_model_id = terminal(&client, &first_task).await.model_id.unwrap();
    let second_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(named_copy_import_request(
                &source, &storage, "Shared-B", false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let second_model_id = terminal(&client, &second_task).await.model_id.unwrap();
    let object_path = registry(&home).model(&first_model_id).unwrap().final_path;
    fs::write(
        object_path.as_path().join("weights/model.safetensors"),
        b"corrupt",
    )
    .unwrap();

    let ordinary_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(named_copy_import_request(
                &source, &storage, "Shared-C", false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let ordinary = terminal(&client, &ordinary_task).await;
    assert_eq!(ordinary.status, TaskStatus::Failed);
    let error = ordinary.error.unwrap();
    assert_eq!(error.code, ErrorCode::IntegrityError);
    assert!(error.retryable);
    assert_eq!(
        fs::read(object_path.as_path().join("weights/model.safetensors")).unwrap(),
        b"corrupt"
    );

    let replacement_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(named_copy_import_request(
                &source, &storage, "Shared-C", true,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    let replacement_model_id = terminal(&client, &replacement_task).await.model_id.unwrap();
    assert_eq!(
        fs::read(object_path.as_path().join("weights/model.safetensors")).unwrap(),
        b"shared-content"
    );
    let database = registry(&home);
    for model_id in [first_model_id, second_model_id, replacement_model_id] {
        assert_eq!(database.model(&model_id).unwrap().final_path, object_path);
    }
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_all_revisions_is_atomic_idempotent_and_keeps_every_snapshot() {
    let home = TempDir::new().unwrap();
    let first_source = home.path().join("first/Shared-Model");
    let second_source = home.path().join("second/Shared-Model");
    let third_source = home.path().join("third/Shared-Model");
    let storage = home.path().join("storage");
    write_model(&first_source, b"first");
    write_model(&second_source, b"second");
    let mut daemon = start_daemon(&home, None, None, None);
    wait_ready(&home, &mut daemon).await;
    let client = client(&home);

    for source in [&first_source, &second_source] {
        let task = submitted(
            client
                .request(IpcMethod::ImportSubmit(import_request(
                    source,
                    Some(&storage),
                    false,
                    false,
                )))
                .await
                .unwrap(),
        )
        .remove(0);
        assert_eq!(terminal(&client, &task).await.status, TaskStatus::Completed);
    }
    let before = registry(&home).visible_models().unwrap();
    assert_eq!(before.len(), 2);

    let query = TargetQuery::name_filter(
        &local_model_name("Shared-Model").unwrap(),
        Some(ModelSource::Local),
    );
    let stale_plan = client
        .request(IpcMethod::ModelRemovePlan(RemovePlanRequest {
            query: query.clone(),
            all_revisions: true,
            cursor: None,
            limit: MAX_PAGE_SIZE,
            expected_plan_digest: None,
        }))
        .await
        .unwrap();
    let IpcResult::RemovePlan(stale_plan) = stale_plan else {
        panic!("expected remove plan");
    };
    assert_eq!(stale_plan.total_count, 2);

    write_model(&third_source, b"third");
    let third_task = submitted(
        client
            .request(IpcMethod::ImportSubmit(import_request(
                &third_source,
                Some(&storage),
                false,
                false,
            )))
            .await
            .unwrap(),
    )
    .remove(0);
    assert_eq!(
        terminal(&client, &third_task).await.status,
        TaskStatus::Completed
    );
    let error = client
        .request(IpcMethod::ModelRemove(RemoveCommitRequest::All {
            query: query.clone(),
            plan_digest: stale_plan.plan_digest,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::StateConflict);
    assert_eq!(registry(&home).visible_models().unwrap().len(), 3);

    let first = remove_all(&client, query.clone()).await;
    assert_eq!(first.len(), 3);
    assert!(first.iter().all(|item| item.changed && item.path_existed));
    assert!(
        first
            .iter()
            .all(|item| item.retained_path.as_path().exists())
    );
    assert!(registry(&home).visible_models().unwrap().is_empty());

    let repeated = remove_all(&client, query).await;
    assert_eq!(
        repeated
            .iter()
            .map(|item| &item.model_id)
            .collect::<Vec<_>>(),
        first.iter().map(|item| &item.model_id).collect::<Vec<_>>()
    );
    assert!(repeated.iter().all(|item| !item.changed));
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_import_recovers_every_scan_copy_and_commit_crash_boundary() {
    let points = [
        (Some("after_plan_persisted"), None),
        (Some("after_scan"), None),
        (Some("during_source_copy"), None),
        (Some("after_copy"), None),
        (Some("after_entering_verifying"), None),
        (Some("during_verification"), None),
        (Some("after_verify"), None),
        (Some("after_hash_before_manifest_seal"), None),
        (Some("after_manifest_seal"), None),
        (Some("after_final_progress_before_completion"), None),
        (None, Some("before_exchange")),
        (None, Some("after_exchange")),
        (None, Some("before_db_commit")),
        (None, Some("after_db_commit")),
    ];
    for (import_point, commit_point) in points {
        let home = TempDir::new().unwrap();
        let source = home.path().join("Crash-Model");
        let storage = home.path().join("storage");
        write_model(&source, &vec![7_u8; 2 * 1024 * 1024]);
        let mut crashing = start_daemon(&home, import_point, commit_point, None);
        wait_ready(&home, &mut crashing).await;
        let client = client(&home);
        let task_id = submitted(
            client
                .request(IpcMethod::ImportSubmit(import_request(
                    &source,
                    Some(&storage),
                    false,
                    false,
                )))
                .await
                .unwrap(),
        )
        .remove(0);
        wait_exit(&mut crashing).await;
        if import_point.is_some() || commit_point != Some("after_db_commit") {
            assert_ne!(
                registry(&home).task(&task_id).unwrap().status,
                TaskStatus::Completed,
                "task falsely completed at import={import_point:?} commit={commit_point:?}"
            );
        }

        let mut recovered = start_daemon(&home, None, None, None);
        wait_ready(&home, &mut recovered).await;
        let task = terminal(&client, &task_id).await;
        assert_eq!(
            task.status,
            TaskStatus::Completed,
            "failed recovery at import={import_point:?} commit={commit_point:?}"
        );
        let model = registry(&home).model(&task.model_id.unwrap()).unwrap();
        assert_eq!(
            fs::metadata(model.final_path.as_path().join("weights/model.safetensors"))
                .unwrap()
                .len(),
            2 * 1024 * 1024
        );
        assert!(
            fs::read_dir(storage.join(".modelship-journal-v1"))
                .map(|entries| entries.count() == 0)
                .unwrap_or(true)
        );
        stop_daemon(&mut recovered).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_ready_fast_path_recovers_hash_cleanup_and_seal_crashes() {
    for point in [
        "during_source_hash",
        "after_hash_before_manifest_seal",
        "after_fast_path_staging_cleanup",
        "after_entering_verifying",
        "after_manifest_seal",
        "after_final_progress_before_completion",
    ] {
        let home = TempDir::new().unwrap();
        let source = home.path().join("Fast-Path-Crash-Model");
        let storage = home.path().join("storage");
        write_model(&source, &vec![9_u8; 2 * 1024 * 1024]);
        let mut initial = start_daemon(&home, None, None, None);
        wait_ready(&home, &mut initial).await;
        let client = client(&home);
        let first = submitted(
            client
                .request(IpcMethod::ImportSubmit(import_request(
                    &source,
                    Some(&storage),
                    false,
                    false,
                )))
                .await
                .unwrap(),
        )
        .remove(0);
        let model_id = terminal(&client, &first).await.model_id.unwrap();
        stop_daemon(&mut initial).await;

        let mut crashing = start_daemon(&home, Some(point), None, None);
        wait_ready(&home, &mut crashing).await;
        let repeated = submitted(
            client
                .request(IpcMethod::ImportSubmit(import_request(
                    &source,
                    Some(&storage),
                    false,
                    false,
                )))
                .await
                .unwrap(),
        )
        .remove(0);
        wait_exit(&mut crashing).await;
        assert_ne!(
            registry(&home).task(&repeated).unwrap().status,
            TaskStatus::Completed,
            "task falsely completed at fast-path crash {point}"
        );

        let mut recovered = start_daemon(&home, None, None, None);
        wait_ready(&home, &mut recovered).await;
        let task = terminal(&client, &repeated).await;
        assert_eq!(task.status, TaskStatus::Completed, "failed at {point}");
        assert_eq!(task.model_id, Some(model_id));
        assert!(
            !storage
                .join(".modelship-staging-v1")
                .join(repeated.as_str())
                .join("import")
                .exists()
        );
        stop_daemon(&mut recovered).await;
    }
}
