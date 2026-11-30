use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use modelship_cli::v1::client::V1Client;
use modelship_core::v1::config::{ConfigStore, ConfigUpdate};
use modelship_core::v1::contract::{FileStatus, ModelListItem, OutputDocument};
use modelship_core::v1::domain::{
    CanonicalPath, ErrorCode, ModelId, ModelState, RemoteSource, TaskId, TaskStatus,
};
use modelship_core::v1::ipc::{
    ExactRetryParams, ExactTaskParams, IpcMethod, IpcResult, TaskDeleteParams,
};
use modelship_core::v1::pull::SourceAttemptStatus;
use modelship_core::v1::registry::{Registry, TaskInput, TaskTransition};
use modelship_core::v1::request::{ListRequest, ModelListState, PullRequest};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};

const WAIT: Duration = Duration::from_secs(10);

fn daemon_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_modelshipd"))
}

fn v1_client(home: &TempDir) -> V1Client {
    V1Client::new(home.path(), daemon_binary())
}

fn write_fixture(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn successful_fixture(revision: &str) -> Value {
    json!({
        "huggingface": {
            "revision": revision,
            "files": [
                {"relative_path": "config.json", "content": "{}"},
                {"relative_path": "weights/model.bin", "content": "fixture-weights"}
            ]
        },
        "modelscope": {
            "revision": revision,
            "files": [
                {"relative_path": "config.json", "content": "{}"},
                {"relative_path": "weights/model.bin", "content": "fixture-weights"}
            ]
        }
    })
}

fn start_daemon(home: &TempDir, fixture: &Path, fixture_log: &Path) -> Child {
    start_daemon_with_options(home, fixture, fixture_log, None, None)
}

fn start_daemon_with_crash(
    home: &TempDir,
    fixture: &Path,
    fixture_log: &Path,
    crash_point: Option<&str>,
) -> Child {
    start_daemon_with_options(home, fixture, fixture_log, crash_point, None)
}

fn start_daemon_with_options(
    home: &TempDir,
    fixture: &Path,
    fixture_log: &Path,
    crash_point: Option<&str>,
    post_resolve_delay_ms: Option<u64>,
) -> Child {
    start_daemon_with_controls(
        home,
        fixture,
        fixture_log,
        crash_point,
        post_resolve_delay_ms,
        None,
    )
}

fn start_daemon_with_controls(
    home: &TempDir,
    fixture: &Path,
    fixture_log: &Path,
    crash_point: Option<&str>,
    post_resolve_delay_ms: Option<u64>,
    commit_gate: Option<&str>,
) -> Child {
    let mut command = daemon_command(
        home,
        fixture,
        fixture_log,
        crash_point,
        post_resolve_delay_ms,
    );
    if let Some(gate) = commit_gate {
        command
            .env("MODELSHIP_V1_TEST_PULL_COMMIT_GATE", gate)
            .env("MODELSHIP_V1_TEST_PULL_COMMIT_DIR", home.path());
    }
    command.spawn().unwrap()
}

fn daemon_command(
    home: &TempDir,
    fixture: &Path,
    fixture_log: &Path,
    crash_point: Option<&str>,
    post_resolve_delay_ms: Option<u64>,
) -> Command {
    let mut command = Command::new(daemon_binary());
    command
        .arg("--v1")
        .arg("--home")
        .arg(home.path())
        .env("MODELSHIP_ADAPTER_FIXTURE", fixture)
        .env("MODELSHIP_ADAPTER_FIXTURE_LOG", fixture_log)
        .env_remove("MODELSHIP_V1_FAKE_STEP_MS")
        .env_remove("MODELSHIP_V1_COMMIT_CRASH_POINT")
        .env_remove("MODELSHIP_V1_TEST_POST_RESOLVE_DELAY_MS")
        .env_remove("MODELSHIP_V1_TEST_PULL_COMMIT_GATE")
        .env_remove("MODELSHIP_V1_TEST_PULL_COMMIT_DIR")
        .env_remove("MODELSHIP_V1_TEST_WORKER_STOP_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(crash_point) = crash_point {
        command.env("MODELSHIP_V1_COMMIT_CRASH_POINT", crash_point);
    }
    if let Some(delay) = post_resolve_delay_ms {
        command.env("MODELSHIP_V1_TEST_POST_RESOLVE_DELAY_MS", delay.to_string());
    }
    command
}

async fn wait_ready(home: &TempDir, child: &mut Child) {
    let socket = home.path().join("daemon-v1.sock");
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(
            child.try_wait().unwrap().is_none(),
            "fixture daemon exited before becoming ready"
        );
        if UnixStream::connect(&socket).await.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fixture daemon did not become ready"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

async fn stop_daemon(child: &mut Child) {
    if child.try_wait().unwrap().is_none() {
        child.start_kill().unwrap();
    }
    let _ = child.wait().await;
}

fn pull_request(model: &str, storage_root: &Path) -> PullRequest {
    PullRequest {
        model: model.parse().unwrap(),
        storage_root: Some(CanonicalPath::new(storage_root).unwrap()),
        background: true,
        replace: false,
    }
}

fn default_pull_request(model: &str) -> PullRequest {
    PullRequest {
        model: model.parse().unwrap(),
        storage_root: None,
        background: true,
        replace: false,
    }
}

fn configure_storage(home: &TempDir, storage_root: &Path) {
    ConfigStore::from_home(home.path().to_path_buf())
        .update(&ConfigUpdate {
            storage: Some(CanonicalPath::new(storage_root).unwrap()),
            ..ConfigUpdate::default()
        })
        .unwrap();
}

fn submitted(result: IpcResult) -> (TaskId, ModelId) {
    let IpcResult::Document(document) = result else {
        panic!("expected document result");
    };
    let OutputDocument::TaskSubmitted(envelope) = *document else {
        panic!("expected task_submitted result");
    };
    (
        envelope.data.task.task_id,
        envelope
            .data
            .task
            .model_id
            .expect("pull task must bind a model"),
    )
}

async fn listed_models(client: &V1Client, state: ModelListState) -> Vec<ModelListItem> {
    let result = client
        .request(IpcMethod::ModelsList(ListRequest {
            query: None,
            state,
            source: None,
            limit: Some(256),
            cursor: None,
        }))
        .await
        .unwrap();
    let IpcResult::Document(document) = result else {
        panic!("expected model_list result");
    };
    let OutputDocument::ModelList(envelope) = *document else {
        panic!("expected model_list document");
    };
    envelope.data.items
}

fn task_target(task_id: &TaskId) -> ExactTaskParams {
    ExactTaskParams {
        task_id: task_id.clone(),
    }
}

fn fixture_calls(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn operation_count(calls: &[Value], operation: &str) -> usize {
    calls
        .iter()
        .filter(|call| call["operation"] == operation)
        .count()
}

fn failed_code(documents: &[OutputDocument]) -> ErrorCode {
    let Some(OutputDocument::TaskFailed(failed)) = documents.last() else {
        panic!("task did not fail");
    };
    failed
        .data
        .task
        .error
        .as_ref()
        .expect("failed task must contain an error")
        .code
}

async fn wait_for_status(client: &V1Client, task_id: &TaskId, expected: TaskStatus) {
    let deadline = Instant::now() + WAIT;
    loop {
        let result = client
            .request(IpcMethod::TaskShow(task_target(task_id)))
            .await
            .unwrap();
        let IpcResult::Document(document) = result else {
            panic!("expected task document");
        };
        let OutputDocument::TaskInfo(info) = *document else {
            panic!("expected task_info");
        };
        if info.data.task.status == expected {
            return;
        }
        assert!(Instant::now() < deadline, "task did not reach {expected}");
        sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_operation(path: &Path, operation: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        if operation_count(&fixture_calls(path), operation) > 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fixture did not record {operation}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_log(home: &TempDir, message: &str) {
    let path = home.path().join("logs/modelshipd-v1.log");
    let deadline = Instant::now() + WAIT;
    loop {
        if fs::read_to_string(&path)
            .unwrap_or_default()
            .contains(message)
        {
            return;
        }
        assert!(Instant::now() < deadline, "daemon did not log {message}");
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identical_pull_keeps_resolution_flight_until_snapshot_submission() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    write_fixture(&fixture, &successful_fixture("immutable-r1"));
    let mut daemon = start_daemon_with_options(&home, &fixture, &fixture_log, None, Some(500));
    wait_ready(&home, &mut daemon).await;

    let client = v1_client(&home);
    let request = pull_request("huggingface:Acme/P4Fixture@main", &storage);
    let first_client = client.clone();
    let first_request = request.clone();
    let first = tokio::spawn(async move {
        submitted(
            first_client
                .request(IpcMethod::PullSubmit(first_request))
                .await
                .unwrap(),
        )
    });
    wait_for_log(&home, "test hook: pull resolved before submission").await;
    let second = submitted(
        client
            .request(IpcMethod::PullSubmit(request))
            .await
            .unwrap(),
    );
    let first = first.await.unwrap();

    assert_eq!(first, second);
    assert_eq!(operation_count(&fixture_calls(&fixture_log), "resolve"), 1);
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_progress_coalesces_many_file_updates_into_bounded_registry_versions() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let files = (0..10)
        .map(|index| {
            json!({
                "relative_path": format!("weights/part-{index:02}.bin"),
                "content": format!("part-{index}")
            })
        })
        .collect::<Vec<_>>();
    write_fixture(
        &fixture,
        &json!({
            "modelscope": {
                "revision": "progress-revision",
                "download_file_delay_seconds": 0.2,
                "files": files
            },
            "huggingface": {}
        }),
    );
    let storage = home.path().join("storage");
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);
    let (task_id, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "modelscope:Owner/Progress@main",
                &storage,
            )))
            .await
            .unwrap(),
    );

    wait_for_status(&client, &task_id, TaskStatus::Completed).await;
    stop_daemon(&mut daemon).await;

    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    let progress_versions = registry
        .task_events(&task_id, None)
        .unwrap()
        .into_iter()
        .filter(|event| event.event_type == "task_progress")
        .count();
    assert!(
        (2..=7).contains(&progress_versions),
        "unexpected progress transaction count: {progress_versions}"
    );
    assert_eq!(
        registry
            .task_files(&task_id)
            .unwrap()
            .iter()
            .filter(|file| file.status == modelship_core::v1::pull::FileStatus::Completed)
            .count(),
        10
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_storage_reloads_without_daemon_restart_and_explicit_to_wins() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let configured_a = home.path().join("configured-a");
    let configured_b = home.path().join("configured-b");
    let explicit = home.path().join("explicit");
    write_fixture(&fixture, &successful_fixture("configured-storage-r1"));
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);

    configure_storage(&home, &configured_a);
    let (first_task, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(default_pull_request(
                "huggingface:Acme/ConfiguredA@main",
            )))
            .await
            .unwrap(),
    );
    wait_for_status(&client, &first_task, TaskStatus::Completed).await;

    configure_storage(&home, &configured_b);
    let (second_task, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(default_pull_request(
                "huggingface:Acme/ConfiguredB@main",
            )))
            .await
            .unwrap(),
    );
    wait_for_status(&client, &second_task, TaskStatus::Completed).await;

    let (explicit_task, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/Explicit@main",
                &explicit,
            )))
            .await
            .unwrap(),
    );
    wait_for_status(&client, &explicit_task, TaskStatus::Completed).await;

    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    for (task_id, expected) in [
        (&first_task, &configured_a),
        (&second_task, &configured_b),
        (&explicit_task, &explicit),
    ] {
        let TaskInput::Pull { storage_root, .. } = registry.task_input(task_id).unwrap() else {
            panic!("expected pull input");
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
async fn invalid_config_rejects_default_storage_before_creating_records() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    write_fixture(&fixture, &successful_fixture("invalid-config-r1"));
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    fs::write(home.path().join("config.yaml"), "storage: [\n").unwrap();

    let error = v1_client(&home)
        .request(IpcMethod::PullSubmit(default_pull_request(
            "huggingface:Acme/InvalidConfig@main",
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::ConfigInvalid);
    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    assert!(registry.models().unwrap().is_empty());
    assert!(registry.tasks().unwrap().is_empty());
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn concurrent_pull_is_idempotent_and_isolates_storage_and_revision() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage_a = home.path().join("storage-a");
    let storage_b = home.path().join("storage-b");
    write_fixture(&fixture, &successful_fixture("immutable-r1"));
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;

    let client = v1_client(&home);
    let request = pull_request("huggingface:Acme/P4Fixture@main", &storage_a);
    let mut joins = Vec::new();
    for _ in 0..10 {
        let client = client.clone();
        let request = request.clone();
        joins.push(tokio::spawn(async move {
            submitted(
                client
                    .request(IpcMethod::PullSubmit(request))
                    .await
                    .unwrap(),
            )
        }));
    }
    let mut submissions = Vec::new();
    for join in joins {
        submissions.push(join.await.unwrap());
    }
    let task_ids = submissions
        .iter()
        .map(|(task_id, _)| task_id.clone())
        .collect::<BTreeSet<_>>();
    let model_ids = submissions
        .iter()
        .map(|(_, model_id)| model_id.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(task_ids.len(), 1);
    assert_eq!(model_ids.len(), 1);
    let task_id = task_ids.into_iter().next().unwrap();
    let model_id = model_ids.into_iter().next().unwrap();

    let documents = client.watch(task_id.clone(), None).await.unwrap();
    let OutputDocument::TaskCompleted(completed) = documents.last().unwrap() else {
        panic!("pull did not complete");
    };
    assert_eq!(completed.data.task.status, TaskStatus::Completed);
    assert_eq!(completed.data.task.files.len(), 2);
    assert!(
        completed
            .data
            .task
            .files
            .iter()
            .all(|file| file.status == FileStatus::Completed)
    );
    assert!(
        completed
            .data
            .task
            .files
            .iter()
            .all(|file| file.checksum_value.is_some())
    );

    let registry_path = home.path().join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    assert_eq!(registry.models().unwrap().len(), 1);
    assert_eq!(registry.tasks().unwrap().len(), 1);
    assert_eq!(
        registry.source_attempts(&task_id).unwrap()[0].status,
        SourceAttemptStatus::Succeeded
    );
    let model = registry.model(&model_id).unwrap();
    assert_eq!(model.state, ModelState::Ready);
    assert_eq!(
        fs::read(model.final_path.as_path().join("config.json")).unwrap(),
        b"{}"
    );
    drop(registry);
    assert_eq!(operation_count(&fixture_calls(&fixture_log), "resolve"), 1);

    let available = client
        .request(IpcMethod::PullSubmit(request.clone()))
        .await
        .unwrap();
    let IpcResult::Document(document) = available else {
        panic!("expected document result");
    };
    let OutputDocument::ModelAvailable(available) = *document else {
        panic!("idempotent pull created a task");
    };
    assert!(available.data.already_available);
    assert_eq!(available.data.model.model_id, Some(model_id));
    assert_eq!(
        available.data.model.requested_revision.as_deref(),
        Some("main")
    );

    let (storage_task, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/P4Fixture@main",
                &storage_b,
            )))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client
            .watch(storage_task.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    stop_daemon(&mut daemon).await;

    write_fixture(&fixture, &successful_fixture("immutable-r2"));
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let (revision_task, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/P4Fixture@dev",
                &storage_a,
            )))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client
            .watch(revision_task.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    let registry = Registry::open(&registry_path).unwrap();
    assert_eq!(registry.models().unwrap().len(), 3);
    assert_eq!(registry.tasks().unwrap().len(), 3);
    drop(registry);
    let calls = fixture_calls(&fixture_log);
    assert_eq!(operation_count(&calls, "resolve"), 4);
    assert_eq!(operation_count(&calls, "download"), 3);
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moving_revision_is_resolved_again_within_one_daemon() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    write_fixture(&fixture, &successful_fixture("moving-r1"));
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);

    let (first_task, first_model) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/MovingFixture@main",
                &storage,
            )))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client.watch(first_task.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));

    write_fixture(&fixture, &successful_fixture("moving-r2"));
    let (second_task, second_model) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/MovingFixture@main",
                &storage,
            )))
            .await
            .unwrap(),
    );
    assert_ne!(first_task, second_task);
    assert_ne!(first_model, second_model);
    assert!(matches!(
        client
            .watch(second_task.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    assert_eq!(operation_count(&fixture_calls(&fixture_log), "resolve"), 2);
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn fallback_is_limited_to_unqualified_availability_failures() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    write_fixture(
        &fixture,
        &json!({
            "modelscope": {
                "resolve_error": {
                    "code": "MODEL_NOT_FOUND",
                    "message": "not on modelscope",
                    "retryable": false
                }
            },
            "huggingface": {
                "revision": "fallback-r1",
                "files": [{"relative_path": "model.bin", "content": "fallback"}]
            }
        }),
    );
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);
    let (task_id, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "Acme/Fallback@main",
                &storage,
            )))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client.watch(task_id.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    let attempts = registry.source_attempts(&task_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].source, RemoteSource::Modelscope);
    assert_eq!(attempts[0].status, SourceAttemptStatus::Failed);
    assert_eq!(
        attempts[0].error_code,
        Some(ErrorCode::RemoteRepositoryNotFound)
    );
    assert_eq!(attempts[1].source, RemoteSource::Huggingface);
    assert!(attempts[1].fallback);
    assert_eq!(attempts[1].status, SourceAttemptStatus::Succeeded);
    drop(registry);
    stop_daemon(&mut daemon).await;

    let explicit_home = TempDir::new().unwrap();
    let explicit_fixture = explicit_home.path().join("fixture.json");
    let explicit_log = explicit_home.path().join("fixture.log");
    write_fixture(
        &explicit_fixture,
        &fs::read_to_string(&fixture).unwrap().parse().unwrap(),
    );
    let mut explicit_daemon = start_daemon(&explicit_home, &explicit_fixture, &explicit_log);
    wait_ready(&explicit_home, &mut explicit_daemon).await;
    let explicit_error = v1_client(&explicit_home)
        .request(IpcMethod::PullSubmit(pull_request(
            "modelscope:Acme/Fallback@main",
            &explicit_home.path().join("storage"),
        )))
        .await
        .unwrap_err();
    assert_eq!(explicit_error.code(), ErrorCode::RemoteRepositoryNotFound);
    assert_eq!(operation_count(&fixture_calls(&explicit_log), "resolve"), 1);
    let registry = Registry::open(&explicit_home.path().join("registry-v2.db")).unwrap();
    assert!(registry.models().unwrap().is_empty());
    assert!(registry.tasks().unwrap().is_empty());
    drop(registry);
    stop_daemon(&mut explicit_daemon).await;

    let auth_home = TempDir::new().unwrap();
    let auth_fixture = auth_home.path().join("fixture.json");
    let auth_log = auth_home.path().join("fixture.log");
    write_fixture(
        &auth_fixture,
        &json!({
            "modelscope": {
                "resolve_error": {
                    "code": "AUTH_REQUIRED",
                    "message": "credentials required",
                    "retryable": false
                }
            },
            "huggingface": {
                "revision": "must-not-run",
                "files": [{"relative_path": "model.bin", "content": "unused"}]
            }
        }),
    );
    let mut auth_daemon = start_daemon(&auth_home, &auth_fixture, &auth_log);
    wait_ready(&auth_home, &mut auth_daemon).await;
    let auth_error = v1_client(&auth_home)
        .request(IpcMethod::PullSubmit(pull_request(
            "Acme/Private@main",
            &auth_home.path().join("storage"),
        )))
        .await
        .unwrap_err();
    assert_eq!(auth_error.code(), ErrorCode::AuthRequired);
    assert_eq!(operation_count(&fixture_calls(&auth_log), "resolve"), 1);
    let registry = Registry::open(&auth_home.path().join("registry-v2.db")).unwrap();
    assert!(registry.models().unwrap().is_empty());
    assert!(registry.tasks().unwrap().is_empty());
    drop(registry);
    stop_daemon(&mut auth_daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_retryability_and_action_are_preserved_in_errors_and_tasks() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    write_fixture(
        &fixture,
        &json!({
            "modelscope": {
                "resolve_error": {
                    "code": "NETWORK_ERROR",
                    "message": "fixture resolve is not retryable",
                    "retryable": false,
                    "action": "Check the fixture network route."
                }
            },
            "huggingface": {
                "revision": "worker-error-r1",
                "files": [{"relative_path": "model.bin", "content": "unused"}],
                "download_error": {
                    "code": "AUTH_REQUIRED",
                    "message": "fixture download can be retried",
                    "retryable": true,
                    "action": "Refresh the fixture credential."
                }
            }
        }),
    );
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);

    let resolve_error = client
        .request(IpcMethod::PullSubmit(pull_request(
            "modelscope:Acme/ResolveFailure@main",
            &storage,
        )))
        .await
        .unwrap_err();
    let modelship_cli::v1::client::ClientError::Remote(resolve_error) = resolve_error else {
        panic!("expected a remote worker error");
    };
    assert_eq!(resolve_error.code, ErrorCode::NetworkError);
    assert!(!resolve_error.retryable);
    assert_eq!(
        resolve_error.action.as_deref(),
        Some("Check the fixture network route.")
    );

    let (task_id, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/DownloadFailure@main",
                &storage,
            )))
            .await
            .unwrap(),
    );
    let documents = client.watch(task_id.clone(), None).await.unwrap();
    let Some(OutputDocument::TaskFailed(failed)) = documents.last() else {
        panic!("download task did not fail");
    };
    let failure = failed
        .data
        .task
        .error
        .as_ref()
        .expect("failed task must contain worker metadata");
    assert_eq!(failure.code, ErrorCode::AuthRequired);
    assert!(failure.retryable);
    assert_eq!(
        failure.action.as_deref(),
        Some("Refresh the fixture credential.")
    );
    stop_daemon(&mut daemon).await;

    let mut restarted = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut restarted).await;
    let shown = client
        .request(IpcMethod::TaskShow(task_target(&task_id)))
        .await
        .unwrap();
    let IpcResult::Document(document) = shown else {
        panic!("expected task document");
    };
    let OutputDocument::TaskInfo(info) = *document else {
        panic!("expected task_info");
    };
    let failure = info
        .data
        .task
        .error
        .expect("reloaded task must contain worker metadata");
    assert_eq!(failure.code, ErrorCode::AuthRequired);
    assert!(failure.retryable);
    assert_eq!(
        failure.action.as_deref(),
        Some("Refresh the fixture credential.")
    );
    stop_daemon(&mut restarted).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn partial_retry_reuses_staging_while_fresh_retry_discards_it() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    let failed_fixture = json!({
        "huggingface": {
            "revision": "retry-r1",
            "files": [
                {"relative_path": "a.bin", "content": "aaaa"},
                {"relative_path": "b.bin", "content": "bbbb"}
            ],
            "download_error_after_files": 1,
            "download_error_after_files_detail": {
                "code": "NETWORK_ERROR",
                "message": "fixture connection dropped",
                "retryable": true
            }
        }
    });
    let successful = json!({
        "huggingface": {
            "revision": "retry-r1",
            "files": [
                {"relative_path": "a.bin", "content": "aaaa"},
                {"relative_path": "b.bin", "content": "bbbb"}
            ]
        }
    });
    write_fixture(&fixture, &failed_fixture);
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);
    let request = pull_request("huggingface:Acme/Retry@main", &storage);

    let (failed_task, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(request.clone()))
            .await
            .unwrap(),
    );
    assert_eq!(
        failed_code(&client.watch(failed_task.clone(), None).await.unwrap()),
        ErrorCode::NetworkError
    );
    let registry_path = home.path().join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    let TaskInput::Pull {
        staging_key: failed_staging,
        ..
    } = registry.task_input(&failed_task).unwrap()
    else {
        panic!("expected pull input");
    };
    drop(registry);
    let failed_staging_path = storage
        .join(".modelship-staging-v1")
        .join(&failed_staging)
        .join("huggingface/snapshot");
    assert!(failed_staging_path.join("a.bin").is_file());

    write_fixture(&fixture, &successful);
    let (retry_task, _) = submitted(
        client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: failed_task.clone(),
                fresh: false,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client.watch(retry_task.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry = Registry::open(&registry_path).unwrap();
    let TaskInput::Pull {
        staging_key: retry_staging,
        ..
    } = registry.task_input(&retry_task).unwrap()
    else {
        panic!("expected pull input");
    };
    assert_eq!(retry_staging, failed_staging);
    drop(registry);
    assert!(
        fixture_calls(&fixture_log)
            .iter()
            .any(|call| { call["operation"] == "file_reused" && call["relative_path"] == "a.bin" })
    );

    write_fixture(&fixture, &failed_fixture);
    let mut replace = request;
    replace.replace = true;
    let (second_failed, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(replace))
            .await
            .unwrap(),
    );
    assert_eq!(
        failed_code(&client.watch(second_failed.clone(), None).await.unwrap()),
        ErrorCode::NetworkError
    );
    let registry = Registry::open(&registry_path).unwrap();
    let TaskInput::Pull {
        staging_key: second_staging,
        ..
    } = registry.task_input(&second_failed).unwrap()
    else {
        panic!("expected pull input");
    };
    drop(registry);
    let second_staging_path = storage
        .join(".modelship-staging-v1")
        .join(&second_staging)
        .join("huggingface/snapshot");
    assert!(second_staging_path.join("a.bin").is_file());
    let before = fixture_calls(&fixture_log);
    let reused_before = operation_count(&before, "file_reused");
    let written_before = operation_count(&before, "file_written");

    write_fixture(&fixture, &successful);
    let (fresh_task, _) = submitted(
        client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: second_failed.clone(),
                fresh: true,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(!second_staging_path.exists());
    assert!(matches!(
        client.watch(fresh_task.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let after = fixture_calls(&fixture_log);
    assert_eq!(operation_count(&after, "file_reused"), reused_before);
    assert_eq!(operation_count(&after, "file_written"), written_before + 2);
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_stops_worker_and_retry_resumes_the_task_input() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    write_fixture(
        &fixture,
        &json!({
            "huggingface": {
                "revision": "cancel-r1",
                "files": [{"relative_path": "model.bin", "content": "cancel"}],
                "download_delay_seconds": 30
            }
        }),
    );
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);
    let (task_id, _) = submitted(
        client
            .request(IpcMethod::PullSubmit(pull_request(
                "huggingface:Acme/Cancel@main",
                &storage,
            )))
            .await
            .unwrap(),
    );
    wait_for_status(&client, &task_id, TaskStatus::Downloading).await;
    wait_for_operation(&fixture_log, "download").await;
    let pending = listed_models(&client, ModelListState::Pending).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].latest_task_id, task_id);
    let started = Instant::now();
    let result = client
        .request(IpcMethod::TaskCancel(task_target(&task_id)))
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    let IpcResult::Document(document) = result else {
        panic!("expected task action");
    };
    let OutputDocument::TaskAction(action) = *document else {
        panic!("expected task action");
    };
    assert_eq!(action.data.task.status, TaskStatus::Canceled);
    let missing = listed_models(&client, ModelListState::Missing).await;
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].latest_task_id, task_id);
    sleep(Duration::from_millis(100)).await;
    let registry_path = home.path().join("registry-v2.db");
    let registry = Registry::open(&registry_path).unwrap();
    assert_eq!(
        registry
            .source_attempts(&task_id)
            .unwrap()
            .last()
            .unwrap()
            .status,
        SourceAttemptStatus::Failed
    );
    drop(registry);

    write_fixture(
        &fixture,
        &json!({
            "huggingface": {
                "revision": "cancel-r1",
                "files": [{"relative_path": "model.bin", "content": "cancel"}]
            }
        }),
    );
    let (retry, _) = submitted(
        client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: task_id.clone(),
                fresh: false,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client.watch(retry.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let ready = listed_models(&client, ModelListState::Ready).await;
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].latest_task_id, retry);
    stop_daemon(&mut daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn checksum_failure_preserves_ready_snapshot_and_removed_visibility() {
    let home = TempDir::new().unwrap();
    let fixture = home.path().join("fixture.json");
    let fixture_log = home.path().join("fixture.log");
    let storage = home.path().join("storage");
    write_fixture(
        &fixture,
        &json!({
            "huggingface": {
                "revision": "integrity-r1",
                "files": [{"relative_path": "model.bin", "content": "good"}]
            }
        }),
    );
    let mut daemon = start_daemon(&home, &fixture, &fixture_log);
    wait_ready(&home, &mut daemon).await;
    let client = v1_client(&home);
    let request = pull_request("huggingface:Acme/Integrity@main", &storage);
    let (first_task, model_id) = submitted(
        client
            .request(IpcMethod::PullSubmit(request.clone()))
            .await
            .unwrap(),
    );
    assert!(matches!(
        client.watch(first_task.clone(), None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry_path = home.path().join("registry-v2.db");
    let mut registry = Registry::open(&registry_path).unwrap();
    let ready = registry.model(&model_id).unwrap();
    let final_file = ready.final_path.as_path().join("model.bin");
    assert_eq!(fs::read(&final_file).unwrap(), b"good");
    registry
        .mark_removed(&model_id, ready.state_version, "2026-08-20T12:00:00.000Z")
        .unwrap();
    drop(registry);

    let available = client
        .request(IpcMethod::PullSubmit(request.clone()))
        .await
        .unwrap();
    let IpcResult::Document(document) = available else {
        panic!("expected model_available");
    };
    let OutputDocument::ModelAvailable(available) = *document else {
        panic!("valid removed snapshot was not restored directly");
    };
    assert!(available.data.restored);
    assert_eq!(available.data.model.model_id, Some(model_id.clone()));

    write_fixture(
        &fixture,
        &json!({
            "huggingface": {
                "revision": "integrity-r1",
                "files": [{
                    "relative_path": "model.bin",
                    "content": "good",
                    "download_content": "evil"
                }],
                "download_delay_seconds": 1
            }
        }),
    );
    let mut replace = request.clone();
    replace.replace = true;
    let (failed_replace, failed_model_id) = submitted(
        client
            .request(IpcMethod::PullSubmit(replace))
            .await
            .unwrap(),
    );
    assert_eq!(failed_model_id, model_id);
    let ready_during_replace = listed_models(&client, ModelListState::Ready).await;
    assert_eq!(ready_during_replace.len(), 1);
    assert_eq!(ready_during_replace[0].model_id.as_ref(), Some(&model_id));
    assert_eq!(
        failed_code(&client.watch(failed_replace.clone(), None).await.unwrap()),
        ErrorCode::IntegrityError
    );
    let ready_after_failed_replace = listed_models(&client, ModelListState::Ready).await;
    assert_eq!(ready_after_failed_replace.len(), 1);
    assert_eq!(
        ready_after_failed_replace[0].model_id.as_ref(),
        Some(&model_id)
    );
    assert_eq!(fs::read(&final_file).unwrap(), b"good");
    let mut registry = Registry::open(&registry_path).unwrap();
    let ready = registry.model(&model_id).unwrap();
    assert_eq!(ready.state, ModelState::Ready);
    assert!(ready.removed_at.is_none());
    let removed_version = registry
        .mark_removed(&model_id, ready.state_version, "2026-08-20T12:01:00.000Z")
        .unwrap();
    assert!(removed_version > ready.state_version);
    drop(registry);
    let calls_before_restore = operation_count(&fixture_calls(&fixture_log), "download");
    let available = client
        .request(IpcMethod::PullSubmit(request.clone()))
        .await
        .unwrap();
    let IpcResult::Document(document) = available else {
        panic!("expected model_available after failed replacement");
    };
    let OutputDocument::ModelAvailable(available) = *document else {
        panic!("valid snapshot was not restored after failed replacement");
    };
    assert!(available.data.restored);
    assert_eq!(available.data.model.latest_task_id, first_task);
    assert_eq!(
        operation_count(&fixture_calls(&fixture_log), "download"),
        calls_before_restore
    );
    let mut registry = Registry::open(&registry_path).unwrap();
    let ready = registry.model(&model_id).unwrap();
    registry
        .mark_removed(&model_id, ready.state_version, "2026-08-20T12:02:00.000Z")
        .unwrap();
    fs::write(&final_file, b"bad!").unwrap();
    drop(registry);

    let (failed_recovery, recovery_model_id) = submitted(
        client
            .request(IpcMethod::PullSubmit(request.clone()))
            .await
            .unwrap(),
    );
    assert_eq!(recovery_model_id, model_id);
    let pending_recovery = listed_models(&client, ModelListState::Pending).await;
    assert_eq!(pending_recovery.len(), 1);
    assert_eq!(pending_recovery[0].model_id.as_ref(), Some(&model_id));
    assert_eq!(
        failed_code(&client.watch(failed_recovery.clone(), None).await.unwrap()),
        ErrorCode::IntegrityError
    );
    assert!(listed_models(&client, ModelListState::All).await.is_empty());
    let registry = Registry::open(&registry_path).unwrap();
    assert!(registry.model(&model_id).unwrap().removed_at.is_some());
    assert!(registry.visible_models().unwrap().is_empty());
    drop(registry);

    write_fixture(
        &fixture,
        &json!({
            "huggingface": {
                "revision": "integrity-r1",
                "files": [{"relative_path": "model.bin", "content": "good"}]
            }
        }),
    );
    let (recovered_task, recovered_model_id) = submitted(
        client
            .request(IpcMethod::PullSubmit(request))
            .await
            .unwrap(),
    );
    assert_eq!(recovered_model_id, model_id);
    assert!(matches!(
        client
            .watch(recovered_task.clone(), None)
            .await
            .unwrap()
            .last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    let registry = Registry::open(&registry_path).unwrap();
    let recovered = registry.model(&model_id).unwrap();
    assert_eq!(recovered.state, ModelState::Ready);
    assert!(recovered.removed_at.is_none());
    assert_eq!(fs::read(&final_file).unwrap(), b"good");
    assert_eq!(registry.visible_models().unwrap().len(), 1);
    drop(registry);
    stop_daemon(&mut daemon).await;
}

struct HubCommitFixture {
    home: TempDir,
    fixture: PathBuf,
    log: PathBuf,
    storage: PathBuf,
    request: PullRequest,
    replacement: bool,
}

impl HubCommitFixture {
    async fn new(replacement: bool) -> Self {
        let home = TempDir::new().unwrap();
        let fixture = home.path().join("fixture.json");
        let log = home.path().join("fixture.log");
        let storage = home.path().join("storage");
        let mut request = pull_request("huggingface:Acme/P36-Commit@main", &storage);
        write_commit_payload(&fixture, "old-snapshot");
        if replacement {
            let mut daemon = start_daemon(&home, &fixture, &log);
            wait_ready(&home, &mut daemon).await;
            let client = v1_client(&home);
            let (task_id, _) = submitted(
                client
                    .request(IpcMethod::PullSubmit(request.clone()))
                    .await
                    .unwrap(),
            );
            assert!(matches!(
                client.watch(task_id, None).await.unwrap().last(),
                Some(OutputDocument::TaskCompleted(_))
            ));
            stop_daemon(&mut daemon).await;
            request.replace = true;
        }
        write_commit_payload(&fixture, "new-snapshot");
        Self {
            home,
            fixture,
            log,
            storage,
            request,
            replacement,
        }
    }

    async fn wait_gate(&self, task_id: &TaskId, phase: &str) {
        let path = self.home.path().join(format!("{task_id}.{phase}.entered"));
        let deadline = Instant::now() + WAIT;
        while !path.is_file() {
            assert!(Instant::now() < deadline, "pull did not reach {phase}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn release(&self, task_id: &TaskId, phase: &str) {
        fs::write(
            self.home.path().join(format!("{task_id}.{phase}.release")),
            b"release\n",
        )
        .unwrap();
    }

    async fn wait_journal_cleanup(&self) {
        let directory = self.storage.join(".modelship-journal-v1");
        let deadline = Instant::now() + WAIT;
        while directory.exists() && fs::read_dir(&directory).unwrap().next().is_some() {
            assert!(Instant::now() < deadline, "pull journal did not converge");
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn assert_snapshot(&self, model_id: &ModelId, committed: bool) {
        let registry = Registry::open(&self.home.path().join("registry-v2.db")).unwrap();
        let model = registry.model(model_id).unwrap();
        if committed || self.replacement {
            assert_eq!(model.state, ModelState::Ready);
            assert_eq!(
                fs::read(model.final_path.as_path().join("model.bin")).unwrap(),
                if committed {
                    b"new-snapshot"
                } else {
                    b"old-snapshot"
                }
            );
        } else {
            assert_ne!(model.state, ModelState::Ready);
            assert!(!model.final_path.as_path().exists());
        }
    }

    async fn assert_restart(&self, task_id: &TaskId, model_id: &ModelId, status: TaskStatus) {
        for _ in 0..2 {
            let mut daemon = start_daemon(&self.home, &self.fixture, &self.log);
            wait_ready(&self.home, &mut daemon).await;
            if status == TaskStatus::Completed {
                wait_for_status(&v1_client(&self.home), task_id, status).await;
            }
            let registry = Registry::open(&self.home.path().join("registry-v2.db")).unwrap();
            assert_eq!(registry.task(task_id).unwrap().status, status);
            drop(registry);
            self.assert_snapshot(model_id, status == TaskStatus::Completed);
            self.wait_journal_cleanup().await;
            stop_daemon(&mut daemon).await;
        }
    }
}

struct StoppingPull {
    case: HubCommitFixture,
    daemon: Child,
    task_id: TaskId,
    model_id: ModelId,
    source_root: PathBuf,
    stop_release: PathBuf,
    worker_pid: u32,
}

impl StoppingPull {
    async fn new() -> Self {
        let case = HubCommitFixture::new(false).await;
        write_fixture(
            &case.fixture,
            &json!({"huggingface": {
                "revision": "p36-executor-exit",
                "download_release_file": case.home.path().join("download.release"),
                "files": [
                    {"relative_path": "model.bin", "content": "new-snapshot"},
                    {"relative_path": "tail.bin", "content": "tail"}
                ]
            }}),
        );
        let mut daemon = daemon_command(&case.home, &case.fixture, &case.log, None, None)
            .env("MODELSHIP_V1_TEST_WORKER_STOP_DIR", case.home.path())
            .spawn()
            .unwrap();
        wait_ready(&case.home, &mut daemon).await;
        let client = v1_client(&case.home);
        let (task_id, model_id) = submitted(
            client
                .request(IpcMethod::PullSubmit(case.request.clone()))
                .await
                .unwrap(),
        );
        wait_for_operation(&case.log, "download_waiting").await;
        let registry = Registry::open(&case.home.path().join("registry-v2.db")).unwrap();
        let TaskInput::Pull {
            storage_root,
            staging_key,
            source,
            ..
        } = registry.task_input(&task_id).unwrap()
        else {
            panic!("expected Hub input");
        };
        let source_root = storage_root
            .as_path()
            .join(".modelship-staging-v1")
            .join(staging_key)
            .join(source.as_str());
        drop(registry);
        let metadata = source_root.join(".cache/huggingface/control.metadata");
        fs::create_dir_all(metadata.parent().unwrap()).unwrap();
        fs::write(metadata, b"retained SDK control").unwrap();
        fs::write(case.home.path().join("hold-worker-stop"), b"hold").unwrap();
        client
            .request(IpcMethod::TaskCancel(task_target(&task_id)))
            .await
            .unwrap();
        let deadline = Instant::now() + WAIT;
        let entered = loop {
            if let Some(entry) = fs::read_dir(case.home.path())
                .unwrap()
                .filter_map(Result::ok)
                .find(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .ends_with(".stop.entered")
                })
            {
                break entry.path();
            }
            assert!(
                Instant::now() < deadline,
                "download worker did not enter stop gate"
            );
            sleep(Duration::from_millis(10)).await;
        };
        let worker_pid = entered
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .split('.')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let stop_release = entered.with_extension("release");
        Self {
            case,
            daemon,
            task_id,
            model_id,
            source_root,
            stop_release,
            worker_pid,
        }
    }

    fn assert_exclusive(&self) {
        assert!(worker_is_running(self.worker_pid));
        assert_eq!(
            fs::read(self.source_root.join("snapshot/model.bin")).unwrap(),
            b"new-snapshot"
        );
        assert!(
            self.source_root
                .join(".cache/huggingface/control.metadata")
                .is_file()
        );
        let registry = Registry::open(&self.case.home.path().join("registry-v2.db")).unwrap();
        assert_eq!(
            registry.task(&self.task_id).unwrap().status,
            TaskStatus::Canceled
        );
        assert!(registry.task_children(&self.task_id).unwrap().is_empty());
    }

    async fn wait_retry(&self) {
        let marker = self
            .case
            .home
            .path()
            .join(format!("{}.retry-waiting", self.task_id));
        let deadline = Instant::now() + WAIT;
        while !marker.is_file() {
            assert!(
                Instant::now() < deadline,
                "retry did not wait for the executor"
            );
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn release(&self) {
        fs::remove_file(self.case.home.path().join("hold-worker-stop")).unwrap();
        fs::write(&self.stop_release, b"release").unwrap();
        fs::write(self.case.home.path().join("download.release"), b"release").unwrap();
    }
}

fn worker_is_running(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|stat| {
            stat.rsplit_once(") ")
                .map(|(_, state)| !state.starts_with('Z'))
        })
        .unwrap_or(false)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_retry_waits_for_the_real_worker_before_reuse_or_fresh_cleanup() {
    for fresh in [false, true] {
        let mut stopped = StoppingPull::new().await;
        let client = v1_client(&stopped.case.home);
        let parent = stopped.task_id.clone();
        let retry = tokio::spawn(async move {
            client
                .request(IpcMethod::TaskRetry(ExactRetryParams {
                    task_id: parent,
                    fresh,
                    background: true,
                }))
                .await
        });
        stopped.wait_retry().await;
        assert!(!retry.is_finished());
        stopped.assert_exclusive();
        let client = v1_client(&stopped.case.home);
        let parent = stopped.task_id.clone();
        let competitor = tokio::spawn(async move {
            client
                .request(IpcMethod::TaskRetry(ExactRetryParams {
                    task_id: parent,
                    fresh,
                    background: true,
                }))
                .await
        });
        let client = v1_client(&stopped.case.home);
        client
            .request(IpcMethod::DaemonHealth(
                modelship_core::v1::ipc::EmptyParams::default(),
            ))
            .await
            .unwrap();
        client
            .request(IpcMethod::TaskCancel(task_target(&stopped.task_id)))
            .await
            .unwrap();
        stopped.assert_exclusive();
        stopped.release();
        let (child, _) = submitted(retry.await.unwrap().unwrap());
        assert_eq!(
            competitor.await.unwrap().unwrap_err().code(),
            ErrorCode::StateConflict
        );
        assert_eq!(stopped.source_root.exists(), !fresh);
        assert!(matches!(
            client.watch(child, None).await.unwrap().last(),
            Some(OutputDocument::TaskCompleted(_))
        ));
        stopped.case.assert_snapshot(&stopped.model_id, true);
        let registry = Registry::open(&stopped.case.home.path().join("registry-v2.db")).unwrap();
        assert_eq!(registry.task_children(&stopped.task_id).unwrap().len(), 1);
        drop(registry);
        stop_daemon(&mut stopped.daemon).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_executor_exit_timeout_preserves_staging_without_creating_a_child() {
    let mut stopped = StoppingPull::new().await;
    let client = v1_client(&stopped.case.home);
    let started = Instant::now();
    let error = client
        .request(IpcMethod::TaskRetry(ExactRetryParams {
            task_id: stopped.task_id.clone(),
            fresh: true,
            background: true,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::StateConflict);
    assert!(started.elapsed() < Duration::from_secs(8));
    stopped.assert_exclusive();
    stopped.release();
    let (child, _) = submitted(
        client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: stopped.task_id.clone(),
                fresh: true,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(!stopped.source_root.exists());
    assert!(matches!(
        client.watch(child, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    stop_daemon(&mut stopped.daemon).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_canceled_worker_restart_releases_ownership_before_retry() {
    let mut stopped = StoppingPull::new().await;
    stopped.assert_exclusive();
    stop_daemon(&mut stopped.daemon).await;
    let deadline = Instant::now() + WAIT;
    while worker_is_running(stopped.worker_pid) {
        assert!(Instant::now() < deadline, "orphaned worker did not stop");
        sleep(Duration::from_millis(10)).await;
    }
    stopped.release();
    let mut daemon = start_daemon(&stopped.case.home, &stopped.case.fixture, &stopped.case.log);
    wait_ready(&stopped.case.home, &mut daemon).await;
    let client = v1_client(&stopped.case.home);
    let (child, _) = submitted(
        client
            .request(IpcMethod::TaskRetry(ExactRetryParams {
                task_id: stopped.task_id,
                fresh: true,
                background: true,
            }))
            .await
            .unwrap(),
    );
    assert!(!stopped.source_root.exists());
    assert!(matches!(
        client.watch(child, None).await.unwrap().last(),
        Some(OutputDocument::TaskCompleted(_))
    ));
    stopped.case.assert_snapshot(&stopped.model_id, true);
    stop_daemon(&mut daemon).await;
}

fn write_commit_payload(path: &Path, content: &str) {
    write_fixture(
        path,
        &json!({"huggingface": {
            "revision": "p36-commit-r1",
            "files": [{"relative_path": "model.bin", "content": content}]
        }}),
    );
}

fn force_legacy_terminal_task(home: &TempDir, task_id: &TaskId, status: TaskStatus) {
    let mut registry = Registry::open(&home.path().join("registry-v2.db")).unwrap();
    let task = registry.task(task_id).unwrap();
    let changed_at = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    assert_eq!(task.status, TaskStatus::Verifying);
    registry
        .transition_task(
            task_id,
            &TaskTransition {
                expected_status: task.status,
                expected_version: task.state_version,
                next_status: status,
                changed_at: changed_at.clone(),
                error_code: (status == TaskStatus::Failed).then_some(ErrorCode::StateConflict),
                error_message: (status == TaskStatus::Failed)
                    .then(|| "legacy completion conflict".to_owned()),
                error_retryable: (status == TaskStatus::Failed).then_some(true),
                error_action: None,
            },
        )
        .unwrap();
    registry
        .update_current_source_attempt(
            task_id,
            SourceAttemptStatus::Failed,
            &changed_at,
            Some((ErrorCode::StateConflict, "legacy canceled commit")),
        )
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_hub_cancel_and_commit_share_a_decision_boundary() {
    for replacement in [false, true] {
        for gate in [
            "before-seal",
            "after-seal",
            "after-swap",
            "before-db",
            "after-db",
        ] {
            let case = HubCommitFixture::new(replacement).await;
            let mut daemon = start_daemon_with_controls(
                &case.home,
                &case.fixture,
                &case.log,
                None,
                None,
                Some(gate),
            );
            wait_ready(&case.home, &mut daemon).await;
            let client = v1_client(&case.home);
            let (task_id, model_id) = submitted(
                client
                    .request(IpcMethod::PullSubmit(case.request.clone()))
                    .await
                    .unwrap(),
            );
            case.wait_gate(&task_id, gate).await;
            let cancel_client = v1_client(&case.home);
            let cancel_id = task_id.clone();
            let cancel = tokio::spawn(async move {
                cancel_client
                    .request(IpcMethod::TaskCancel(task_target(&cancel_id)))
                    .await
                    .unwrap()
            });
            let result = if gate == "before-seal" {
                let result = cancel.await.unwrap();
                case.release(&task_id, gate);
                result
            } else {
                sleep(Duration::from_millis(50)).await;
                assert!(
                    !cancel.is_finished(),
                    "cancel must wait for the commit decision owner"
                );
                client
                    .request(IpcMethod::DaemonHealth(
                        modelship_core::v1::ipc::EmptyParams::default(),
                    ))
                    .await
                    .unwrap();
                case.release(&task_id, gate);
                cancel.await.unwrap()
            };
            let IpcResult::Document(document) = result else {
                panic!("expected task action");
            };
            let OutputDocument::TaskAction(action) = *document else {
                panic!("expected cancel result");
            };
            let expected = if gate == "before-seal" {
                TaskStatus::Canceled
            } else {
                TaskStatus::Completed
            };
            assert_eq!(action.data.task.status, expected);
            assert_eq!(action.data.changed, gate == "before-seal");
            case.wait_journal_cleanup().await;
            case.assert_snapshot(&model_id, expected == TaskStatus::Completed);
            stop_daemon(&mut daemon).await;
            case.assert_restart(&task_id, &model_id, expected).await;
            if expected == TaskStatus::Canceled {
                let mut daemon = start_daemon(&case.home, &case.fixture, &case.log);
                wait_ready(&case.home, &mut daemon).await;
                let (retry, _) = submitted(
                    client
                        .request(IpcMethod::TaskRetry(ExactRetryParams {
                            task_id,
                            fresh: false,
                            background: true,
                        }))
                        .await
                        .unwrap(),
                );
                assert!(matches!(
                    client.watch(retry, None).await.unwrap().last(),
                    Some(OutputDocument::TaskCompleted(_))
                ));
                case.assert_snapshot(&model_id, true);
                stop_daemon(&mut daemon).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_legacy_terminal_hub_journals_restore_snapshots_and_allow_delete() {
    for replacement in [false, true] {
        for crash in ["before_exchange", "after_exchange", "before_db_commit"] {
            for terminal in [TaskStatus::Canceled, TaskStatus::Failed] {
                let case = HubCommitFixture::new(replacement).await;
                let mut daemon =
                    start_daemon_with_crash(&case.home, &case.fixture, &case.log, Some(crash));
                wait_ready(&case.home, &mut daemon).await;
                let client = v1_client(&case.home);
                let (task_id, model_id) = submitted(
                    client
                        .request(IpcMethod::PullSubmit(case.request.clone()))
                        .await
                        .unwrap(),
                );
                assert_eq!(
                    tokio::time::timeout(WAIT, daemon.wait())
                        .await
                        .unwrap()
                        .unwrap()
                        .code(),
                    Some(86)
                );
                force_legacy_terminal_task(&case.home, &task_id, terminal);
                case.assert_restart(&task_id, &model_id, terminal).await;
                let mut daemon = start_daemon(&case.home, &case.fixture, &case.log);
                wait_ready(&case.home, &mut daemon).await;
                let registry = Registry::open(&case.home.path().join("registry-v2.db")).unwrap();
                let version = registry.task(&task_id).unwrap().state_version;
                drop(registry);
                client
                    .request(IpcMethod::TaskDelete(TaskDeleteParams {
                        task_id: task_id.clone(),
                        dry_run: true,
                        expected_state_version: None,
                    }))
                    .await
                    .unwrap();
                let request = TaskDeleteParams {
                    task_id,
                    dry_run: false,
                    expected_state_version: Some(version),
                };
                for changed in [true, false] {
                    let IpcResult::Document(document) = client
                        .request(IpcMethod::TaskDelete(request.clone()))
                        .await
                        .unwrap()
                    else {
                        panic!("expected delete result");
                    };
                    let OutputDocument::TaskDeleted(deleted) = *document else {
                        panic!("expected task deletion");
                    };
                    assert_eq!(deleted.data.changed, changed);
                }
                if replacement {
                    case.assert_snapshot(&model_id, false);
                }
                stop_daemon(&mut daemon).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_hub_database_completion_failure_rolls_back_published_files() {
    for replacement in [false, true] {
        let case = HubCommitFixture::new(replacement).await;
        let mut daemon = start_daemon_with_controls(
            &case.home,
            &case.fixture,
            &case.log,
            None,
            None,
            Some("after-swap"),
        );
        wait_ready(&case.home, &mut daemon).await;
        let client = v1_client(&case.home);
        let (task_id, model_id) = submitted(
            client
                .request(IpcMethod::PullSubmit(case.request.clone()))
                .await
                .unwrap(),
        );
        case.wait_gate(&task_id, "after-swap").await;
        // A legacy writer bypasses the new in-process decision lock. A failed
        // guarded DB completion must still roll back its filesystem publication.
        force_legacy_terminal_task(&case.home, &task_id, TaskStatus::Canceled);
        case.release(&task_id, "after-swap");
        case.wait_journal_cleanup().await;
        case.assert_snapshot(&model_id, false);
        stop_daemon(&mut daemon).await;
        case.assert_restart(&task_id, &model_id, TaskStatus::Canceled)
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p36_hub_decision_gates_recover_after_process_crash() {
    for replacement in [false, true] {
        for gate in ["after-seal", "after-swap", "before-db", "after-db"] {
            let case = HubCommitFixture::new(replacement).await;
            let mut daemon = start_daemon_with_controls(
                &case.home,
                &case.fixture,
                &case.log,
                None,
                None,
                Some(gate),
            );
            wait_ready(&case.home, &mut daemon).await;
            let client = v1_client(&case.home);
            let (task_id, model_id) = submitted(
                client
                    .request(IpcMethod::PullSubmit(case.request.clone()))
                    .await
                    .unwrap(),
            );
            case.wait_gate(&task_id, gate).await;
            stop_daemon(&mut daemon).await;
            case.assert_restart(&task_id, &model_id, TaskStatus::Completed)
                .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_pull_commit_crash_point_recovers_without_false_completion() {
    for crash_point in [
        "after_download",
        "before_verify",
        "after_verify",
        "before_exchange",
        "after_exchange",
        "before_db_commit",
        "after_db_commit",
    ] {
        let home = TempDir::new().unwrap();
        let fixture = home.path().join("fixture.json");
        let fixture_log = home.path().join("fixture.log");
        let storage = home.path().join("storage");
        write_fixture(
            &fixture,
            &json!({
                "huggingface": {
                    "revision": format!("crash-{crash_point}"),
                    "files": [
                        {"relative_path": "config.json", "content": "{}"},
                        {"relative_path": "model.bin", "content": "crash-fixture"}
                    ]
                }
            }),
        );
        let mut daemon = start_daemon_with_crash(&home, &fixture, &fixture_log, Some(crash_point));
        wait_ready(&home, &mut daemon).await;
        let client = v1_client(&home);
        let (task_id, model_id) = submitted(
            client
                .request(IpcMethod::PullSubmit(pull_request(
                    &format!("huggingface:Acme/Crash-{crash_point}@main"),
                    &storage,
                )))
                .await
                .unwrap(),
        );
        let status = tokio::time::timeout(WAIT, daemon.wait())
            .await
            .unwrap_or_else(|_| panic!("daemon did not reach crash point {crash_point}"))
            .unwrap();
        assert_eq!(status.code(), Some(86), "wrong exit at {crash_point}");

        let registry_path = home.path().join("registry-v2.db");
        let registry = Registry::open(&registry_path).unwrap();
        let crashed_task = registry.task(&task_id).unwrap();
        let crashed_model = registry.model(&model_id).unwrap();
        if crash_point == "after_db_commit" {
            assert_eq!(crashed_task.status, TaskStatus::Completed);
            assert_eq!(crashed_model.state, ModelState::Ready);
        } else {
            assert_ne!(crashed_task.status, TaskStatus::Completed);
            assert_ne!(crashed_model.state, ModelState::Ready);
        }
        drop(registry);

        let mut recovered = start_daemon(&home, &fixture, &fixture_log);
        wait_ready(&home, &mut recovered).await;
        let documents = client.watch(task_id.clone(), None).await.unwrap();
        assert!(
            matches!(documents.last(), Some(OutputDocument::TaskCompleted(_))),
            "task did not recover at {crash_point}"
        );
        let registry = Registry::open(&registry_path).unwrap();
        assert_eq!(
            registry.task(&task_id).unwrap().status,
            TaskStatus::Completed
        );
        assert_eq!(registry.model(&model_id).unwrap().state, ModelState::Ready);
        assert_eq!(
            registry
                .source_attempts(&task_id)
                .unwrap()
                .last()
                .unwrap()
                .status,
            SourceAttemptStatus::Succeeded
        );
        assert_eq!(registry.models().unwrap().len(), 1);
        assert_eq!(registry.tasks().unwrap().len(), 1);
        drop(registry);
        let journal = storage.join(".modelship-journal-v1");
        if journal.exists() {
            assert_eq!(fs::read_dir(journal).unwrap().count(), 0);
        }
        stop_daemon(&mut recovered).await;
    }
}
