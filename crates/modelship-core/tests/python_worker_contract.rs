use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use modelship_core::worker_protocol::{
    WORKER_PROTOCOL_VERSION, WorkerEvent, WorkerEventKind, WorkerRequest,
};

#[test]
fn python_worker_round_trips_probe() {
    let python = std::env::var("MODELSHIP_WORKER_PYTHON").unwrap_or_else(|_| "python3".to_owned());
    let workspace = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("resolve workspace root");
    let python_path = workspace.join("python/modelship-worker/src");
    let request = WorkerRequest::probe("req_phase0_contract", "nonce_phase0_contract");
    let request_line = serde_json::to_string(&request).expect("serialize request") + "\n";

    let mut child = Command::new(python)
        .args(["-m", "modelship_worker"])
        .env("PYTHONPATH", python_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start Python worker");

    child
        .stdin
        .take()
        .expect("worker stdin")
        .write_all(request_line.as_bytes())
        .expect("write worker request");

    let output = child.wait_with_output().expect("wait for Python worker");
    assert!(
        output.status.success(),
        "worker failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "worker wrote unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let events: Vec<WorkerEvent> = String::from_utf8(output.stdout)
        .expect("worker stdout is UTF-8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("worker emitted valid JSON event"))
        .collect();

    assert_eq!(events.len(), 2);
    assert_eq!(events[0].protocol_version, WORKER_PROTOCOL_VERSION);
    assert_eq!(events[0].request_id, "req_phase0_contract");
    assert!(matches!(events[0].event, WorkerEventKind::Ready { .. }));
    assert_eq!(
        events[1].event,
        WorkerEventKind::ProbeCompleted {
            nonce: "nonce_phase0_contract".to_owned()
        }
    );
}
