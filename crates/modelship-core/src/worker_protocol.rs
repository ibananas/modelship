use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::domain::{ChecksumKind, ErrorCode, FileProgressStatus, ModelSource};

pub const WORKER_PROTOCOL_VERSION: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRequest {
    pub protocol_version: u32,
    pub request_id: String,
    #[serde(flatten)]
    pub operation: WorkerOperation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum WorkerOperation {
    Probe {
        nonce: String,
    },
    Resolve {
        source: ModelSource,
        namespace: String,
        repository: String,
        revision: Option<String>,
    },
    Download {
        source: ModelSource,
        namespace: String,
        repository: String,
        revision: String,
        destination: String,
        resume: bool,
        files: Vec<WorkerFile>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerFile {
    pub relative_path: String,
    pub size_bytes: Option<u64>,
    pub checksum_kind: ChecksumKind,
    pub checksum_value: Option<String>,
    pub source_etag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRuntime {
    pub python_version: String,
    pub dependencies: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerEvent {
    pub protocol_version: u32,
    pub request_id: String,
    pub sequence: u64,
    #[serde(flatten)]
    pub event: WorkerEventKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerEventKind {
    Ready {
        runtime: WorkerRuntime,
    },
    ProbeCompleted {
        nonce: String,
    },
    Resolved {
        revision: String,
        files: Vec<WorkerFile>,
        total_bytes: Option<u64>,
    },
    Progress {
        bytes_downloaded: u64,
        bytes_total: Option<u64>,
        files_downloaded: u64,
        files_total: u64,
        current_file: Option<String>,
        speed_bytes_per_second: Option<u64>,
        eta_seconds: Option<u64>,
    },
    FileProgress {
        relative_path: String,
        bytes_downloaded: u64,
        bytes_total: Option<u64>,
        status: FileProgressStatus,
        speed_bytes_per_second: Option<u64>,
        eta_seconds: Option<u64>,
    },
    Completed {
        destination: String,
        bytes_downloaded: u64,
        files_downloaded: u64,
    },
    Error {
        code: ErrorCode,
        message: String,
        retryable: bool,
        retry_after_seconds: Option<u64>,
        action: Option<String>,
    },
}

impl WorkerRequest {
    #[must_use]
    pub fn probe(request_id: impl Into<String>, nonce: impl Into<String>) -> Self {
        Self {
            protocol_version: WORKER_PROTOCOL_VERSION,
            request_id: request_id.into(),
            operation: WorkerOperation::Probe {
                nonce: nonce.into(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{WorkerEvent, WorkerEventKind, WorkerOperation, WorkerRequest};
    use crate::domain::{ErrorCode, FileProgressStatus};

    #[test]
    fn probe_request_has_stable_json_shape() {
        let request = WorkerRequest::probe("req_phase0", "nonce_phase0");
        let value = serde_json::to_value(request).expect("serialize probe request");

        assert_eq!(value["protocol_version"], 2);
        assert_eq!(value["request_id"], "req_phase0");
        assert_eq!(value["operation"], "probe");
        assert_eq!(value["nonce"], "nonce_phase0");
    }

    #[test]
    fn unknown_operation_is_rejected() {
        let result = serde_json::from_str::<WorkerRequest>(
            r#"{"protocol_version":2,"request_id":"req","operation":"unknown"}"#,
        );

        assert!(result.is_err());
    }

    #[test]
    fn probe_request_round_trips() {
        let request = WorkerRequest::probe("req_phase0", "nonce_phase0");
        let json = serde_json::to_string(&request).expect("serialize request");
        let decoded: WorkerRequest = serde_json::from_str(&json).expect("deserialize request");

        assert!(matches!(decoded.operation, WorkerOperation::Probe { .. }));
        assert_eq!(decoded, request);
    }

    #[test]
    fn structured_worker_error_uses_domain_error_code() {
        let event: WorkerEvent = serde_json::from_str(
            r#"{"protocol_version":2,"request_id":"req","sequence":1,"type":"error","code":"RATE_LIMITED","message":"slow down","retryable":true,"retry_after_seconds":4,"action":null}"#,
        )
        .unwrap();
        assert!(matches!(
            event.event,
            WorkerEventKind::Error {
                code: ErrorCode::RateLimited,
                retry_after_seconds: Some(4),
                ..
            }
        ));
    }

    #[test]
    fn file_progress_event_has_a_structured_status() {
        let event: WorkerEvent = serde_json::from_str(
            r#"{"protocol_version":2,"request_id":"req","sequence":2,"type":"file_progress","relative_path":"weights/model.bin","bytes_downloaded":512,"bytes_total":1024,"status":"retrying","speed_bytes_per_second":128,"eta_seconds":4}"#,
        )
        .unwrap();

        assert!(matches!(
            event.event,
            WorkerEventKind::FileProgress {
                status: FileProgressStatus::Retrying,
                bytes_downloaded: 512,
                ..
            }
        ));
    }
}
