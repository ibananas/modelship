use std::fmt;
use std::io;
use std::path::PathBuf;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

use crate::domain::{
    ErrorCode, FileProgressStatus, ModelId, ModelListStatus, ModelSelector, ModelSource, RequestId,
    TaskId, TaskIdSelector,
};
use crate::output::{ModelInfoDocument, ModelListDocument, TaskInfoDocument};
use crate::registry::{ModelCandidate, TaskDetails};

pub const IPC_PROTOCOL_VERSION: u32 = 6;
pub const MAX_FRAME_LENGTH: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcRequest {
    pub protocol_version: u32,
    pub request_id: RequestId,
    #[serde(flatten)]
    pub method: IpcMethod,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params")]
pub enum IpcMethod {
    #[serde(rename = "daemon.health")]
    DaemonHealth,
    #[serde(rename = "daemon.shutdown")]
    DaemonShutdown,
    #[serde(rename = "pull.submit")]
    PullSubmit(PullSubmitParams),
    #[serde(rename = "pull.confirm")]
    PullConfirm(PullConfirmParams),
    #[serde(rename = "import.submit")]
    ImportSubmit(ImportSubmitParams),
    #[serde(rename = "models.list")]
    ModelsList(ModelsListParams),
    #[serde(rename = "models.resolve")]
    ModelsResolve(ModelResolveParams),
    #[serde(rename = "model.info")]
    ModelInfo(ModelInfoParams),
    #[serde(rename = "model.remove")]
    ModelRemove(ModelRemoveParams),
    #[serde(rename = "tasks.resolve")]
    TasksResolve(TaskResolveParams),
    #[serde(rename = "ids.display")]
    IdsDisplay(DisplayIdsParams),
    #[serde(rename = "task.watch")]
    TaskWatch(TaskIdParams),
    #[serde(rename = "task.info")]
    TaskInfo(TaskIdParams),
    #[serde(rename = "task.cancel")]
    TaskCancel(TaskIdParams),
    #[serde(rename = "task.retry")]
    TaskRetry(TaskRetryParams),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullSubmitParams {
    pub model_ref: String,
    pub revision: Option<String>,
    pub source: Option<ModelSource>,
    pub storage_root: PathBuf,
    pub detach: bool,
    pub force: bool,
    pub assume_yes: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullConfirmParams {
    pub plan_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct ImportSubmitParams {
    pub path: PathBuf,
    pub recursive: bool,
    pub model: Option<String>,
    pub revision: Option<String>,
    pub source: ModelSource,
    pub copy: bool,
    pub storage_root: Option<PathBuf>,
    pub force: bool,
    pub assume_yes: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportStatus {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmittedImport {
    pub model_id: ModelId,
    pub task_id: TaskId,
    pub model: String,
    pub source_path: PathBuf,
    pub status: ImportStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelsListParams {
    pub status: ModelListStatus,
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfoParams {
    pub model: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRemoveParams {
    pub model_id: ModelId,
    pub expected_latest_task_id: TaskId,
    pub expected_state_version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovedModelRegistration {
    pub model_id: ModelId,
    pub model: String,
    pub source: ModelSource,
    pub revision: String,
    pub final_path: PathBuf,
    pub size_bytes: Option<i64>,
    pub removed_at: String,
    pub path_existed: bool,
    pub files_deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelResolveParams {
    pub selector: ModelSelector,
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskResolveParams {
    pub selector: TaskIdSelector,
    #[serde(default)]
    pub offset: u64,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisplayIdsParams {
    #[serde(default)]
    pub model_ids: Vec<ModelId>,
    #[serde(default)]
    pub task_ids: Vec<TaskId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelDisplayId {
    pub model_id: ModelId,
    pub display_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDisplayId {
    pub task_id: TaskId,
    pub display_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskIdParams {
    pub task_id: TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_model_id: Option<ModelId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRetryParams {
    pub task_id: TaskId,
    pub restart: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_model_id: Option<ModelId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskFileProgress {
    pub relative_path: String,
    pub bytes_downloaded: i64,
    pub bytes_total: Option<i64>,
    pub status: FileProgressStatus,
    pub speed_bytes_per_second: Option<i64>,
    pub eta_seconds: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcResponse {
    pub protocol_version: u32,
    pub request_id: RequestId,
    #[serde(flatten)]
    pub response: IpcResponseKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcResponseKind {
    Health {
        daemon_version: String,
        daemon_pid: u32,
    },
    Acknowledged,
    PullSubmitted {
        model_id: ModelId,
        task_id: TaskId,
    },
    ImportSubmitted {
        imports: Vec<SubmittedImport>,
    },
    ConfirmationRequired {
        model_id: ModelId,
        final_path: PathBuf,
        plan_token: String,
        expires_in_seconds: u64,
    },
    TaskSnapshot {
        task: TaskDetails,
        #[serde(default)]
        files: Vec<TaskFileProgress>,
        last_event_seq: i64,
    },
    ModelsList {
        document: ModelListDocument,
        #[serde(skip_serializing_if = "Option::is_none")]
        next_offset: Option<u64>,
    },
    ModelCandidates {
        candidates: Vec<ModelCandidate>,
        #[serde(skip_serializing_if = "Option::is_none")]
        next_offset: Option<u64>,
    },
    TaskCandidates {
        task_ids: Vec<TaskId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        next_offset: Option<u64>,
    },
    DisplayIds {
        model_ids: Vec<ModelDisplayId>,
        task_ids: Vec<TaskDisplayId>,
    },
    ModelInfo {
        document: ModelInfoDocument,
    },
    ModelRemoved {
        model: RemovedModelRegistration,
    },
    TaskInfo {
        document: TaskInfoDocument,
    },
    Error {
        error: IpcError,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub action: Option<String>,
}

impl fmt::Display for IpcError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl IpcResponse {
    #[must_use]
    pub fn new(request_id: RequestId, response: IpcResponseKind) -> Self {
        Self {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id,
            response,
        }
    }

    #[must_use]
    pub fn error(
        request_id: RequestId,
        code: ErrorCode,
        message: impl Into<String>,
        retryable: bool,
        action: Option<String>,
    ) -> Self {
        Self::new(
            request_id,
            IpcResponseKind::Error {
                error: IpcError {
                    code,
                    message: message.into(),
                    retryable,
                    action,
                },
            },
        )
    }
}

#[derive(Debug, Error)]
pub enum FrameError {
    #[error("IPC frame exceeds {MAX_FRAME_LENGTH} bytes")]
    TooLarge,
    #[error("IPC stream ended before the newline delimiter")]
    Truncated,
    #[error("IPC I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("IPC JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
}

/// Reads and deserializes one bounded newline-delimited JSON frame.
///
/// # Errors
///
/// Returns an error for I/O failure, an oversized or truncated frame, or invalid JSON.
pub async fn read_json_frame<R, T>(reader: &mut R) -> Result<Option<T>, FrameError>
where
    R: AsyncBufRead + Unpin,
    T: DeserializeOwned,
{
    let mut frame = Vec::new();
    loop {
        let (chunk, consumed, complete) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if frame.is_empty() {
                    return Ok(None);
                }
                return Err(FrameError::Truncated);
            }
            if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
                (available[..newline].to_vec(), newline + 1, true)
            } else {
                (available.to_vec(), available.len(), false)
            }
        };
        if frame.len() + chunk.len() > MAX_FRAME_LENGTH {
            return Err(FrameError::TooLarge);
        }
        frame.extend_from_slice(&chunk);
        reader.consume(consumed);
        if complete {
            return serde_json::from_slice(&frame).map(Some).map_err(Into::into);
        }
    }
}

/// Serializes and writes one newline-delimited JSON frame.
///
/// # Errors
///
/// Returns an error when serialization fails, the frame is oversized, or writing fails.
pub async fn write_json_frame<W, T>(writer: &mut W, value: &T) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let frame = serde_json::to_vec(value)?;
    if frame.len() > MAX_FRAME_LENGTH {
        return Err(FrameError::TooLarge);
    }
    writer.write_all(&frame).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{AsyncWriteExt, BufReader, duplex};

    use super::*;
    use crate::domain::{TaskStatus, VerificationStatus};

    const MODEL_ID: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TASK_ID: &str = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV";

    fn model_candidate() -> ModelCandidate {
        ModelCandidate {
            model_id: MODEL_ID.parse().unwrap(),
            model_ref: "Qwen/Qwen3.6-27B".to_owned(),
            requested_revision: Some("main".to_owned()),
            resolved_revision: "a1b2c3d4".to_owned(),
            source: ModelSource::Modelscope,
            final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
            verification_status: VerificationStatus::Verified,
            size_bytes: Some(1_024),
            updated_at: "2026-08-11T10:00:00.000Z".to_owned(),
            latest_task_id: TASK_ID.parse().unwrap(),
            latest_task_status: TaskStatus::Completed,
            latest_task_state_version: 4,
        }
    }

    #[tokio::test]
    async fn request_round_trips_with_documented_shape() {
        let request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::PullSubmit(PullSubmitParams {
                model_ref: "Qwen/Qwen3.6-27B".to_owned(),
                revision: None,
                source: None,
                storage_root: PathBuf::from("/models"),
                detach: false,
                force: false,
                assume_yes: false,
            }),
        };
        let (mut client, server) = duplex(4096);
        write_json_frame(&mut client, &request).await.unwrap();
        drop(client);
        let decoded: IpcRequest = read_json_frame(&mut BufReader::new(server))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decoded, request);
        let value = serde_json::to_value(request).unwrap();
        assert_eq!(value["method"], "pull.submit");
        assert_eq!(value["params"]["storage_root"], "/models");
    }

    #[test]
    fn import_request_and_result_have_stable_shapes() {
        let request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::ImportSubmit(ImportSubmitParams {
                path: PathBuf::from("/models/Qwen3.6-27B"),
                recursive: false,
                model: None,
                revision: Some("v1".to_owned()),
                source: ModelSource::Local,
                copy: false,
                storage_root: None,
                force: false,
                assume_yes: false,
            }),
        };
        let value = serde_json::to_value(&request).unwrap();
        assert_eq!(value["method"], "import.submit");
        assert_eq!(value["params"]["source"], "local");
        assert_eq!(
            serde_json::from_value::<IpcRequest>(value).unwrap(),
            request
        );

        let response = IpcResponse::new(
            RequestId::new(),
            IpcResponseKind::ImportSubmitted {
                imports: vec![SubmittedImport {
                    model_id: MODEL_ID.parse().unwrap(),
                    task_id: "imp_01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(),
                    model: "Qwen3.6-27B".to_owned(),
                    source_path: PathBuf::from("/models/Qwen3.6-27B"),
                    status: ImportStatus::Created,
                }],
            },
        );
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["type"], "import_submitted");
        assert_eq!(value["imports"][0]["status"], "created");
    }

    #[test]
    fn resolve_selectors_keep_their_string_wire_shape() {
        assert_eq!(IPC_PROTOCOL_VERSION, 6);
        let model_request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::ModelsResolve(ModelResolveParams {
                selector: "mdl_01arz3ndekts".parse().unwrap(),
                offset: 3,
                limit: Some(2),
            }),
        };
        let value = serde_json::to_value(&model_request).unwrap();
        assert_eq!(value["method"], "models.resolve");
        assert_eq!(value["params"]["selector"], "mdl_01ARZ3NDEKTS");
        assert_eq!(value["params"]["offset"], 3);
        assert_eq!(value["params"]["limit"], 2);
        assert_eq!(
            serde_json::from_value::<IpcRequest>(value).unwrap(),
            model_request
        );

        let task_request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::TasksResolve(TaskResolveParams {
                selector: "pull_01arz3ndekts".parse().unwrap(),
                offset: 0,
                limit: None,
            }),
        };
        let value = serde_json::to_value(&task_request).unwrap();
        assert_eq!(value["method"], "tasks.resolve");
        assert_eq!(value["params"]["selector"], "pull_01ARZ3NDEKTS");
        assert_eq!(
            serde_json::from_value::<IpcRequest>(value).unwrap(),
            task_request
        );
    }

    #[test]
    fn candidate_responses_round_trip_with_pagination() {
        let model_response = IpcResponse::new(
            RequestId::new(),
            IpcResponseKind::ModelCandidates {
                candidates: vec![model_candidate()],
                next_offset: Some(2),
            },
        );
        let value = serde_json::to_value(&model_response).unwrap();
        assert_eq!(value["type"], "model_candidates");
        assert_eq!(value["candidates"][0]["model_id"], MODEL_ID);
        assert_eq!(value["next_offset"], 2);
        assert_eq!(
            serde_json::from_value::<IpcResponse>(value).unwrap(),
            model_response
        );

        let task_response = IpcResponse::new(
            RequestId::new(),
            IpcResponseKind::TaskCandidates {
                task_ids: vec![TASK_ID.parse().unwrap()],
                next_offset: Some(7),
            },
        );
        let value = serde_json::to_value(&task_response).unwrap();
        assert_eq!(value["type"], "task_candidates");
        assert_eq!(value["task_ids"], json!([TASK_ID]));
        assert_eq!(value["next_offset"], 7);
        assert_eq!(
            serde_json::from_value::<IpcResponse>(value).unwrap(),
            task_response
        );
    }

    #[test]
    fn display_id_requests_and_responses_keep_full_and_display_values_separate() {
        let model_id: ModelId = MODEL_ID.parse().unwrap();
        let task_id: TaskId = TASK_ID.parse().unwrap();
        let request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::IdsDisplay(DisplayIdsParams {
                model_ids: vec![model_id.clone()],
                task_ids: vec![task_id.clone()],
            }),
        };
        let value = serde_json::to_value(&request).unwrap();
        assert_eq!(value["method"], "ids.display");
        assert_eq!(value["params"]["model_ids"], json!([MODEL_ID]));

        let response = IpcResponse::new(
            RequestId::new(),
            IpcResponseKind::DisplayIds {
                model_ids: vec![ModelDisplayId {
                    model_id,
                    display_id: "mdl_01ARZ3NDEKTS".to_owned(),
                }],
                task_ids: vec![TaskDisplayId {
                    task_id,
                    display_id: "pull_01ARZ3NDEKTS".to_owned(),
                }],
            },
        );
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["model_ids"][0]["model_id"], MODEL_ID);
        assert_eq!(value["model_ids"][0]["display_id"], "mdl_01ARZ3NDEKTS");
        assert_eq!(
            serde_json::from_value::<IpcResponse>(value).unwrap(),
            response
        );
    }

    #[test]
    fn task_action_params_default_and_omit_expected_model_id() {
        let task_params: TaskIdParams = serde_json::from_value(json!({
            "task_id": TASK_ID
        }))
        .unwrap();
        assert_eq!(task_params.expected_model_id, None);
        let value = serde_json::to_value(&task_params).unwrap();
        assert_eq!(value["task_id"], TASK_ID);
        assert!(value.get("expected_model_id").is_none());

        let retry_params: TaskRetryParams = serde_json::from_value(json!({
            "task_id": TASK_ID,
            "restart": false
        }))
        .unwrap();
        assert_eq!(retry_params.expected_model_id, None);
        let value = serde_json::to_value(&retry_params).unwrap();
        assert_eq!(value["task_id"], TASK_ID);
        assert_eq!(value["restart"], false);
        assert!(value.get("expected_model_id").is_none());

        let guarded = TaskIdParams {
            task_id: TASK_ID.parse().unwrap(),
            expected_model_id: Some(MODEL_ID.parse().unwrap()),
        };
        let value = serde_json::to_value(&guarded).unwrap();
        assert_eq!(value["expected_model_id"], MODEL_ID);
        assert_eq!(
            serde_json::from_value::<TaskIdParams>(value).unwrap(),
            guarded
        );
    }

    #[test]
    fn model_remove_request_and_response_make_file_retention_explicit() {
        let request = IpcRequest {
            protocol_version: IPC_PROTOCOL_VERSION,
            request_id: RequestId::new(),
            method: IpcMethod::ModelRemove(ModelRemoveParams {
                model_id: MODEL_ID.parse().unwrap(),
                expected_latest_task_id: TASK_ID.parse().unwrap(),
                expected_state_version: 4,
            }),
        };
        let value = serde_json::to_value(&request).unwrap();
        assert_eq!(value["method"], "model.remove");
        assert_eq!(value["params"]["model_id"], MODEL_ID);
        assert_eq!(value["params"]["expected_state_version"], 4);
        assert_eq!(
            serde_json::from_value::<IpcRequest>(value).unwrap(),
            request
        );

        let response = IpcResponse::new(
            RequestId::new(),
            IpcResponseKind::ModelRemoved {
                model: RemovedModelRegistration {
                    model_id: MODEL_ID.parse().unwrap(),
                    model: "Qwen/Qwen3.6-27B".to_owned(),
                    source: ModelSource::Modelscope,
                    revision: "a1b2c3d4".to_owned(),
                    final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
                    size_bytes: Some(1_024),
                    removed_at: "2026-08-14T10:00:00.000Z".to_owned(),
                    path_existed: true,
                    files_deleted: false,
                },
            },
        );
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["type"], "model_removed");
        assert_eq!(value["model"]["files_deleted"], false);
        assert_eq!(value["model"]["path_existed"], true);
        assert_eq!(
            serde_json::from_value::<IpcResponse>(value).unwrap(),
            response
        );
    }

    #[tokio::test]
    async fn oversized_frame_is_rejected_before_deserialization() {
        let (mut client, server) = duplex(MAX_FRAME_LENGTH + 8);
        let writer = tokio::spawn(async move {
            client
                .write_all(&vec![b'x'; MAX_FRAME_LENGTH + 1])
                .await
                .unwrap();
            client.write_all(b"\n").await.unwrap();
        });
        let result = read_json_frame::<_, serde_json::Value>(&mut BufReader::new(server)).await;
        assert!(matches!(result, Err(FrameError::TooLarge)));
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn missing_newline_is_rejected_as_truncated() {
        let (mut client, server) = duplex(64);
        client.write_all(br#"{"value":1}"#).await.unwrap();
        drop(client);
        let result = read_json_frame::<_, serde_json::Value>(&mut BufReader::new(server)).await;
        assert!(matches!(result, Err(FrameError::Truncated)));
    }
}
