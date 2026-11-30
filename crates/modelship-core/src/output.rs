use std::collections::HashMap;
use std::fmt::Write as _;

use console::measure_text_width;
use serde::{Deserialize, Serialize};

use crate::domain::{ModelId, TaskId};
use crate::registry::{ModelDetails, ModelSummary, TaskDetails};

pub const OUTPUT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Default)]
pub struct IdDisplayMap {
    model_ids: HashMap<ModelId, String>,
    task_ids: HashMap<TaskId, String>,
}

impl IdDisplayMap {
    pub fn insert_model(&mut self, model_id: ModelId, display_id: String) {
        self.model_ids.insert(model_id, display_id);
    }

    pub fn insert_task(&mut self, task_id: TaskId, display_id: String) {
        self.task_ids.insert(task_id, display_id);
    }

    #[must_use]
    pub fn model<'a>(&'a self, model_id: &'a ModelId) -> &'a str {
        self.model_ids
            .get(model_id)
            .map_or_else(|| model_id.as_str(), String::as_str)
    }

    #[must_use]
    pub fn task<'a>(&'a self, task_id: &'a TaskId) -> &'a str {
        self.task_ids
            .get(task_id)
            .map_or_else(|| task_id.as_str(), String::as_str)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelListDocument {
    pub schema_version: u32,
    pub models: Vec<ModelSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfoDocument {
    pub schema_version: u32,
    pub model: ModelDetails,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskInfoDocument {
    pub schema_version: u32,
    pub task: TaskDetails,
}

impl ModelListDocument {
    #[must_use]
    pub fn new(models: Vec<ModelSummary>) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            models,
        }
    }

    /// Serializes this versioned document as indented JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if a contained value cannot be serialized.
    pub fn to_pretty_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    #[must_use]
    pub fn to_text(&self, display_ids: &IdDisplayMap) -> String {
        if self.models.is_empty() {
            return "No models found.\n".to_owned();
        }
        let headers = [
            "MODEL ID", "TASK ID", "MODEL", "SOURCE", "REVISION", "STATUS", "PROGRESS", "SIZE",
            "CREATED",
        ];
        let rows = self
            .models
            .iter()
            .map(|model| {
                vec![
                    display_ids.model(&model.model_id).to_owned(),
                    display_ids.task(&model.task_id).to_owned(),
                    model.model_ref.clone(),
                    model.source.to_string(),
                    model.revision.clone(),
                    model.status.to_string(),
                    format_progress(model.bytes_downloaded, model.bytes_total),
                    model
                        .size_bytes
                        .or(model.bytes_total)
                        .map_or_else(|| "-".to_owned(), format_bytes),
                    format_day(&model.created_at).to_owned(),
                ]
            })
            .collect::<Vec<_>>();
        render_table(&headers, &rows)
    }
}

impl ModelInfoDocument {
    #[must_use]
    pub fn new(model: ModelDetails) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            model,
        }
    }

    /// Serializes this versioned document as indented JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if a contained value cannot be serialized.
    pub fn to_pretty_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    #[must_use]
    pub fn to_text(&self, display_ids: &IdDisplayMap) -> String {
        let model = &self.model.model;
        let mut output = String::new();
        write_line(&mut output, "Model ID", display_ids.model(&model.model_id));
        write_line(
            &mut output,
            "Model",
            &if model.actual_source == crate::domain::ModelSource::Local {
                model.repository.clone()
            } else {
                format!("{}/{}", model.namespace, model.repository)
            },
        );
        write_line(&mut output, "Source", &model.actual_source.to_string());
        write_line(
            &mut output,
            "Requested sources",
            &model
                .requested_sources
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
        );
        write_line(
            &mut output,
            "Requested rev",
            model.requested_revision.as_deref().unwrap_or("default"),
        );
        write_line(&mut output, "Revision", &model.resolved_revision);
        write_line(
            &mut output,
            "Content digest",
            &match (
                self.model.content_digest_kind,
                self.model.content_digest.as_deref(),
            ) {
                (Some(kind), Some(digest)) => format!("{kind}:{digest}"),
                _ => "-".to_owned(),
            },
        );
        write_line(
            &mut output,
            "Status",
            &model.verification_status.to_string(),
        );
        write_line(&mut output, "Path", &model.final_path.display().to_string());
        write_line(
            &mut output,
            "Size",
            &model
                .size_bytes
                .map_or_else(|| "-".to_owned(), format_bytes),
        );
        write_line(
            &mut output,
            "Files",
            &model
                .file_count
                .map_or_else(|| "-".to_owned(), |count| count.to_string()),
        );
        write_line(
            &mut output,
            "Latest task",
            display_ids.task(&model.latest_task_id),
        );
        write_line(
            &mut output,
            "Task attempts",
            &self.model.tasks.len().to_string(),
        );
        if let Some(task) = self.model.tasks.first() {
            write_line(&mut output, "Latest status", &task.status.to_string());
            write_line(
                &mut output,
                "Latest progress",
                &format_progress(task.bytes_downloaded, task.bytes_total),
            );
            write_line(
                &mut output,
                "Latest error",
                task.error_message.as_deref().unwrap_or("-"),
            );
        }
        output
    }
}

impl TaskInfoDocument {
    #[must_use]
    pub fn new(task: TaskDetails) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            task,
        }
    }

    /// Serializes this versioned document as indented JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if a contained value cannot be serialized.
    pub fn to_pretty_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    #[must_use]
    pub fn to_text(&self, display_ids: &IdDisplayMap) -> String {
        let task = &self.task.task;
        let mut output = String::new();
        write_line(&mut output, "Task ID", display_ids.task(&task.task_id));
        write_line(&mut output, "Model ID", display_ids.model(&task.model_id));
        write_line(&mut output, "Status", &task.status.to_string());
        write_line(&mut output, "Revision", &task.resolved_revision);
        write_line(
            &mut output,
            "Final path",
            &task.final_path.display().to_string(),
        );
        write_line(
            &mut output,
            "Staging path",
            &task
                .temp_path
                .as_ref()
                .map_or_else(|| "-".to_owned(), |path| path.display().to_string()),
        );
        write_line(
            &mut output,
            "Source",
            &task
                .current_source
                .map_or_else(|| "-".to_owned(), |source| source.to_string()),
        );
        write_line(
            &mut output,
            "Progress",
            &format_progress(task.bytes_downloaded, task.bytes_total),
        );
        write_line(
            &mut output,
            "Files",
            &format_count(task.files_downloaded, task.files_total),
        );
        write_line(
            &mut output,
            "Current file",
            task.current_file.as_deref().unwrap_or("-"),
        );
        write_line(
            &mut output,
            "Speed",
            &task.speed_bytes_per_second.map_or_else(
                || "-".to_owned(),
                |speed| format!("{}/s", format_bytes(speed)),
            ),
        );
        write_line(
            &mut output,
            "ETA",
            &task
                .eta_seconds
                .map_or_else(|| "-".to_owned(), |seconds| format!("{seconds}s")),
        );
        write_line(
            &mut output,
            "Error",
            task.error_code.as_deref().unwrap_or("-"),
        );
        write_line(
            &mut output,
            "Error message",
            task.error_message.as_deref().unwrap_or("-"),
        );
        write_line(&mut output, "Created", &task.created_at);
        write_line(
            &mut output,
            "Started",
            task.started_at.as_deref().unwrap_or("-"),
        );
        write_line(
            &mut output,
            "Finished",
            task.finished_at.as_deref().unwrap_or("-"),
        );
        write_line(
            &mut output,
            "Source attempts",
            &self.task.source_attempts.len().to_string(),
        );
        output
    }
}

fn render_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths = headers
        .iter()
        .map(|header| measure_text_width(header))
        .collect::<Vec<_>>();
    for row in rows {
        for (index, value) in row.iter().enumerate() {
            widths[index] = widths[index].max(measure_text_width(value));
        }
    }
    let mut output = String::new();
    write_table_row(
        &mut output,
        &headers.iter().map(ToString::to_string).collect::<Vec<_>>(),
        &widths,
    );
    for row in rows {
        write_table_row(&mut output, row, &widths);
    }
    output
}

fn write_table_row(output: &mut String, row: &[String], widths: &[usize]) {
    for (index, value) in row.iter().enumerate() {
        if index > 0 {
            output.push_str("  ");
        }
        output.push_str(value);
        if index + 1 < row.len() {
            output.extend(std::iter::repeat_n(
                ' ',
                widths[index].saturating_sub(measure_text_width(value)),
            ));
        }
    }
    output.push('\n');
}

fn write_line(output: &mut String, label: &str, value: &str) {
    let _ = writeln!(output, "{label:<16} {value}");
}

fn format_progress(downloaded: i64, total: Option<i64>) -> String {
    match total {
        Some(total) if total > 0 => {
            let tenths = (i128::from(downloaded.max(0)) * 1_000 / i128::from(total)).min(1_000);
            format!("{}.{:01}%", tenths / 10, tenths % 10)
        }
        _ => format_bytes(downloaded),
    }
}

fn format_count(current: i64, total: Option<i64>) -> String {
    total.map_or_else(|| current.to_string(), |total| format!("{current}/{total}"))
}

#[must_use]
pub fn format_day(timestamp: &str) -> &str {
    timestamp
        .get(..10)
        .filter(|date| {
            date.bytes().enumerate().all(|(index, byte)| {
                if matches!(index, 4 | 7) {
                    byte == b'-'
                } else {
                    byte.is_ascii_digit()
                }
            })
        })
        .unwrap_or("-")
}

fn format_bytes(bytes: i64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let bytes = bytes.max(0);
    let mut divisor = 1_i64;
    let mut unit = 0;
    while bytes / divisor >= 1024 && unit + 1 < UNITS.len() {
        divisor *= 1024;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} {}", UNITS[unit])
    } else {
        let tenths = i128::from(bytes) * 10 / i128::from(divisor);
        format!("{}.{:01} {}", tenths / 10, tenths % 10, UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use serde_json::json;

    use super::*;
    use crate::domain::{ChecksumKind, ModelSource, TaskStatus, VerificationStatus};
    use crate::registry::{
        ModelFileRecord, ModelRecord, SourceAttemptRecord, SourceAttemptStatus, TaskEventRecord,
        TaskRecord,
    };

    const MODEL_ID: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TASK_ID: &str = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV";

    fn display_ids() -> IdDisplayMap {
        let mut display_ids = IdDisplayMap::default();
        display_ids.insert_model(MODEL_ID.parse().unwrap(), "mdl_01ARZ3NDEKTS".to_owned());
        display_ids.insert_task(TASK_ID.parse().unwrap(), "pull_01ARZ3NDEKTS".to_owned());
        display_ids
    }

    fn summary() -> ModelSummary {
        ModelSummary {
            model_id: MODEL_ID.parse().unwrap(),
            task_id: TASK_ID.parse().unwrap(),
            model_ref: "Qwen/Qwen3.6-27B".to_owned(),
            source: ModelSource::Modelscope,
            revision: "a1b2c3d4".to_owned(),
            status: TaskStatus::Downloading,
            bytes_total: Some(1_000),
            bytes_downloaded: 374,
            size_bytes: None,
            created_at: "2026-08-05T09:00:00.000Z".to_owned(),
            updated_at: "2026-08-06T10:00:00.000Z".to_owned(),
        }
    }

    fn task_record() -> TaskRecord {
        TaskRecord {
            task_id: TASK_ID.parse().unwrap(),
            model_id: MODEL_ID.parse().unwrap(),
            parent_task_id: None,
            staging_key: "stg_fixture".to_owned(),
            status: TaskStatus::Downloading,
            state_version: 2,
            current_source: Some(ModelSource::Modelscope),
            requested_revision: Some("main".to_owned()),
            requested_sources: vec![ModelSource::Modelscope, ModelSource::Huggingface],
            temp_path: Some(PathBuf::from("/models/.modelship-staging/stg_fixture")),
            resolved_revision: "a1b2c3d4".to_owned(),
            final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
            bytes_total: Some(1_000),
            bytes_downloaded: 374,
            files_total: Some(2),
            files_downloaded: 1,
            current_file: Some("model.safetensors".to_owned()),
            speed_bytes_per_second: Some(256),
            eta_seconds: Some(3),
            error_code: None,
            error_message: None,
            created_at: "2026-08-06T10:00:00.000Z".to_owned(),
            started_at: Some("2026-08-06T10:00:01.000Z".to_owned()),
            last_heartbeat_at: Some("2026-08-06T10:00:02.000Z".to_owned()),
            finished_at: None,
        }
    }

    fn task_details() -> TaskDetails {
        TaskDetails {
            task: task_record(),
            source_attempts: vec![SourceAttemptRecord {
                attempt_number: 1,
                source: ModelSource::Modelscope,
                status: SourceAttemptStatus::Running,
                started_at: Some("2026-08-06T10:00:01.000Z".to_owned()),
                finished_at: None,
                error_code: None,
                error_message: None,
                fallback: false,
            }],
            events: vec![TaskEventRecord {
                event_seq: 1,
                event_type: "task_created".to_owned(),
                payload: json!({"status": "queued"}),
                created_at: "2026-08-06T10:00:00.000Z".to_owned(),
            }],
        }
    }

    fn model_details() -> ModelDetails {
        ModelDetails {
            model: ModelRecord {
                model_id: MODEL_ID.parse().unwrap(),
                namespace: "Qwen".to_owned(),
                repository: "Qwen3.6-27B".to_owned(),
                requested_revision: Some("main".to_owned()),
                resolved_revision: "a1b2c3d4".to_owned(),
                requested_sources: vec![ModelSource::Modelscope, ModelSource::Huggingface],
                actual_source: ModelSource::Modelscope,
                storage_root: PathBuf::from("/models"),
                final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
                verification_status: VerificationStatus::Pending,
                file_count: Some(1),
                size_bytes: Some(128),
                latest_task_id: TASK_ID.parse().unwrap(),
                created_at: "2026-08-06T10:00:00.000Z".to_owned(),
                updated_at: "2026-08-06T10:00:02.000Z".to_owned(),
                completed_at: None,
                removed_at: None,
            },
            content_digest_kind: Some(ChecksumKind::Sha256),
            content_digest: Some("a".repeat(64)),
            tasks: vec![task_record()],
            files: vec![ModelFileRecord {
                relative_path: "config.json".to_owned(),
                size_bytes: 128,
                checksum_kind: ChecksumKind::Sha256,
                checksum_value: Some("abc123".to_owned()),
                source_etag: Some("etag-1".to_owned()),
                verified: true,
            }],
        }
    }

    #[test]
    fn list_text_snapshot_is_stable() {
        let output = ModelListDocument::new(vec![summary()]).to_text(&display_ids());
        assert_eq!(
            output,
            "MODEL ID          TASK ID            MODEL             SOURCE      REVISION  STATUS       PROGRESS  SIZE    CREATED\n\
             mdl_01ARZ3NDEKTS  pull_01ARZ3NDEKTS  Qwen/Qwen3.6-27B  modelscope  a1b2c3d4  downloading  37.4%     1000 B  2026-08-05\n"
        );
    }

    #[test]
    fn list_text_shows_only_the_created_day() {
        let output = ModelListDocument::new(vec![summary()]).to_text(&display_ids());
        assert!(output.contains("2026-08-05"));
        assert!(!output.contains("2026-08-05T09:00:00.000Z"));
        assert!(!output.contains("2026-08-06"));
        assert_eq!(format_day("invalid"), "-");
    }

    #[test]
    fn list_text_uses_queryable_short_ids() {
        let output = ModelListDocument::new(vec![summary()]).to_text(&display_ids());
        assert!(output.contains("mdl_01ARZ3NDEKTS"));
        assert!(output.contains("pull_01ARZ3NDEKTS"));
        assert!(!output.contains("mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"));
    }

    #[test]
    fn list_text_aligns_columns_by_terminal_width() {
        let mut wide = summary();
        wide.model_ref = "模型🙂".to_owned();
        let mut narrow = summary();
        narrow.model_ref = "e\u{301}".to_owned();
        let mut ascii = summary();
        ascii.model_ref = "ab".to_owned();
        let output = ModelListDocument::new(vec![wide, narrow, ascii]).to_text(&display_ids());
        let lines = output.lines().collect::<Vec<_>>();
        let source_prefix_widths = lines
            .iter()
            .skip(1)
            .map(|line| {
                let marker = line.find("modelscope").expect("source column");
                measure_text_width(&line[..marker])
            })
            .collect::<Vec<_>>();
        assert!(
            source_prefix_widths
                .windows(2)
                .all(|pair| pair[0] == pair[1])
        );
        assert!(lines[0].contains("MODEL"));
    }

    #[test]
    fn list_json_fixture_has_versioned_schema() {
        let value = serde_json::to_value(ModelListDocument::new(vec![summary()])).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["models"][0]["model_id"], MODEL_ID);
        assert_eq!(value["models"][0]["status"], "downloading");
        assert_eq!(value["models"][0]["bytes_total"], 1_000);
        assert_eq!(value["models"][0]["created_at"], "2026-08-05T09:00:00.000Z");
    }

    #[test]
    fn model_info_text_and_json_use_the_same_fixture() {
        let document = ModelInfoDocument::new(model_details());
        let text = document.to_text(&display_ids());
        assert!(text.contains("Qwen/Qwen3.6-27B"));
        assert!(text.contains(&format!("sha256:{}", "a".repeat(64))));
        assert!(text.contains("mdl_01ARZ3NDEKTS"));
        assert!(!text.contains(MODEL_ID));
        let value: serde_json::Value =
            serde_json::from_str(&document.to_pretty_json().unwrap()).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["model"]["model_id"], MODEL_ID);
        assert_eq!(value["model"]["content_digest_kind"], "sha256");
        assert_eq!(value["model"]["content_digest"], "a".repeat(64));
        assert_eq!(value["model"]["files"][0]["relative_path"], "config.json");
    }

    #[test]
    fn task_info_text_and_json_use_the_same_fixture() {
        let document = TaskInfoDocument::new(task_details());
        let text = document.to_text(&display_ids());
        assert!(text.contains("37.4%"));
        assert!(text.contains("pull_01ARZ3NDEKTS"));
        assert!(!text.contains(TASK_ID));
        let value: serde_json::Value =
            serde_json::from_str(&document.to_pretty_json().unwrap()).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["task"]["task_id"], TASK_ID);
        assert_eq!(value["task"]["source_attempts"][0]["status"], "running");
    }

    #[test]
    fn unknown_total_uses_downloaded_size_without_percentage() {
        let mut model = summary();
        model.bytes_total = None;
        model.bytes_downloaded = 1_048_576;
        let text = ModelListDocument::new(vec![model]).to_text(&display_ids());
        assert!(text.contains("1.0 MiB"));
        assert!(!text.contains('%'));
    }
}
