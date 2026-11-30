use super::contract::{
    ChecksumAlgorithm, ContentDigest, DigestAlgorithm, FileProgress,
    FileStatus as OutputFileStatus, ModelAvailability, ModelDetail, ModelListItem, ModelSummary,
    OutputModelState, Progress, RemoteCommitStatus, TaskDetail, TaskFailure, TaskSummary,
};
use super::domain::{ErrorCode, ModelSource, ModelState, TaskStatus};
use super::pull::{ChecksumKind, FileStatus, TaskFileProgress};
use super::registry::{ModelRecord, TaskInput, TaskRecord, UnboundImportListInput};

#[must_use]
pub fn task_summary(task: &TaskRecord, input: &TaskInput) -> TaskSummary {
    task_summary_named(task, input_name(input))
}

#[must_use]
pub fn task_summary_named(task: &TaskRecord, model_name: String) -> TaskSummary {
    TaskSummary {
        task_id: task.task_id.clone(),
        kind: task.kind,
        model_id: task.model_id.clone(),
        model_name,
        status: task.status,
        state_version: state_version(task),
        progress: task_progress(task),
        error: task_failure(task),
        retryable: task_retryable(task),
        remote_peer_id: task.remote_peer_id.clone(),
        remote_task_id: task.remote_task_id.clone(),
        remote_model_id: task.remote_model_id.clone(),
        operation_id: task.operation_id.clone(),
        remote_commit_status: remote_commit_status(task),
        remote_cancel_pending: task.remote_cancel_pending,
        progress_phase: task.progress_phase.clone(),
        created_at: task.created_at.clone(),
        updated_at: task.updated_at.clone(),
        started_at: task.started_at.clone(),
        finished_at: task.finished_at.clone(),
    }
}

#[must_use]
#[allow(clippy::too_many_lines)]
pub fn task_detail(
    task: &TaskRecord,
    input: &TaskInput,
    model: Option<&ModelRecord>,
    files: &[TaskFileProgress],
) -> TaskDetail {
    let (source, source_path, storage_root, requested_model_ref, requested_revision, revision) =
        match input {
            TaskInput::Pull {
                model,
                source,
                resolved_revision,
                storage_root,
                ..
            } => (
                Some(ModelSource::from(*source)),
                None,
                storage_root.clone(),
                Some(model.to_string()),
                model.revision.clone(),
                Some(resolved_revision.clone()),
            ),
            TaskInput::Import {
                source_path,
                storage_root,
                ..
            } => (
                Some(ModelSource::Local),
                Some(source_path.clone()),
                storage_root.clone(),
                None,
                None,
                model.map(|item| item.resolved_revision.clone()),
            ),
            TaskInput::ModelshipPull(details) => (
                Some(ModelSource::Modelship),
                None,
                details.storage_root.clone(),
                Some(details.name.display().to_owned()),
                details
                    .expected_content_digest
                    .as_ref()
                    .map(ToString::to_string),
                model
                    .map(|item| item.resolved_revision.clone())
                    .or_else(|| {
                        details
                            .expected_content_digest
                            .as_ref()
                            .map(|digest| digest.resolved_revision().to_owned())
                    }),
            ),
            TaskInput::ModelshipPush(details) => (
                model
                    .map(|item| item.source)
                    .or(Some(ModelSource::Modelship)),
                None,
                details.storage_root.clone(),
                None,
                None,
                model.map(|item| item.resolved_revision.clone()),
            ),
            TaskInput::ModelshipReceive(details) => (
                Some(ModelSource::Modelship),
                None,
                details.storage_root.clone(),
                Some(details.name.display().to_owned()),
                Some(details.content_digest.to_string()),
                Some(details.content_digest.resolved_revision().to_owned()),
            ),
        };
    TaskDetail {
        task_id: task.task_id.clone(),
        kind: task.kind,
        model_id: task.model_id.clone(),
        parent_task_id: task.parent_task_id.clone(),
        model_name: input_name(input),
        status: task.status,
        state_version: state_version(task),
        source,
        source_path,
        storage_root,
        target_path: model.map(|item| item.final_path.clone()),
        requested_model_ref,
        requested_revision,
        resolved_revision: revision,
        progress: task_progress(task),
        files: files
            .iter()
            .enumerate()
            .map(|(index, file)| file_progress(task, index, file))
            .collect(),
        files_page_complete: true,
        files_next_cursor: None,
        error: task_failure(task),
        retryable: task_retryable(task),
        actions: task_actions(task),
        remote_peer_id: task.remote_peer_id.clone(),
        remote_task_id: task.remote_task_id.clone(),
        remote_model_id: task.remote_model_id.clone(),
        operation_id: task.operation_id.clone(),
        remote_commit_status: remote_commit_status(task),
        remote_cancel_pending: task.remote_cancel_pending,
        progress_phase: task.progress_phase.clone(),
        created_at: task.created_at.clone(),
        updated_at: task.updated_at.clone(),
        started_at: task.started_at.clone(),
        finished_at: task.finished_at.clone(),
    }
}

fn file_progress(task: &TaskRecord, index: usize, file: &TaskFileProgress) -> FileProgress {
    let active = task.current_file.as_deref() == Some(file.manifest.relative_path.as_str())
        && matches!(file.status, FileStatus::Downloading | FileStatus::Retrying);
    FileProgress {
        file_index: Some(u64::try_from(index).expect("file index fits in u64")),
        relative_path: file.manifest.relative_path.clone(),
        status: match file.status {
            FileStatus::Pending => OutputFileStatus::Pending,
            FileStatus::Downloading => OutputFileStatus::Downloading,
            FileStatus::Copying => OutputFileStatus::Copying,
            FileStatus::Uploading => OutputFileStatus::Uploading,
            FileStatus::Receiving => OutputFileStatus::Receiving,
            FileStatus::Verifying => OutputFileStatus::Verifying,
            FileStatus::Cached => OutputFileStatus::Cached,
            FileStatus::Completed => OutputFileStatus::Completed,
            FileStatus::Retrying => OutputFileStatus::Retrying,
            FileStatus::Failed => OutputFileStatus::Failed,
        },
        bytes_total: file.manifest.size_bytes,
        bytes_completed: file.bytes_completed,
        speed_bytes_per_second: active.then_some(task.speed_bytes_per_second).flatten(),
        eta_seconds: active.then_some(task.eta_seconds).flatten(),
        checksum_algorithm: match file.manifest.checksum_kind {
            ChecksumKind::Sha256 => ChecksumAlgorithm::Sha256,
            ChecksumKind::Md5 => ChecksumAlgorithm::Md5,
            ChecksumKind::None => ChecksumAlgorithm::None,
        },
        checksum_value: file.manifest.checksum_value.clone(),
    }
}

#[must_use]
pub fn model_summary(
    model: &ModelRecord,
    latest_task: &TaskRecord,
    latest_input: &TaskInput,
) -> ModelSummary {
    let (source_display, source_peer_id, source_ip, source_endpoint, remote_origin) =
        model_source_fields(model);
    ModelSummary {
        model_id: Some(model.model_id.clone()),
        latest_task_id: latest_task.task_id.clone(),
        name: model_name(model),
        source: model.source,
        source_display,
        source_peer_id,
        source_alias: None,
        source_ip,
        source_endpoint,
        remote_origin,
        requested_revision: match latest_input {
            TaskInput::Pull { model, .. } => model.revision.clone(),
            TaskInput::Import { .. }
            | TaskInput::ModelshipPush(..)
            | TaskInput::ModelshipReceive(..) => None,
            TaskInput::ModelshipPull(details) => details
                .expected_content_digest
                .as_ref()
                .map(ToString::to_string),
        },
        resolved_revision: Some(model.resolved_revision.clone()),
        content_digest: model.content_digest.clone().map(|value| ContentDigest {
            algorithm: DigestAlgorithm::Sha256,
            value,
        }),
        label: model.label.clone(),
        state: output_model_state(model, latest_task),
        ownership: model.ownership,
        storage_root: Some(model_storage_root(model)),
        final_path: Some(model.final_path.clone()),
        size_bytes: model.size_bytes,
        file_count: model.file_count,
        progress: task_progress(latest_task),
        created_at: model.created_at.clone(),
        updated_at: if latest_task.status.is_active() {
            latest_task.updated_at.clone()
        } else {
            model.updated_at.clone()
        },
        removed_at: model.removed_at.clone(),
        superseded_at: model.superseded_at.clone(),
    }
}

#[must_use]
pub fn model_list_item(
    model: &ModelRecord,
    latest_task: &TaskRecord,
    requested_revision: Option<String>,
) -> ModelListItem {
    let (source_display, source_peer_id, source_ip, source_endpoint, remote_origin) =
        model_source_fields(model);
    ModelListItem {
        model_id: Some(model.model_id.clone()),
        latest_task_id: latest_task.task_id.clone(),
        name: model_name(model),
        source: model.source,
        source_display,
        source_peer_id,
        source_alias: None,
        source_ip,
        source_endpoint,
        remote_origin,
        requested_revision,
        resolved_revision: Some(model.resolved_revision.clone()),
        content_digest: model.content_digest.clone(),
        label: model.label.clone(),
        state: model_availability(model, latest_task),
        ownership: model.ownership,
        storage_root: Some(model_storage_root(model)),
        final_path: Some(model.final_path.clone()),
        size_bytes: model.size_bytes,
        file_count: model.file_count,
        progress: task_progress(latest_task),
        created_at: model.created_at.clone(),
        updated_at: if latest_task.status.is_active() {
            latest_task.updated_at.clone()
        } else {
            model.updated_at.clone()
        },
        removed_at: model.removed_at.clone(),
        superseded_at: model.superseded_at.clone(),
    }
}

/// Builds the synthetic model-list row for an active import that has not yet
/// completed content identity calculation and therefore has no model ID.
#[must_use]
pub fn unbound_import_list_item(
    task: &TaskRecord,
    input: &UnboundImportListInput,
) -> Option<ModelListItem> {
    if task.model_id.is_some() || !task.status.is_active() {
        return None;
    }
    Some(ModelListItem {
        model_id: None,
        latest_task_id: task.task_id.clone(),
        name: input.name.clone(),
        source: ModelSource::Local,
        source_display: ModelSource::Local.as_str().to_owned(),
        source_peer_id: None,
        source_alias: None,
        source_ip: None,
        source_endpoint: None,
        remote_origin: None,
        requested_revision: None,
        resolved_revision: None,
        content_digest: None,
        label: input.label.clone(),
        state: ModelAvailability::Pending,
        ownership: input.ownership,
        storage_root: Some(input.storage_root.clone()),
        final_path: None,
        size_bytes: task.bytes_total,
        file_count: task.files_total,
        progress: task_progress(task),
        created_at: task.created_at.clone(),
        updated_at: task.updated_at.clone(),
        removed_at: None,
        superseded_at: None,
    })
}

#[must_use]
pub fn model_detail(
    model: &ModelRecord,
    latest_task: &TaskRecord,
    task_input: &TaskInput,
) -> ModelDetail {
    let (source_display, source_peer_id, source_ip, source_endpoint, remote_origin) =
        model_source_fields(model);
    ModelDetail {
        model_id: model.model_id.clone(),
        name: model_name(model),
        source: model.source,
        source_display,
        source_peer_id,
        source_alias: None,
        source_ip,
        source_endpoint,
        remote_origin,
        requested_revision: match task_input {
            TaskInput::Pull { model, .. } => model.revision.clone(),
            TaskInput::Import { .. }
            | TaskInput::ModelshipPush(..)
            | TaskInput::ModelshipReceive(..) => None,
            TaskInput::ModelshipPull(details) => details
                .expected_content_digest
                .as_ref()
                .map(ToString::to_string),
        },
        resolved_revision: model.resolved_revision.clone(),
        label: model.label.clone(),
        state: output_model_state(model, latest_task),
        ownership: model.ownership,
        storage_root: Some(model_storage_root(model)),
        final_path: Some(model.final_path.clone()),
        size_bytes: model.size_bytes.unwrap_or(0),
        file_count: model.file_count.unwrap_or(0),
        content_digest: model.content_digest.clone().map(|value| ContentDigest {
            algorithm: DigestAlgorithm::Sha256,
            value,
        }),
        latest_task: Some(task_summary(latest_task, task_input)),
        created_at: model.created_at.clone(),
        updated_at: model.updated_at.clone(),
        removed_at: model.removed_at.clone(),
        superseded_at: model.superseded_at.clone(),
    }
}

fn model_source_fields(
    model: &ModelRecord,
) -> (
    String,
    Option<super::domain::NodeId>,
    Option<String>,
    Option<String>,
    Option<super::contract::RemoteOrigin>,
) {
    if model.source != ModelSource::Modelship {
        return (model.source.as_str().to_owned(), None, None, None, None);
    }
    let display = model.source_ip_at_transfer.clone().unwrap_or_else(|| {
        model.source_peer_id.as_ref().map_or_else(
            || "unknown".to_owned(),
            |node_id| {
                let suffix = node_id
                    .as_str()
                    .strip_prefix("node_")
                    .unwrap_or(node_id.as_str());
                format!("unknown({})", &suffix[..suffix.len().min(12)])
            },
        )
    });
    (
        display,
        model.source_peer_id.clone(),
        model.source_ip_at_transfer.clone(),
        model.source_endpoint.clone(),
        model.remote_origin.clone(),
    )
}

fn task_progress(task: &TaskRecord) -> Progress {
    #[allow(clippy::cast_precision_loss)]
    let percent = task.bytes_total.and_then(|total| {
        (total > 0).then(|| (task.bytes_completed.min(total) as f64 / total as f64) * 100.0)
    });
    Progress {
        bytes_total: task.bytes_total,
        bytes_completed: task.bytes_completed,
        files_total: task.files_total,
        files_completed: task.files_completed,
        speed_bytes_per_second: task.speed_bytes_per_second,
        eta_seconds: task.eta_seconds,
        percent,
        current_file: task.current_file.clone(),
    }
}

fn state_version(task: &TaskRecord) -> u64 {
    u64::try_from(task.state_version).expect("Registry enforces non-negative task state versions")
}

fn task_failure(task: &TaskRecord) -> Option<TaskFailure> {
    let code = task.error_code.as_deref().and_then(error_code);
    code.map(|code| TaskFailure {
        code,
        message: task
            .error_message
            .clone()
            .unwrap_or_else(|| code.as_str().to_owned()),
        retryable: task
            .error_retryable
            .unwrap_or_else(|| code.default_retryable()),
        action: task.error_action.clone(),
    })
}

#[must_use]
pub fn task_retryable(task: &TaskRecord) -> bool {
    if task.status == TaskStatus::Canceled {
        return true;
    }
    if task.status != TaskStatus::Failed {
        return false;
    }
    let code = task.error_code.as_deref().and_then(error_code);
    task.error_retryable
        .unwrap_or_else(|| code.is_some_and(ErrorCode::default_retryable))
        || (task.remote_peer_id.is_some()
            && matches!(
                code,
                Some(
                    ErrorCode::AuthRequired
                        | ErrorCode::AuthInvalid
                        | ErrorCode::AuthExpired
                        | ErrorCode::AuthRevoked
                )
            ))
}

fn task_actions(task: &TaskRecord) -> Vec<String> {
    if task.status.is_active() {
        vec![
            format!("modelship task --task-id {} --watch", task.task_id),
            format!("modelship task --task-id {} --cancel", task.task_id),
        ]
    } else if task_retryable(task) {
        vec![format!("modelship task --task-id {} --retry", task.task_id)]
    } else {
        Vec::new()
    }
}

fn input_name(input: &TaskInput) -> String {
    match input {
        TaskInput::Pull { model, .. } => format!("{}/{}", model.namespace, model.repository),
        TaskInput::Import { name, .. } => name.display().to_owned(),
        TaskInput::ModelshipPull(details) => details.name.display().to_owned(),
        TaskInput::ModelshipPush(..) => "push".to_owned(),
        TaskInput::ModelshipReceive(details) => details.name.display().to_owned(),
    }
}

fn remote_commit_status(task: &TaskRecord) -> Option<RemoteCommitStatus> {
    match task.remote_commit_status.as_deref()? {
        "not_started" => Some(RemoteCommitStatus::NotStarted),
        "pending" => Some(RemoteCommitStatus::Pending),
        "unknown" => Some(RemoteCommitStatus::Unknown),
        "completed" => Some(RemoteCommitStatus::Completed),
        "not_committed" => Some(RemoteCommitStatus::NotCommitted),
        _ => None,
    }
}

fn model_name(model: &ModelRecord) -> String {
    match (&model.namespace, &model.repository) {
        (Some(namespace), Some(repository)) => format!("{namespace}/{repository}"),
        _ => model.display_name.clone(),
    }
}

fn model_storage_root(model: &ModelRecord) -> super::domain::CanonicalPath {
    model
        .canonical_storage_root
        .clone()
        .or_else(|| model.canonical_source_path.clone())
        .unwrap_or_else(|| model.final_path.clone())
}

fn output_model_state(model: &ModelRecord, latest_task: &TaskRecord) -> OutputModelState {
    if model.superseded_at.is_some() {
        OutputModelState::Superseded
    } else if latest_task.status.is_active() {
        active_output_state(latest_task.status)
    } else if model.removed_at.is_some() {
        OutputModelState::Removed
    } else {
        match model.state {
            ModelState::Ready => OutputModelState::Ready,
            ModelState::Pending => OutputModelState::Queued,
            ModelState::Failed => OutputModelState::Failed,
        }
    }
}

fn model_availability(model: &ModelRecord, latest_task: &TaskRecord) -> ModelAvailability {
    if model.state == ModelState::Ready && model.removed_at.is_none() {
        ModelAvailability::Ready
    } else if latest_task.status.is_active() {
        ModelAvailability::Pending
    } else {
        ModelAvailability::Missing
    }
}

fn active_output_state(status: TaskStatus) -> OutputModelState {
    match status {
        TaskStatus::Queued => OutputModelState::Queued,
        TaskStatus::Resolving => OutputModelState::Resolving,
        TaskStatus::Downloading => OutputModelState::Downloading,
        TaskStatus::Copying => OutputModelState::Copying,
        TaskStatus::Uploading => OutputModelState::Uploading,
        TaskStatus::Receiving => OutputModelState::Receiving,
        TaskStatus::Committing => OutputModelState::Committing,
        TaskStatus::Verifying => OutputModelState::Verifying,
        TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Canceled => {
            unreachable!("only active task statuses have a list state")
        }
    }
}

fn error_code(value: &str) -> Option<ErrorCode> {
    ErrorCode::ALL
        .iter()
        .copied()
        .find(|code| code.as_str() == value)
}
