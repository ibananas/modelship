use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::domain::{
    ChecksumKind, ErrorCode, MIN_ID_SELECTOR_SUFFIX_LENGTH, ModelId, ModelListStatus, ModelRef,
    ModelSelector, ModelSource, TaskId, TaskIdSelector, TaskStatus, VerificationStatus,
};

const MIGRATIONS: &[(i64, &str)] = &[
    (1, include_str!("../migrations/0001_init.sql")),
    (2, include_str!("../migrations/0002_progress_metrics.sql")),
    (3, include_str!("../migrations/0003_task_files.sql")),
    (
        4,
        include_str!("../migrations/0004_task_request_policy.sql"),
    ),
    (5, include_str!("../migrations/0005_local_import.sql")),
    (6, include_str!("../migrations/0006_async_local_import.sql")),
    (7, include_str!("../migrations/0007_model_removal.sql")),
];
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const REGISTERED_MODEL: &str = "m.removed_at IS NULL";

#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("failed to open registry {path}: {source}")]
    Open {
        path: PathBuf,
        source: rusqlite::Error,
    },
    #[error("failed to set registry permissions for {path}: {source}")]
    Permissions { path: PathBuf, source: io::Error },
    #[error("registry migration {version} failed: {source}")]
    Migration {
        version: i64,
        source: rusqlite::Error,
    },
    #[error("registry schema version {found} is newer than supported version {supported}")]
    SchemaTooNew { found: i64, supported: i64 },
    #[error("registry operation failed: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("invalid registry data: {0}")]
    InvalidData(String),
    #[error("task state changed concurrently: {0}")]
    StateConflict(TaskId),
    #[error("model has an active task: {0}")]
    ModelActive(TaskId),
    #[error("model not found: {0}")]
    ModelNotFound(ModelId),
    #[error("task not found: {0}")]
    TaskNotFound(TaskId),
}

impl RegistryError {
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::Open { .. } | Self::Permissions { .. } | Self::Sql(_) | Self::InvalidData(_) => {
                ErrorCode::RegistryOpenFailed
            }
            Self::Migration { .. } | Self::SchemaTooNew { .. } => {
                ErrorCode::RegistryMigrationFailed
            }
            Self::StateConflict(_) | Self::ModelActive(_) => ErrorCode::StateConflict,
            Self::ModelNotFound(_) => ErrorCode::ModelNotFoundLocal,
            Self::TaskNotFound(_) => ErrorCode::TaskNotFound,
        }
    }
}

#[derive(Debug)]
pub struct Registry {
    connection: Connection,
}

#[derive(Debug, Clone)]
pub struct NewModelTask {
    pub model_id: ModelId,
    pub task_id: TaskId,
    pub model_ref: ModelRef,
    pub resolved_revision: String,
    pub requested_sources: Vec<ModelSource>,
    pub actual_source: ModelSource,
    pub storage_root: PathBuf,
    pub final_path: PathBuf,
    pub staging_key: String,
    pub temp_path: Option<PathBuf>,
    pub files: Vec<NewModelFile>,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct NewTask {
    pub task_id: TaskId,
    pub model_id: ModelId,
    pub parent_task_id: Option<TaskId>,
    pub staging_key: String,
    pub source: ModelSource,
    pub requested_revision: Option<String>,
    pub requested_sources: Vec<ModelSource>,
    pub temp_path: Option<PathBuf>,
    pub resolved_revision: String,
    pub final_path: PathBuf,
    pub files: Option<Vec<NewModelFile>>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskTransition {
    pub expected_status: TaskStatus,
    pub expected_version: i64,
    pub next_status: TaskStatus,
    pub changed_at: String,
    pub error_code: Option<ErrorCode>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskProgress {
    pub expected_version: i64,
    pub bytes_total: Option<i64>,
    pub bytes_downloaded: i64,
    pub files_total: Option<i64>,
    pub files_downloaded: i64,
    pub current_file: Option<String>,
    pub speed_bytes_per_second: Option<i64>,
    pub eta_seconds: Option<i64>,
    pub heartbeat_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewModelFile {
    pub relative_path: String,
    pub size_bytes: i64,
    pub checksum_kind: ChecksumKind,
    pub checksum_value: Option<String>,
    pub source_etag: Option<String>,
    pub verified: bool,
}

#[derive(Debug, Clone)]
pub struct NewImportedModel {
    pub model_id: ModelId,
    pub task_id: TaskId,
    pub model_ref: ModelRef,
    pub resolved_revision: String,
    pub storage_root: PathBuf,
    pub final_path: PathBuf,
    pub files: Vec<NewModelFile>,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct NewImportTask {
    pub model_id: ModelId,
    pub existing_model_id: Option<ModelId>,
    pub task_id: TaskId,
    pub model_ref: ModelRef,
    pub source_path: PathBuf,
    pub copy_mode: bool,
    pub force_replace: bool,
    pub storage_root: PathBuf,
    pub provisional_final_path: PathBuf,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportJob {
    pub task_id: TaskId,
    pub source_path: PathBuf,
    pub storage_root: PathBuf,
    pub copy_mode: bool,
    pub force_replace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceAttemptUpdate {
    pub attempt_number: i64,
    pub source: ModelSource,
    pub status: SourceAttemptStatus,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub error_code: Option<ErrorCode>,
    pub error_message: Option<String>,
    pub fallback: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceAttemptStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
}

impl std::fmt::Display for SourceAttemptStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = serde_json::to_value(self).map_err(|_| std::fmt::Error)?;
        formatter.write_str(value.as_str().ok_or(std::fmt::Error)?)
    }
}

impl FromStr for SourceAttemptStatus {
    type Err = RegistryError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        serde_json::from_value(Value::String(value.to_owned())).map_err(|_| {
            RegistryError::InvalidData(format!("invalid source attempt status: {value}"))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSummary {
    pub model_id: ModelId,
    pub task_id: TaskId,
    pub model_ref: String,
    pub source: ModelSource,
    pub revision: String,
    pub status: TaskStatus,
    pub bytes_total: Option<i64>,
    pub bytes_downloaded: i64,
    pub size_bytes: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCandidate {
    pub model_id: ModelId,
    pub model_ref: String,
    pub requested_revision: Option<String>,
    pub resolved_revision: String,
    pub source: ModelSource,
    pub final_path: PathBuf,
    pub verification_status: VerificationStatus,
    pub size_bytes: Option<i64>,
    pub updated_at: String,
    pub latest_task_id: TaskId,
    pub latest_task_status: TaskStatus,
    pub latest_task_state_version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRecord {
    pub model_id: ModelId,
    pub namespace: String,
    pub repository: String,
    pub requested_revision: Option<String>,
    pub resolved_revision: String,
    pub requested_sources: Vec<ModelSource>,
    pub actual_source: ModelSource,
    pub storage_root: PathBuf,
    pub final_path: PathBuf,
    pub verification_status: VerificationStatus,
    pub file_count: Option<i64>,
    pub size_bytes: Option<i64>,
    pub latest_task_id: TaskId,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub removed_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub task_id: TaskId,
    pub model_id: ModelId,
    pub parent_task_id: Option<TaskId>,
    pub staging_key: String,
    pub status: TaskStatus,
    pub state_version: i64,
    pub current_source: Option<ModelSource>,
    pub requested_revision: Option<String>,
    pub requested_sources: Vec<ModelSource>,
    pub temp_path: Option<PathBuf>,
    pub resolved_revision: String,
    pub final_path: PathBuf,
    pub bytes_total: Option<i64>,
    pub bytes_downloaded: i64,
    pub files_total: Option<i64>,
    pub files_downloaded: i64,
    pub current_file: Option<String>,
    pub speed_bytes_per_second: Option<i64>,
    pub eta_seconds: Option<i64>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub last_heartbeat_at: Option<String>,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelFileRecord {
    pub relative_path: String,
    pub size_bytes: i64,
    pub checksum_kind: ChecksumKind,
    pub checksum_value: Option<String>,
    pub source_etag: Option<String>,
    pub verified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceAttemptRecord {
    pub attempt_number: i64,
    pub source: ModelSource,
    pub status: SourceAttemptStatus,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub fallback: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskEventRecord {
    pub event_seq: i64,
    pub event_type: String,
    pub payload: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelDetails {
    #[serde(flatten)]
    pub model: ModelRecord,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_digest_kind: Option<ChecksumKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_digest: Option<String>,
    pub tasks: Vec<TaskRecord>,
    pub files: Vec<ModelFileRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDetails {
    #[serde(flatten)]
    pub task: TaskRecord,
    pub source_attempts: Vec<SourceAttemptRecord>,
    pub events: Vec<TaskEventRecord>,
}

impl Registry {
    /// Opens, configures, and migrates a Registry database.
    ///
    /// # Errors
    ///
    /// Returns an error when `SQLite` cannot open, configure, or migrate the database.
    pub fn open(path: &Path) -> Result<Self, RegistryError> {
        let connection = Connection::open(path).map_err(|source| RegistryError::Open {
            path: path.to_path_buf(),
            source,
        })?;
        set_private_registry_permissions(path)?;
        connection
            .busy_timeout(BUSY_TIMEOUT)
            .and_then(|()| {
                connection.execute_batch("PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL;")
            })
            .map_err(|source| RegistryError::Open {
                path: path.to_path_buf(),
                source,
            })?;
        let mut registry = Self { connection };
        registry.migrate()?;
        Ok(registry)
    }

    fn migrate(&mut self) -> Result<(), RegistryError> {
        apply_migrations(&mut self.connection, MIGRATIONS)
    }

    /// Creates a model, its initial task, source attempt, and event atomically.
    ///
    /// # Errors
    ///
    /// Returns an error when input validation or the database transaction fails.
    pub fn create_model_with_task(&mut self, input: &NewModelTask) -> Result<(), RegistryError> {
        validate_new_model_task(input)?;
        let requested_sources = serde_json::to_string(&input.requested_sources)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "INSERT INTO models (
                model_id, namespace, repository, requested_revision, resolved_revision,
                requested_sources_json, actual_source, storage_root, final_path,
                verification_status, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'pending', ?10, ?10)",
            params![
                input.model_id.as_str(),
                input.model_ref.namespace,
                input.model_ref.repository,
                input.model_ref.revision,
                input.resolved_revision,
                requested_sources,
                input.actual_source.to_string(),
                input.storage_root.to_string_lossy(),
                input.final_path.to_string_lossy(),
                input.created_at,
            ],
        )?;
        transaction.execute(
            "INSERT INTO pull_tasks (
                task_id, model_id, staging_key, status, current_source, temp_path,
                resolved_revision, final_path, requested_revision, requested_sources_json,
                created_at
             ) VALUES (?1, ?2, ?3, 'queued', ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                input.task_id.as_str(),
                input.model_id.as_str(),
                input.staging_key,
                input.actual_source.to_string(),
                input.temp_path.as_ref().map(|path| path.to_string_lossy()),
                input.resolved_revision,
                input.final_path.to_string_lossy(),
                input.model_ref.revision,
                requested_sources,
                input.created_at,
            ],
        )?;
        transaction.execute(
            "UPDATE models SET latest_task_id = ?1 WHERE model_id = ?2",
            params![input.task_id.as_str(), input.model_id.as_str()],
        )?;
        transaction.execute(
            "INSERT INTO task_source_attempts (
                task_id, attempt_number, source, status, fallback
             ) VALUES (?1, 1, ?2, 'pending', 0)",
            params![input.task_id.as_str(), input.actual_source.to_string()],
        )?;
        insert_model_files(&transaction, &input.model_id, &input.files)?;
        insert_task_files(&transaction, &input.task_id, &input.files)?;
        insert_event(
            &transaction,
            &input.task_id,
            "task_created",
            &serde_json::json!({"status": "queued"}),
            &input.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Finds the latest in-place local import for one logical name and canonical path.
    ///
    /// # Errors
    ///
    /// Returns an error when stored data is invalid or the query fails.
    pub fn find_local_import(
        &self,
        model_ref: &ModelRef,
        final_path: &Path,
    ) -> Result<Option<ModelRecord>, RegistryError> {
        let final_path_text = path_to_utf8(final_path, "import final path")?;
        self.connection
            .query_row(
                "SELECT model_id, namespace, repository, requested_revision,
                    resolved_revision, requested_sources_json, actual_source, storage_root,
                    final_path, verification_status, file_count, size_bytes, latest_task_id,
                    created_at, updated_at, completed_at, removed_at
                 FROM models
                 WHERE actual_source = 'local' AND namespace = ?1 AND repository = ?2
                   AND final_path = ?3
                 ORDER BY updated_at DESC, model_id DESC LIMIT 1",
                params![model_ref.namespace, model_ref.repository, final_path_text,],
                model_record_from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Finds the latest local registration for one logical name and requested revision.
    ///
    /// # Errors
    ///
    /// Returns an error when stored data is invalid or the query fails.
    pub fn find_local_model(
        &self,
        model_ref: &ModelRef,
    ) -> Result<Option<ModelRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT model_id, namespace, repository, requested_revision,
                    resolved_revision, requested_sources_json, actual_source, storage_root,
                    final_path, verification_status, file_count, size_bytes, latest_task_id,
                    created_at, updated_at, completed_at, removed_at
                 FROM models
                 WHERE actual_source = 'local' AND namespace = ?1 AND repository = ?2
                   AND requested_revision IS ?3
                 ORDER BY updated_at DESC, model_id DESC LIMIT 1",
                params![
                    model_ref.namespace,
                    model_ref.repository,
                    model_ref.revision,
                ],
                model_record_from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Creates a durable local import task without scanning model contents.
    ///
    /// # Errors
    ///
    /// Returns an error when paths are unsafe, a model already has an active task, or the
    /// transaction fails.
    #[allow(clippy::too_many_lines)]
    pub fn create_import_task(&mut self, input: &NewImportTask) -> Result<(), RegistryError> {
        if input.model_ref.namespace != "local"
            || input.model_ref.repository.is_empty()
            || !input.source_path.is_absolute()
            || !input.storage_root.is_absolute()
            || !input.provisional_final_path.is_absolute()
            || !is_strict_descendant(&input.storage_root, &input.provisional_final_path)
            || input
                .existing_model_id
                .as_ref()
                .is_some_and(|model_id| model_id != &input.model_id)
        {
            return Err(RegistryError::InvalidData(
                "local import name or paths are invalid".to_owned(),
            ));
        }
        let source_path = path_to_utf8(&input.source_path, "import source path")?;
        let storage_root = path_to_utf8(&input.storage_root, "import storage path")?;
        let provisional_final_path =
            path_to_utf8(&input.provisional_final_path, "import final path")?;
        let requested_sources = serde_json::to_string(&[ModelSource::Local])
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let pending_revision = format!("pending-{}", input.task_id.as_str());
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing_model_id) = &input.existing_model_id {
            let identity = transaction
                .query_row(
                    "SELECT namespace, repository, requested_revision, actual_source
                     FROM models WHERE model_id = ?1",
                    [existing_model_id.as_str()],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            parse_column::<ModelSource>(row, 3, "model source")?,
                        ))
                    },
                )
                .optional()?
                .ok_or_else(|| RegistryError::ModelNotFound(existing_model_id.clone()))?;
            if identity.0 != input.model_ref.namespace
                || identity.1 != input.model_ref.repository
                || identity.2 != input.model_ref.revision
                || identity.3 != ModelSource::Local
            {
                return Err(RegistryError::InvalidData(
                    "existing model does not match the local import".to_owned(),
                ));
            }
            let active_task = transaction
                .query_row(
                    "SELECT task_id FROM pull_tasks
                     WHERE model_id = ?1
                       AND status IN ('queued', 'resolving', 'downloading', 'verifying')
                     LIMIT 1",
                    [existing_model_id.as_str()],
                    |row| parse_column(row, 0, "task ID"),
                )
                .optional()?;
            if let Some(task_id) = active_task {
                return Err(RegistryError::StateConflict(task_id));
            }
        } else {
            transaction.execute(
                "INSERT INTO models (
                    model_id, namespace, repository, requested_revision, resolved_revision,
                    requested_sources_json, actual_source, storage_root, final_path,
                    verification_status, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'local', ?7, ?8, 'pending', ?9, ?9)",
                params![
                    input.model_id.as_str(),
                    input.model_ref.namespace,
                    input.model_ref.repository,
                    input.model_ref.revision,
                    pending_revision,
                    requested_sources,
                    &storage_root,
                    &provisional_final_path,
                    input.created_at,
                ],
            )?;
        }
        transaction.execute(
            "INSERT INTO pull_tasks (
                task_id, model_id, staging_key, status, current_source,
                requested_revision, requested_sources_json, resolved_revision,
                final_path, created_at
             ) VALUES (?1, ?2, ?3, 'queued', 'local', ?4, ?5, ?6, ?7, ?8)",
            params![
                input.task_id.as_str(),
                input.model_id.as_str(),
                format!("import_{}", input.task_id.as_str()),
                input.model_ref.revision,
                requested_sources,
                pending_revision,
                &provisional_final_path,
                input.created_at,
            ],
        )?;
        transaction.execute(
            "UPDATE models SET latest_task_id = ?1, updated_at = ?2 WHERE model_id = ?3",
            params![
                input.task_id.as_str(),
                input.created_at,
                input.model_id.as_str(),
            ],
        )?;
        transaction.execute(
            "INSERT INTO task_source_attempts (
                task_id, attempt_number, source, status, fallback
             ) VALUES (?1, 1, 'local', 'pending', 0)",
            [input.task_id.as_str()],
        )?;
        transaction.execute(
            "INSERT INTO import_jobs (
                task_id, source_path, storage_root, copy_mode, force_replace
             ) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                input.task_id.as_str(),
                &source_path,
                &storage_root,
                input.copy_mode,
                input.force_replace,
            ],
        )?;
        insert_event(
            &transaction,
            &input.task_id,
            "task_created",
            &serde_json::json!({"status": "queued", "kind": "import"}),
            &input.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Loads the durable parameters for a local import task.
    ///
    /// # Errors
    ///
    /// Returns an error when the query or stored task ID is invalid.
    pub fn import_job(&self, task_id: &TaskId) -> Result<Option<ImportJob>, RegistryError> {
        self.connection
            .query_row(
                "SELECT task_id, source_path, storage_root, copy_mode, force_replace
                 FROM import_jobs WHERE task_id = ?1",
                [task_id.as_str()],
                |row| {
                    Ok(ImportJob {
                        task_id: parse_column(row, 0, "task ID")?,
                        source_path: PathBuf::from(row.get::<_, String>(1)?),
                        storage_root: PathBuf::from(row.get::<_, String>(2)?),
                        copy_mode: row.get(3)?,
                        force_replace: row.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Atomically records a fully hashed local snapshot and a completed import task.
    ///
    /// # Errors
    ///
    /// Returns an error for unsafe metadata or a database failure.
    pub fn create_imported_model(&mut self, input: &NewImportedModel) -> Result<(), RegistryError> {
        validate_imported_model(input)?;
        let storage_root = path_to_utf8(&input.storage_root, "import storage path")?;
        let final_path = path_to_utf8(&input.final_path, "import final path")?;
        let (file_count, size_bytes) = manifest_totals(&input.files)?;
        let sources = serde_json::to_string(&[ModelSource::Local])
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "INSERT INTO models (
                model_id, namespace, repository, requested_revision, resolved_revision,
                requested_sources_json, actual_source, storage_root, final_path,
                verification_status, file_count, size_bytes, latest_task_id,
                created_at, updated_at, completed_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'local', ?7, ?8, 'verified',
                ?9, ?10, ?11, ?12, ?12, ?12)",
            params![
                input.model_id.as_str(),
                input.model_ref.namespace,
                input.model_ref.repository,
                input.model_ref.revision,
                input.resolved_revision,
                sources,
                &storage_root,
                &final_path,
                file_count,
                size_bytes,
                input.task_id.as_str(),
                input.created_at,
            ],
        )?;
        insert_completed_import_task(&transaction, input, &sources, file_count, size_bytes)?;
        insert_model_files(&transaction, &input.model_id, &input.files)?;
        insert_task_files(&transaction, &input.task_id, &input.files)?;
        insert_import_events(&transaction, &input.task_id, &input.created_at)?;
        transaction.commit()?;
        Ok(())
    }

    /// Replaces an existing local import while preserving its model and task history.
    ///
    /// # Errors
    ///
    /// Returns an error when the target is not a local model or the update conflicts.
    pub fn replace_imported_model(
        &mut self,
        model_id: &ModelId,
        input: &NewImportedModel,
    ) -> Result<(), RegistryError> {
        validate_imported_model(input)?;
        let storage_root = path_to_utf8(&input.storage_root, "import storage path")?;
        let final_path = path_to_utf8(&input.final_path, "import final path")?;
        let (file_count, size_bytes) = manifest_totals(&input.files)?;
        let sources = serde_json::to_string(&[ModelSource::Local])
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = transaction.execute(
            "UPDATE models SET requested_revision = ?1, resolved_revision = ?2,
                requested_sources_json = ?3, storage_root = ?4, final_path = ?5,
                verification_status = 'verified', file_count = ?6, size_bytes = ?7,
                latest_task_id = ?8, updated_at = ?9, completed_at = ?9
             WHERE model_id = ?10 AND actual_source = 'local'",
            params![
                input.model_ref.revision,
                input.resolved_revision,
                sources,
                &storage_root,
                &final_path,
                file_count,
                size_bytes,
                input.task_id.as_str(),
                input.created_at,
                model_id.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        let mut task_input = input.clone();
        task_input.model_id = model_id.clone();
        insert_completed_import_task(&transaction, &task_input, &sources, file_count, size_bytes)?;
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [model_id.as_str()],
        )?;
        insert_model_files(&transaction, model_id, &input.files)?;
        insert_task_files(&transaction, &input.task_id, &input.files)?;
        insert_import_events(&transaction, &input.task_id, &input.created_at)?;
        transaction.commit()?;
        Ok(())
    }

    /// Creates a new task for an existing model and makes it the latest attempt.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is missing, another active task exists, or the
    /// transaction fails.
    pub fn create_task_for_model(&mut self, input: &NewTask) -> Result<(), RegistryError> {
        validate_requested_sources(&input.requested_sources, input.source)?;
        if !valid_staging_key(&input.staging_key)
            || !valid_path_component(&input.resolved_revision)
            || !input.final_path.is_absolute()
            || input
                .temp_path
                .as_ref()
                .is_some_and(|path| !path.is_absolute())
        {
            return Err(RegistryError::InvalidData(
                "task staging key must be non-empty and temp path must be absolute".to_owned(),
            ));
        }
        if let Some(files) = &input.files {
            validate_model_files(files)?;
        }
        let requested_sources = serde_json::to_string(&input.requested_sources)
            .map_err(|error| RegistryError::InvalidData(error.to_string()))?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let storage_root = transaction
            .query_row(
                "SELECT storage_root FROM models WHERE model_id = ?1",
                [input.model_id.as_str()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| RegistryError::ModelNotFound(input.model_id.clone()))?;
        let storage_root = Path::new(&storage_root);
        if !is_strict_descendant(storage_root, &input.final_path)
            || input
                .temp_path
                .as_ref()
                .is_some_and(|path| !is_strict_descendant(storage_root, path))
        {
            return Err(RegistryError::InvalidData(
                "task paths must remain inside the model storage root".to_owned(),
            ));
        }
        let active_task = transaction
            .query_row(
                "SELECT task_id FROM pull_tasks
                 WHERE model_id = ?1
                   AND status IN ('queued', 'resolving', 'downloading', 'verifying')
                 LIMIT 1",
                [input.model_id.as_str()],
                |row| parse_column(row, 0, "task ID"),
            )
            .optional()?;
        if let Some(task_id) = active_task {
            return Err(RegistryError::StateConflict(task_id));
        }
        transaction.execute(
            "INSERT INTO pull_tasks (
                task_id, model_id, parent_task_id, staging_key, status, current_source,
                requested_revision, requested_sources_json, temp_path, resolved_revision,
                final_path, created_at
             ) VALUES (?1, ?2, ?3, ?4, 'queued', ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                input.task_id.as_str(),
                input.model_id.as_str(),
                input.parent_task_id.as_ref().map(TaskId::as_str),
                input.staging_key,
                input.source.to_string(),
                input.requested_revision,
                requested_sources,
                input.temp_path.as_ref().map(|path| path.to_string_lossy()),
                input.resolved_revision,
                input.final_path.to_string_lossy(),
                input.created_at,
            ],
        )?;
        transaction.execute(
            "UPDATE models SET latest_task_id = ?1, updated_at = ?2 WHERE model_id = ?3",
            params![
                input.task_id.as_str(),
                input.created_at,
                input.model_id.as_str()
            ],
        )?;
        transaction.execute(
            "INSERT INTO task_source_attempts (
                task_id, attempt_number, source, status, fallback
             ) VALUES (?1, 1, ?2, 'pending', 0)",
            params![input.task_id.as_str(), input.source.to_string()],
        )?;
        populate_task_files(&transaction, input)?;
        insert_event(
            &transaction,
            &input.task_id,
            "task_created",
            &serde_json::json!({
                "status": "queued",
                "parent_task_id": input.parent_task_id,
            }),
            &input.created_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Applies a legal task transition using optimistic locking.
    ///
    /// # Errors
    ///
    /// Returns an error for an illegal transition, stale state version, or database failure.
    pub fn transition_task(
        &mut self,
        task_id: &TaskId,
        transition: &TaskTransition,
    ) -> Result<i64, RegistryError> {
        if !transition
            .expected_status
            .can_transition_to(transition.next_status)
        {
            return Err(RegistryError::InvalidData(format!(
                "illegal task transition: {} -> {}",
                transition.expected_status, transition.next_status
            )));
        }
        let next_version = transition.expected_version + 1;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = transaction.execute(
            "UPDATE pull_tasks SET
                status = ?1,
                state_version = ?2,
                error_code = ?3,
                error_message = ?4,
                started_at = CASE
                    WHEN started_at IS NULL AND ?1 <> 'queued' THEN ?5 ELSE started_at END,
                finished_at = CASE
                    WHEN ?1 IN ('completed', 'failed', 'canceled') THEN ?5 ELSE NULL END,
                last_heartbeat_at = CASE
                    WHEN ?1 IN ('resolving', 'downloading', 'verifying') THEN ?5
                    ELSE last_heartbeat_at END
             WHERE task_id = ?6 AND status = ?7 AND state_version = ?8",
            params![
                transition.next_status.to_string(),
                next_version,
                transition.error_code.map(ErrorCode::as_str),
                transition.error_message,
                transition.changed_at,
                task_id.as_str(),
                transition.expected_status.to_string(),
                transition.expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        insert_event(
            &transaction,
            task_id,
            "status_changed",
            &serde_json::json!({
                "from": transition.expected_status,
                "to": transition.next_status,
                "state_version": next_version,
            }),
            &transition.changed_at,
        )?;
        transaction.commit()?;
        Ok(next_version)
    }

    /// Updates a non-terminal task progress snapshot using optimistic locking.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale state version, terminal task, or database failure.
    pub fn update_progress(
        &mut self,
        task_id: &TaskId,
        progress: &TaskProgress,
    ) -> Result<i64, RegistryError> {
        let next_version = progress.expected_version + 1;
        let changed = self.connection.execute(
            "UPDATE pull_tasks SET
                state_version = ?1, bytes_total = ?2, bytes_downloaded = ?3,
                files_total = ?4, files_downloaded = ?5, current_file = ?6,
                speed_bytes_per_second = ?7, eta_seconds = ?8, last_heartbeat_at = ?9
             WHERE task_id = ?10 AND state_version = ?11
               AND status IN ('resolving', 'downloading', 'verifying')",
            params![
                next_version,
                progress.bytes_total,
                progress.bytes_downloaded,
                progress.files_total,
                progress.files_downloaded,
                progress.current_file,
                progress.speed_bytes_per_second,
                progress.eta_seconds,
                progress.heartbeat_at,
                task_id.as_str(),
                progress.expected_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        Ok(next_version)
    }

    /// Replaces a model's normalized file manifest in one transaction.
    ///
    /// # Errors
    ///
    /// Returns an error for unsafe metadata or a database failure.
    pub fn replace_model_files(
        &mut self,
        model_id: &ModelId,
        files: &[NewModelFile],
    ) -> Result<(), RegistryError> {
        validate_model_files(files)?;
        let transaction = self.connection.transaction()?;
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [model_id.as_str()],
        )?;
        insert_model_files(&transaction, model_id, files)?;
        transaction.commit()?;
        Ok(())
    }

    /// Loads the immutable file manifest captured for one pull task.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is missing or its manifest is invalid.
    pub fn task_files(&self, task_id: &TaskId) -> Result<Vec<NewModelFile>, RegistryError> {
        let exists: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pull_tasks WHERE task_id = ?1)",
            [task_id.as_str()],
            |row| row.get(0),
        )?;
        if !exists {
            return Err(RegistryError::TaskNotFound(task_id.clone()));
        }
        let mut statement = self.connection.prepare(
            "SELECT relative_path, size_bytes, checksum_kind, checksum_value, source_etag
             FROM task_files WHERE task_id = ?1 ORDER BY relative_path",
        )?;
        let files = statement
            .query_map([task_id.as_str()], |row| {
                Ok(NewModelFile {
                    relative_path: row.get(0)?,
                    size_bytes: row.get(1)?,
                    checksum_kind: parse_column(row, 2, "checksum kind")?,
                    checksum_value: row.get(3)?,
                    source_etag: row.get(4)?,
                    verified: false,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if files.is_empty() {
            let pending_import: bool = self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM import_jobs WHERE task_id = ?1)",
                [task_id.as_str()],
                |row| row.get(0),
            )?;
            if pending_import {
                return Ok(files);
            }
        }
        validate_model_files(&files)?;
        Ok(files)
    }

    /// Returns every configured storage root so file journals can be recovered at startup.
    ///
    /// # Errors
    ///
    /// Returns an error when the Registry query fails.
    pub fn storage_roots(&self) -> Result<Vec<PathBuf>, RegistryError> {
        let mut statement = self
            .connection
            .prepare("SELECT DISTINCT storage_root FROM models ORDER BY storage_root")?;
        statement
            .query_map([], |row| row.get::<_, String>(0).map(PathBuf::from))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Atomically publishes a verified task manifest and marks its model and task completed.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid files, a stale task snapshot, or a database failure.
    pub fn complete_verified_task(
        &mut self,
        task: &TaskRecord,
        files: &[NewModelFile],
        completed_at: &str,
    ) -> Result<i64, RegistryError> {
        if task.status != TaskStatus::Verifying {
            return Err(RegistryError::InvalidData(
                "only a verifying task can be committed".to_owned(),
            ));
        }
        validate_model_files(files)?;
        if files.iter().any(|file| !file.verified) {
            return Err(RegistryError::InvalidData(
                "completed task files must be verified".to_owned(),
            ));
        }
        let file_count = i64::try_from(files.len())
            .map_err(|_| RegistryError::InvalidData("manifest count overflow".to_owned()))?;
        let size_bytes = files.iter().try_fold(0_i64, |total, file| {
            total
                .checked_add(file.size_bytes)
                .ok_or_else(|| RegistryError::InvalidData("manifest size overflow".to_owned()))
        })?;
        let source = task.current_source.ok_or_else(|| {
            RegistryError::InvalidData("verifying task has no current source".to_owned())
        })?;
        let next_version = task.state_version + 1;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = transaction.execute(
            "UPDATE pull_tasks SET status = 'completed', state_version = ?1,
                bytes_total = ?2, bytes_downloaded = ?2, files_total = ?3,
                files_downloaded = ?3, current_file = NULL, eta_seconds = NULL,
                last_heartbeat_at = ?4, finished_at = ?4, error_code = NULL,
                error_message = NULL
             WHERE task_id = ?5 AND model_id = ?6 AND status = 'verifying'
               AND state_version = ?7",
            params![
                next_version,
                size_bytes,
                file_count,
                completed_at,
                task.task_id.as_str(),
                task.model_id.as_str(),
                task.state_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task.task_id.clone()));
        }
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [task.model_id.as_str()],
        )?;
        insert_model_files(&transaction, &task.model_id, files)?;
        let changed = transaction.execute(
            "UPDATE models SET actual_source = ?1, resolved_revision = ?2, final_path = ?3,
                verification_status = 'verified', file_count = ?4, size_bytes = ?5,
                completed_at = ?6, updated_at = ?6, latest_task_id = ?7,
                removed_at = NULL
             WHERE model_id = ?8",
            params![
                source.to_string(),
                task.resolved_revision,
                task.final_path.to_string_lossy(),
                file_count,
                size_bytes,
                completed_at,
                task.task_id.as_str(),
                task.model_id.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::ModelNotFound(task.model_id.clone()));
        }
        let changed = transaction.execute(
            "UPDATE task_source_attempts SET status = 'succeeded', finished_at = ?1,
                error_code = NULL, error_message = NULL
             WHERE task_id = ?2 AND source = ?3 AND attempt_number = (
                SELECT max(attempt_number) FROM task_source_attempts WHERE task_id = ?2
             )",
            params![completed_at, task.task_id.as_str(), source.to_string()],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "current source attempt is missing".to_owned(),
            ));
        }
        insert_event(
            &transaction,
            &task.task_id,
            "status_changed",
            &serde_json::json!({
                "from": TaskStatus::Verifying,
                "to": TaskStatus::Completed,
                "state_version": next_version,
            }),
            completed_at,
        )?;
        transaction.commit()?;
        Ok(next_version)
    }

    /// Atomically commits a hashed local import and its complete content digest.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid digest, unsafe paths, stale task state, or a database
    /// failure.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub fn complete_import_task(
        &mut self,
        task: &TaskRecord,
        resolved_revision: &str,
        content_sha256: &str,
        storage_root: &Path,
        final_path: &Path,
        files: &[NewModelFile],
        completed_at: &str,
    ) -> Result<i64, RegistryError> {
        if task.status != TaskStatus::Verifying
            || task.current_source != Some(ModelSource::Local)
            || resolved_revision.len() != 40
            || !resolved_revision
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
            || content_sha256.len() != 64
            || !content_sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
            || !storage_root.is_absolute()
            || !final_path.is_absolute()
            || !is_strict_descendant(storage_root, final_path)
        {
            return Err(RegistryError::InvalidData(
                "completed local import metadata is invalid".to_owned(),
            ));
        }
        validate_model_files(files)?;
        if files.iter().any(|file| !file.verified) {
            return Err(RegistryError::InvalidData(
                "imported model files must be verified".to_owned(),
            ));
        }
        let (file_count, size_bytes) = manifest_totals(files)?;
        let final_path_text = path_to_utf8(final_path, "import final path")?;
        let storage_root_text = path_to_utf8(storage_root, "import storage path")?;
        let next_version = task.state_version + 1;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let job_exists: bool = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM import_jobs WHERE task_id = ?1)",
            [task.task_id.as_str()],
            |row| row.get(0),
        )?;
        if !job_exists {
            return Err(RegistryError::InvalidData(
                "local import job metadata is missing".to_owned(),
            ));
        }
        let changed = transaction.execute(
            "UPDATE pull_tasks SET status = 'completed', state_version = ?1,
                resolved_revision = ?2, final_path = ?3, bytes_total = ?4,
                bytes_downloaded = ?4, files_total = ?5, files_downloaded = ?5,
                current_file = NULL, speed_bytes_per_second = NULL, eta_seconds = NULL,
                last_heartbeat_at = ?6, finished_at = ?6, error_code = NULL,
                error_message = NULL
             WHERE task_id = ?7 AND model_id = ?8 AND status = 'verifying'
               AND state_version = ?9",
            params![
                next_version,
                resolved_revision,
                &final_path_text,
                size_bytes,
                file_count,
                completed_at,
                task.task_id.as_str(),
                task.model_id.as_str(),
                task.state_version,
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task.task_id.clone()));
        }
        transaction.execute(
            "DELETE FROM task_files WHERE task_id = ?1",
            [task.task_id.as_str()],
        )?;
        insert_task_files(&transaction, &task.task_id, files)?;
        transaction.execute(
            "DELETE FROM model_files WHERE model_id = ?1",
            [task.model_id.as_str()],
        )?;
        insert_model_files(&transaction, &task.model_id, files)?;
        let changed = transaction.execute(
            "UPDATE models SET resolved_revision = ?1, storage_root = ?2, final_path = ?3,
                verification_status = 'verified', file_count = ?4, size_bytes = ?5,
                latest_task_id = ?6, content_digest_kind = 'sha256', content_digest = ?7,
                completed_at = ?8, updated_at = ?8, removed_at = NULL
             WHERE model_id = ?9 AND actual_source = 'local'",
            params![
                resolved_revision,
                &storage_root_text,
                &final_path_text,
                file_count,
                size_bytes,
                task.task_id.as_str(),
                content_sha256,
                completed_at,
                task.model_id.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::ModelNotFound(task.model_id.clone()));
        }
        let changed = transaction.execute(
            "UPDATE task_source_attempts SET status = 'succeeded', finished_at = ?1,
                error_code = NULL, error_message = NULL
             WHERE task_id = ?2 AND attempt_number = 1 AND source = 'local'",
            params![completed_at, task.task_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::InvalidData(
                "local import source attempt is missing".to_owned(),
            ));
        }
        transaction.execute(
            "DELETE FROM import_jobs WHERE task_id = ?1",
            [task.task_id.as_str()],
        )?;
        insert_event(
            &transaction,
            &task.task_id,
            "import_completed",
            &serde_json::json!({
                "revision": resolved_revision,
                "content_digest_kind": "sha256",
                "content_digest": content_sha256,
            }),
            completed_at,
        )?;
        insert_event(
            &transaction,
            &task.task_id,
            "status_changed",
            &serde_json::json!({
                "from": TaskStatus::Verifying,
                "to": TaskStatus::Completed,
                "state_version": next_version,
            }),
            completed_at,
        )?;
        transaction.commit()?;
        Ok(next_version)
    }

    /// Switches an active task and its model placeholder to a resolved fallback source.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is not resolving, paths are unsafe, or the transaction
    /// cannot update the model, task, and manifest atomically.
    #[allow(clippy::too_many_arguments)]
    pub fn switch_task_source(
        &mut self,
        task_id: &TaskId,
        model_id: &ModelId,
        source: ModelSource,
        resolved_revision: &str,
        final_path: &Path,
        temp_path: &Path,
        files: &[NewModelFile],
        changed_at: &str,
    ) -> Result<(), RegistryError> {
        if !valid_path_component(resolved_revision)
            || !final_path.is_absolute()
            || !temp_path.is_absolute()
        {
            return Err(RegistryError::InvalidData(
                "fallback source paths and revision must be resolved".to_owned(),
            ));
        }
        validate_model_files(files)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (storage_root, verification_status): (String, VerificationStatus) = transaction
            .query_row(
                "SELECT storage_root, verification_status FROM models WHERE model_id = ?1",
                [model_id.as_str()],
                |row| Ok((row.get(0)?, parse_column(row, 1, "verification status")?)),
            )
            .optional()?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
        let storage_root = Path::new(&storage_root);
        if !is_strict_descendant(storage_root, final_path)
            || !is_strict_descendant(storage_root, temp_path)
        {
            return Err(RegistryError::InvalidData(
                "fallback paths must remain inside the storage root".to_owned(),
            ));
        }
        let changed = transaction.execute(
            "UPDATE pull_tasks SET current_source = ?1, temp_path = ?2,
                resolved_revision = ?3, final_path = ?4,
                bytes_total = NULL, bytes_downloaded = 0, files_total = NULL,
                files_downloaded = 0, current_file = NULL,
                speed_bytes_per_second = NULL, eta_seconds = NULL
             WHERE task_id = ?5 AND model_id = ?6 AND status = 'resolving'",
            params![
                source.to_string(),
                temp_path.to_string_lossy(),
                resolved_revision,
                final_path.to_string_lossy(),
                task_id.as_str(),
                model_id.as_str(),
            ],
        )?;
        if changed != 1 {
            return Err(RegistryError::StateConflict(task_id.clone()));
        }
        transaction.execute(
            "DELETE FROM task_files WHERE task_id = ?1",
            [task_id.as_str()],
        )?;
        insert_task_files(&transaction, task_id, files)?;
        if verification_status == VerificationStatus::Pending {
            transaction.execute(
                "UPDATE models SET actual_source = ?1, resolved_revision = ?2, final_path = ?3,
                    updated_at = ?4 WHERE model_id = ?5",
                params![
                    source.to_string(),
                    resolved_revision,
                    final_path.to_string_lossy(),
                    changed_at,
                    model_id.as_str(),
                ],
            )?;
            transaction.execute(
                "DELETE FROM model_files WHERE model_id = ?1",
                [model_id.as_str()],
            )?;
            insert_model_files(&transaction, model_id, files)?;
        }
        let attempt_number: i64 = transaction.query_row(
            "SELECT COALESCE(MAX(attempt_number), 0) + 1
             FROM task_source_attempts WHERE task_id = ?1",
            [task_id.as_str()],
            |row| row.get(0),
        )?;
        transaction.execute(
            "INSERT INTO task_source_attempts (
                task_id, attempt_number, source, status, fallback
             ) VALUES (?1, ?2, ?3, 'pending', 1)
             ON CONFLICT(task_id, attempt_number) DO UPDATE SET
                source = excluded.source, status = excluded.status,
                started_at = NULL, finished_at = NULL,
                error_code = NULL, error_message = NULL, fallback = 1",
            params![task_id.as_str(), attempt_number, source.to_string()],
        )?;
        insert_event(
            &transaction,
            task_id,
            "source_fallback",
            &serde_json::json!({
                "source": source,
                "resolved_revision": resolved_revision,
            }),
            changed_at,
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Inserts or updates one source attempt snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error when a constraint or database operation fails.
    pub fn update_source_attempt(
        &self,
        task_id: &TaskId,
        attempt: &SourceAttemptUpdate,
    ) -> Result<(), RegistryError> {
        self.connection.execute(
            "INSERT INTO task_source_attempts (
                task_id, attempt_number, source, status, started_at, finished_at,
                error_code, error_message, fallback
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(task_id, attempt_number) DO UPDATE SET
                source = excluded.source, status = excluded.status,
                started_at = excluded.started_at, finished_at = excluded.finished_at,
                error_code = excluded.error_code, error_message = excluded.error_message,
                fallback = excluded.fallback",
            params![
                task_id.as_str(),
                attempt.attempt_number,
                attempt.source.to_string(),
                attempt.status.to_string(),
                attempt.started_at,
                attempt.finished_at,
                attempt.error_code.map(ErrorCode::as_str),
                attempt.error_message,
                attempt.fallback,
            ],
        )?;
        Ok(())
    }

    /// Appends one durable task event and returns its sequence number.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty event type, invalid payload, or database failure.
    pub fn append_event(
        &self,
        task_id: &TaskId,
        event_type: &str,
        payload: &Value,
        created_at: &str,
    ) -> Result<i64, RegistryError> {
        if event_type.is_empty() {
            return Err(RegistryError::InvalidData(
                "event type cannot be empty".to_owned(),
            ));
        }
        insert_event(&self.connection, task_id, event_type, payload, created_at)?;
        Ok(self.connection.last_insert_rowid())
    }

    /// Marks a model manifest and snapshot as verified.
    ///
    /// # Errors
    ///
    /// Returns an error when the model does not exist or the database update fails.
    pub fn mark_model_verified(
        &self,
        model_id: &ModelId,
        file_count: i64,
        size_bytes: i64,
        completed_at: &str,
    ) -> Result<(), RegistryError> {
        let changed = self.connection.execute(
            "UPDATE models SET verification_status = 'verified', file_count = ?1,
                size_bytes = ?2, completed_at = ?3, updated_at = ?3
             WHERE model_id = ?4",
            params![file_count, size_bytes, completed_at, model_id.as_str()],
        )?;
        if changed == 0 {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        Ok(())
    }

    /// Lists models using the documented latest-task status filters.
    ///
    /// # Errors
    ///
    /// Returns an error when stored data is invalid or the query fails.
    pub fn list_models(&self, status: ModelListStatus) -> Result<Vec<ModelSummary>, RegistryError> {
        self.query_models(status, None)
    }

    /// Lists one bounded page of model summaries.
    ///
    /// # Errors
    ///
    /// Returns an error when pagination is invalid, stored data is invalid, or the query fails.
    pub fn list_models_page(
        &self,
        status: ModelListStatus,
        offset: u64,
        limit: u32,
    ) -> Result<Vec<ModelSummary>, RegistryError> {
        if limit == 0 {
            return Err(RegistryError::InvalidData(
                "model list page limit must be positive".to_owned(),
            ));
        }
        self.query_models(status, Some((offset, limit)))
    }

    fn query_models(
        &self,
        status: ModelListStatus,
        pagination: Option<(u64, u32)>,
    ) -> Result<Vec<ModelSummary>, RegistryError> {
        let (task_join, predicate, visibility) = match status {
            ModelListStatus::Completed => (
                "t.task_id = (
                    SELECT completed.task_id FROM pull_tasks completed
                    WHERE completed.model_id = m.model_id AND completed.status = 'completed'
                    ORDER BY completed.finished_at DESC, completed.created_at DESC,
                        completed.task_id DESC LIMIT 1
                 )",
                "m.verification_status = 'verified'",
                "m.removed_at IS NULL",
            ),
            ModelListStatus::Failed => (
                "t.task_id = m.latest_task_id",
                "t.status = 'failed'",
                "m.removed_at IS NULL",
            ),
            ModelListStatus::Active => (
                "t.task_id = m.latest_task_id",
                "t.status IN ('queued', 'resolving', 'downloading', 'verifying')",
                "1 = 1",
            ),
            ModelListStatus::All => (
                "t.task_id = m.latest_task_id",
                "1 = 1",
                "(m.removed_at IS NULL OR
                    t.status IN ('queued', 'resolving', 'downloading', 'verifying'))",
            ),
        };
        let mut sql = format!(
            "SELECT m.model_id, t.task_id,
                CASE WHEN m.actual_source = 'local' THEN m.repository
                     ELSE m.namespace || '/' || m.repository END,
                m.actual_source,
                CASE WHEN t.current_source = 'local'
                           AND t.status IN ('queued', 'resolving', 'verifying')
                     THEN 'calculating' ELSE m.resolved_revision END,
                t.status, t.bytes_total,
                t.bytes_downloaded, m.size_bytes, m.created_at, m.updated_at
             FROM models m
             JOIN pull_tasks t ON {task_join}
             WHERE ({visibility}) AND ({predicate})
             ORDER BY m.updated_at DESC, m.model_id"
        );
        if pagination.is_some() {
            sql.push_str(" LIMIT ?1 OFFSET ?2");
        }
        let mut statement = self.connection.prepare(&sql)?;
        let rows = if let Some((offset, limit)) = pagination {
            let offset = i64::try_from(offset).map_err(|_| {
                RegistryError::InvalidData("model list offset is too large".to_owned())
            })?;
            statement.query_map(params![i64::from(limit), offset], model_summary_from_row)?
        } else {
            statement.query_map([], model_summary_from_row)?
        };
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Returns the oldest queued task according to the FIFO index.
    ///
    /// # Errors
    ///
    /// Returns an error when stored data is invalid or the query fails.
    pub fn next_queued_task(&self) -> Result<Option<TaskRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT task_id, model_id, parent_task_id, staging_key, status, state_version,
                    current_source, requested_revision, requested_sources_json,
                    temp_path, resolved_revision, final_path,
                    bytes_total, bytes_downloaded, files_total,
                    files_downloaded, current_file, speed_bytes_per_second, eta_seconds,
                    error_code, error_message, created_at,
                    started_at, last_heartbeat_at, finished_at
                 FROM pull_tasks WHERE status = 'queued'
                 ORDER BY created_at, task_id LIMIT 1",
                [],
                task_record_from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Finds an existing model snapshot by its complete identity.
    ///
    /// # Errors
    ///
    /// Returns an error when stored data is invalid or the query fails.
    pub fn find_snapshot(
        &self,
        source: ModelSource,
        model_ref: &ModelRef,
        resolved_revision: &str,
        final_path: &Path,
    ) -> Result<Option<ModelRecord>, RegistryError> {
        self.connection
            .query_row(
                "SELECT model_id, namespace, repository, requested_revision,
                    resolved_revision, requested_sources_json, actual_source, storage_root,
                    final_path, verification_status, file_count, size_bytes, latest_task_id,
                    created_at, updated_at, completed_at, removed_at
                 FROM models
                 WHERE actual_source = ?1 AND namespace = ?2 AND repository = ?3
                   AND resolved_revision = ?4 AND final_path = ?5",
                params![
                    source.to_string(),
                    model_ref.namespace,
                    model_ref.repository,
                    resolved_revision,
                    final_path.to_string_lossy(),
                ],
                model_record_from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Hides a registered model while retaining its tasks, manifest, and filesystem path.
    ///
    /// The expected latest task identity and state version make confirmation race-safe. No
    /// filesystem operation is performed by this transaction.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is absent or already removed, its state changed after
    /// selection, an active task exists, or the transaction fails.
    pub fn remove_model_registration(
        &mut self,
        model_id: &ModelId,
        expected_latest_task_id: &TaskId,
        expected_state_version: i64,
        removed_at: &str,
    ) -> Result<ModelRecord, RegistryError> {
        if removed_at.is_empty() || expected_state_version < 0 {
            return Err(RegistryError::InvalidData(
                "model removal metadata is invalid".to_owned(),
            ));
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut model, latest_state_version) = transaction
            .query_row(
                "SELECT m.model_id, m.namespace, m.repository, m.requested_revision,
                    m.resolved_revision, m.requested_sources_json, m.actual_source,
                    m.storage_root, m.final_path, m.verification_status, m.file_count,
                    m.size_bytes, m.latest_task_id, m.created_at, m.updated_at,
                    m.completed_at, m.removed_at, latest.state_version
                 FROM models m
                 JOIN pull_tasks latest ON latest.task_id = m.latest_task_id
                 WHERE m.model_id = ?1",
                [model_id.as_str()],
                |row| Ok((model_record_from_row(row)?, row.get::<_, i64>(17)?)),
            )
            .optional()?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;
        if model.removed_at.is_some() {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        if model.latest_task_id != *expected_latest_task_id
            || latest_state_version != expected_state_version
        {
            return Err(RegistryError::StateConflict(model.latest_task_id));
        }
        let active_task = transaction
            .query_row(
                "SELECT task_id FROM pull_tasks
                 WHERE model_id = ?1
                   AND status IN ('queued', 'resolving', 'downloading', 'verifying')
                 ORDER BY created_at DESC, task_id DESC LIMIT 1",
                [model_id.as_str()],
                |row| parse_column(row, 0, "task ID"),
            )
            .optional()?;
        if let Some(task_id) = active_task {
            return Err(RegistryError::ModelActive(task_id));
        }
        let changed = transaction.execute(
            "UPDATE models SET removed_at = ?1
             WHERE model_id = ?2 AND removed_at IS NULL",
            params![removed_at, model_id.as_str()],
        )?;
        if changed != 1 {
            return Err(RegistryError::ModelNotFound(model_id.clone()));
        }
        transaction.commit()?;
        model.removed_at = Some(removed_at.to_owned());
        Ok(model)
    }

    /// Restores a previously removed model registration without changing model files.
    ///
    /// # Errors
    ///
    /// Returns an error when the update fails.
    pub fn restore_model_registration(
        &self,
        model_id: &ModelId,
        restored_at: &str,
    ) -> Result<bool, RegistryError> {
        if restored_at.is_empty() {
            return Err(RegistryError::InvalidData(
                "model restoration timestamp is empty".to_owned(),
            ));
        }
        let changed = self.connection.execute(
            "UPDATE models SET removed_at = NULL, updated_at = ?1
             WHERE model_id = ?2 AND removed_at IS NOT NULL",
            params![restored_at, model_id.as_str()],
        )?;
        Ok(changed == 1)
    }

    /// Requeues stale in-flight tasks after a daemon restart.
    ///
    /// This is the only operation allowed to move an active task back to `queued`.
    ///
    /// # Errors
    ///
    /// Returns an error when the recovery transaction fails or stored IDs are invalid.
    pub fn recover_stale_tasks(
        &mut self,
        heartbeat_cutoff: &str,
        recovered_at: &str,
    ) -> Result<usize, RegistryError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task_ids = {
            let mut statement = transaction.prepare(
                "SELECT task_id FROM pull_tasks
                 WHERE status IN ('resolving', 'downloading', 'verifying')
                   AND (last_heartbeat_at IS NULL OR last_heartbeat_at <= ?1)
                 ORDER BY created_at, task_id",
            )?;
            statement
                .query_map([heartbeat_cutoff], |row| parse_column(row, 0, "task ID"))?
                .collect::<Result<Vec<TaskId>, _>>()?
        };
        for task_id in &task_ids {
            transaction.execute(
                "UPDATE pull_tasks SET status = 'queued', state_version = state_version + 1,
                    error_code = NULL, error_message = NULL, finished_at = NULL,
                    last_heartbeat_at = NULL
                 WHERE task_id = ?1",
                [task_id.as_str()],
            )?;
            insert_event(
                &transaction,
                task_id,
                "task_recovered",
                &serde_json::json!({"status": "queued"}),
                recovered_at,
            )?;
        }
        transaction.commit()?;
        Ok(task_ids.len())
    }

    /// Loads a model with its task history and file manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when the model is missing, stored data is invalid, or the query fails.
    pub fn model_details(&self, model_id: &ModelId) -> Result<ModelDetails, RegistryError> {
        let model = self
            .connection
            .query_row(
                "SELECT model_id, namespace, repository, requested_revision,
                    resolved_revision, requested_sources_json, actual_source, storage_root,
                    final_path, verification_status, file_count, size_bytes, latest_task_id,
                    created_at, updated_at, completed_at, removed_at,
                    content_digest_kind, content_digest
                 FROM models WHERE model_id = ?1",
                [model_id.as_str()],
                |row| {
                    Ok((
                        model_record_from_row(row)?,
                        parse_optional_column(row, 17, "content digest kind")?,
                        row.get::<_, Option<String>>(18)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))?;

        let (model, content_digest_kind, content_digest) = model;

        let mut task_statement = self.connection.prepare(
            "SELECT task_id, model_id, parent_task_id, staging_key, status, state_version,
                current_source, requested_revision, requested_sources_json,
                temp_path, resolved_revision, final_path,
                bytes_total, bytes_downloaded, files_total,
                files_downloaded, current_file, speed_bytes_per_second, eta_seconds,
                error_code, error_message, created_at,
                started_at, last_heartbeat_at, finished_at
             FROM pull_tasks WHERE model_id = ?1 ORDER BY created_at DESC, task_id DESC",
        )?;
        let tasks = task_statement
            .query_map([model_id.as_str()], task_record_from_row)?
            .collect::<Result<Vec<_>, _>>()?;

        let mut file_statement = self.connection.prepare(
            "SELECT relative_path, size_bytes, checksum_kind, checksum_value, source_etag,
                verified FROM model_files WHERE model_id = ?1 ORDER BY relative_path",
        )?;
        let files = file_statement
            .query_map([model_id.as_str()], model_file_from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ModelDetails {
            model,
            content_digest_kind,
            content_digest,
            tasks,
            files,
        })
    }

    /// Lists local model snapshots matching a validated model selector.
    ///
    /// Results are ordered by descending model ID so pagination is not affected by task updates.
    ///
    /// # Errors
    ///
    /// Returns an error when pagination is invalid, stored data is invalid, or the query fails.
    pub fn model_candidates(
        &self,
        selector: &ModelSelector,
        offset: u64,
        limit: u32,
    ) -> Result<Vec<ModelCandidate>, RegistryError> {
        const SELECT: &str = "SELECT m.model_id,
                CASE WHEN m.actual_source = 'local' THEN m.repository
                     ELSE m.namespace || '/' || m.repository END,
                m.requested_revision,
                CASE WHEN latest.current_source = 'local'
                           AND latest.status IN ('queued', 'resolving', 'verifying')
                     THEN 'calculating' ELSE m.resolved_revision END,
                m.actual_source, m.final_path,
                m.verification_status, m.size_bytes, m.updated_at, m.latest_task_id,
                latest.status, latest.state_version
             FROM models m
             JOIN pull_tasks latest ON latest.task_id = m.latest_task_id";
        const ORDER: &str = " ORDER BY m.model_id DESC LIMIT ? OFFSET ?";

        if limit == 0 {
            return Err(RegistryError::InvalidData(
                "model candidate limit must be positive".to_owned(),
            ));
        }
        let offset = i64::try_from(offset).map_err(|_| {
            RegistryError::InvalidData("model candidate offset is too large".to_owned())
        })?;
        let limit = i64::from(limit);

        match selector {
            ModelSelector::Id(id) if id.is_exact() => {
                let sql = format!("{SELECT} WHERE {REGISTERED_MODEL} AND m.model_id = ?{ORDER}");
                let mut statement = self.connection.prepare(&sql)?;
                statement
                    .query_map(
                        params![id.as_str(), limit, offset],
                        model_candidate_from_row,
                    )?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(Into::into)
            }
            ModelSelector::Id(id) => {
                let sql = format!("{SELECT} WHERE {REGISTERED_MODEL} AND m.model_id GLOB ?{ORDER}");
                let pattern = format!("{}*", id.as_str());
                let mut statement = self.connection.prepare(&sql)?;
                statement
                    .query_map(params![pattern, limit, offset], model_candidate_from_row)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(Into::into)
            }
            ModelSelector::Ref(model_ref) => {
                let (sql, revision) = if let Some(revision) = &model_ref.revision {
                    (
                        format!(
                            "{SELECT} WHERE m.removed_at IS NULL
                             AND m.namespace = ? AND m.repository = ?
                             AND (m.requested_revision = ? OR m.resolved_revision = ?){ORDER}"
                        ),
                        Some(revision),
                    )
                } else {
                    (
                        format!(
                            "{SELECT} WHERE m.removed_at IS NULL
                             AND m.namespace = ? AND m.repository = ?{ORDER}"
                        ),
                        None,
                    )
                };
                let mut statement = self.connection.prepare(&sql)?;
                if let Some(revision) = revision {
                    statement
                        .query_map(
                            params![
                                model_ref.namespace,
                                model_ref.repository,
                                revision,
                                revision,
                                limit,
                                offset
                            ],
                            model_candidate_from_row,
                        )?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(Into::into)
                } else {
                    statement
                        .query_map(
                            params![model_ref.namespace, model_ref.repository, limit, offset],
                            model_candidate_from_row,
                        )?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(Into::into)
                }
            }
            ModelSelector::Local(name) => {
                let sql = format!(
                    "{SELECT} WHERE m.removed_at IS NULL
                     AND m.actual_source = 'local' AND m.repository = ?{ORDER}"
                );
                let mut statement = self.connection.prepare(&sql)?;
                statement
                    .query_map(params![name, limit, offset], model_candidate_from_row)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(Into::into)
            }
        }
    }

    /// Returns canonical task IDs matching an exact or shortened validated task ID.
    ///
    /// # Errors
    ///
    /// Returns an error when pagination is invalid, stored IDs are invalid, or the query fails.
    pub fn task_id_candidates(
        &self,
        selector: &TaskIdSelector,
        offset: u64,
        limit: u32,
    ) -> Result<Vec<TaskId>, RegistryError> {
        if limit == 0 {
            return Err(RegistryError::InvalidData(
                "task ID candidate limit must be positive".to_owned(),
            ));
        }
        let offset = i64::try_from(offset).map_err(|_| {
            RegistryError::InvalidData("task ID candidate offset is too large".to_owned())
        })?;
        let (sql, value) = if selector.is_exact() {
            (
                "SELECT task_id FROM pull_tasks
                 WHERE task_id = ?1 ORDER BY task_id LIMIT ?2 OFFSET ?3",
                selector.as_str().to_owned(),
            )
        } else {
            (
                "SELECT task_id FROM pull_tasks
                 WHERE task_id GLOB ?1 ORDER BY task_id LIMIT ?2 OFFSET ?3",
                format!("{}*", selector.as_str()),
            )
        };
        let mut statement = self.connection.prepare(sql)?;
        statement
            .query_map(params![value, i64::from(limit), offset], |row| {
                parse_column(row, 0, "task ID")
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Returns the shortest currently unique display form for each model ID.
    ///
    /// # Errors
    ///
    /// Returns an error when a requested model is missing or the query fails.
    pub fn display_model_ids(&self, model_ids: &[ModelId]) -> Result<Vec<String>, RegistryError> {
        let all_ids = self.all_id_strings("SELECT model_id FROM models ORDER BY model_id")?;
        model_ids
            .iter()
            .map(|model_id| {
                shortest_unique_display_id(&all_ids, model_id.as_str(), "mdl_")
                    .ok_or_else(|| RegistryError::ModelNotFound(model_id.clone()))
            })
            .collect()
    }

    /// Returns the shortest currently unique display form for each task ID.
    ///
    /// # Errors
    ///
    /// Returns an error when a requested task is missing or the query fails.
    pub fn display_task_ids(&self, task_ids: &[TaskId]) -> Result<Vec<String>, RegistryError> {
        let all_ids = self.all_id_strings("SELECT task_id FROM pull_tasks ORDER BY task_id")?;
        task_ids
            .iter()
            .map(|task_id| {
                shortest_unique_display_id(&all_ids, task_id.as_str(), task_id.prefix())
                    .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))
            })
            .collect()
    }

    fn all_id_strings(&self, sql: &str) -> Result<Vec<String>, RegistryError> {
        let mut statement = self.connection.prepare(sql)?;
        statement
            .query_map([], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Finds local models matching a repository and optional revision.
    ///
    /// # Errors
    ///
    /// Returns an error when stored IDs are invalid or the query fails.
    pub fn find_model_ids(&self, model_ref: &ModelRef) -> Result<Vec<ModelId>, RegistryError> {
        let mut sql = String::from(
            "SELECT model_id FROM models WHERE removed_at IS NULL
             AND namespace = ?1 AND repository = ?2",
        );
        if model_ref.revision.is_some() {
            sql.push_str(" AND (requested_revision = ?3 OR resolved_revision = ?3)");
        }
        sql.push_str(" ORDER BY updated_at DESC, model_id");
        let mut statement = self.connection.prepare(&sql)?;
        let mapper = |row: &rusqlite::Row<'_>| parse_column(row, 0, "model ID");
        let ids = if let Some(revision) = &model_ref.revision {
            statement.query_map(
                params![model_ref.namespace, model_ref.repository, revision],
                mapper,
            )?
        } else {
            statement.query_map(params![model_ref.namespace, model_ref.repository], mapper)?
        };
        ids.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Loads a task with its source attempts and durable event history.
    ///
    /// # Errors
    ///
    /// Returns an error when the task is missing, stored data is invalid, or the query fails.
    pub fn task_details(&self, task_id: &TaskId) -> Result<TaskDetails, RegistryError> {
        let task = self
            .connection
            .query_row(
                "SELECT task_id, model_id, parent_task_id, staging_key, status, state_version,
                    current_source, requested_revision, requested_sources_json,
                    temp_path, resolved_revision, final_path,
                    bytes_total, bytes_downloaded, files_total,
                    files_downloaded, current_file, speed_bytes_per_second, eta_seconds,
                    error_code, error_message, created_at,
                    started_at, last_heartbeat_at, finished_at
                 FROM pull_tasks WHERE task_id = ?1",
                [task_id.as_str()],
                task_record_from_row,
            )
            .optional()?
            .ok_or_else(|| RegistryError::TaskNotFound(task_id.clone()))?;

        let mut attempt_statement = self.connection.prepare(
            "SELECT attempt_number, source, status, started_at, finished_at, error_code,
                error_message, fallback FROM task_source_attempts
             WHERE task_id = ?1 ORDER BY attempt_number",
        )?;
        let source_attempts = attempt_statement
            .query_map([task_id.as_str()], source_attempt_from_row)?
            .collect::<Result<Vec<_>, _>>()?;

        let mut event_statement = self.connection.prepare(
            "SELECT event_seq, event_type, payload_json, created_at FROM task_events
             WHERE task_id = ?1 ORDER BY event_seq",
        )?;
        let events = event_statement
            .query_map([task_id.as_str()], task_event_from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(TaskDetails {
            task,
            source_attempts,
            events,
        })
    }
}

fn shortest_unique_display_id(all_ids: &[String], id: &str, prefix: &str) -> Option<String> {
    let index = all_ids
        .binary_search_by(|candidate| candidate.as_str().cmp(id))
        .ok()?;
    let previous = index.checked_sub(1).and_then(|index| all_ids.get(index));
    let next = all_ids.get(index + 1);
    let shared_length = previous
        .into_iter()
        .chain(next)
        .map(|candidate| common_prefix_length(candidate, id))
        .max()
        .unwrap_or(0);
    let minimum_length = prefix.len() + MIN_ID_SELECTOR_SUFFIX_LENGTH;
    let display_length = minimum_length
        .max(shared_length.saturating_add(1))
        .min(id.len());
    Some(id[..display_length].to_owned())
}

fn common_prefix_length(left: &str, right: &str) -> usize {
    left.bytes()
        .zip(right.bytes())
        .take_while(|(left, right)| left == right)
        .count()
}

#[cfg(test)]
mod display_id_tests {
    use super::shortest_unique_display_id;

    #[test]
    fn display_ids_start_at_twelve_and_extend_only_for_collisions() {
        let ids = vec![
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            "mdl_01ARZ3NDEKTSW4RRFFQ69G5FAV".to_owned(),
            "mdl_02ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
        ];

        assert_eq!(
            shortest_unique_display_id(&ids, &ids[0], "mdl_").unwrap(),
            "mdl_01ARZ3NDEKTSV"
        );
        assert_eq!(
            shortest_unique_display_id(&ids, &ids[1], "mdl_").unwrap(),
            "mdl_01ARZ3NDEKTSW"
        );
        assert_eq!(
            shortest_unique_display_id(&ids, &ids[2], "mdl_").unwrap(),
            "mdl_02ARZ3NDEKTS"
        );
    }

    #[test]
    fn display_ids_fall_back_to_full_length_when_required() {
        let ids = vec![
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAW".to_owned(),
        ];

        assert_eq!(
            shortest_unique_display_id(&ids, &ids[0], "pull_").unwrap(),
            ids[0]
        );
        assert_eq!(
            shortest_unique_display_id(&ids, &ids[1], "pull_").unwrap(),
            ids[1]
        );
    }
}

fn set_private_registry_permissions(path: &Path) -> Result<(), RegistryError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
            RegistryError::Permissions {
                path: path.to_path_buf(),
                source,
            }
        })?;
    }
    Ok(())
}

fn apply_migrations(
    connection: &mut Connection,
    migrations: &[(i64, &str)],
) -> Result<(), RegistryError> {
    let supported = migrations.last().map_or(0, |(version, _)| *version);
    if table_exists(connection, "schema_migrations")? {
        let found = connection.query_row(
            "SELECT coalesce(max(version), 0) FROM schema_migrations",
            [],
            |row| row.get(0),
        )?;
        if found > supported {
            return Err(RegistryError::SchemaTooNew { found, supported });
        }
    }
    for &(version, sql) in migrations {
        let already_applied = table_exists(connection, "schema_migrations")?
            && connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = ?1)",
                [version],
                |row| row.get(0),
            )?;
        if already_applied {
            continue;
        }
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| RegistryError::Migration { version, source })?;
        transaction
            .execute_batch(sql)
            .and_then(|()| {
                transaction.execute(
                    "INSERT INTO schema_migrations (version, applied_at)
                     VALUES (?1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))",
                    [version],
                )?;
                Ok(())
            })
            .and_then(|()| transaction.commit())
            .map_err(|source| RegistryError::Migration { version, source })?;
    }
    Ok(())
}

fn table_exists(connection: &Connection, table: &str) -> Result<bool, RegistryError> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
            [table],
            |row| row.get(0),
        )
        .map_err(Into::into)
}

fn validate_new_model_task(input: &NewModelTask) -> Result<(), RegistryError> {
    validate_requested_sources(&input.requested_sources, input.actual_source)?;
    if !input.storage_root.is_absolute() || !input.final_path.is_absolute() {
        return Err(RegistryError::InvalidData(
            "registry paths must be absolute".to_owned(),
        ));
    }
    if !is_strict_descendant(&input.storage_root, &input.final_path)
        || input
            .temp_path
            .as_ref()
            .is_some_and(|path| !is_strict_descendant(&input.storage_root, path))
    {
        return Err(RegistryError::InvalidData(
            "model paths must remain inside the storage root".to_owned(),
        ));
    }
    if !valid_path_component(&input.resolved_revision) || !valid_staging_key(&input.staging_key) {
        return Err(RegistryError::InvalidData(
            "resolved revision and staging key cannot be empty".to_owned(),
        ));
    }
    validate_model_files(&input.files)?;
    Ok(())
}

fn path_to_utf8(path: &Path, label: &'static str) -> Result<String, RegistryError> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| RegistryError::InvalidData(format!("{label} is not UTF-8")))
}

fn validate_imported_model(input: &NewImportedModel) -> Result<(), RegistryError> {
    if input.model_ref.namespace != "local"
        || input.model_ref.repository.is_empty()
        || !input.storage_root.is_absolute()
        || !input.final_path.is_absolute()
        || !is_strict_descendant(&input.storage_root, &input.final_path)
        || !valid_path_component(&input.resolved_revision)
    {
        return Err(RegistryError::InvalidData(
            "local import name, revision, or paths are invalid".to_owned(),
        ));
    }
    validate_model_files(&input.files)?;
    if input.files.iter().any(|file| !file.verified) {
        return Err(RegistryError::InvalidData(
            "imported model files must be verified".to_owned(),
        ));
    }
    Ok(())
}

fn manifest_totals(files: &[NewModelFile]) -> Result<(i64, i64), RegistryError> {
    let file_count = i64::try_from(files.len())
        .map_err(|_| RegistryError::InvalidData("manifest count overflow".to_owned()))?;
    let size_bytes = files.iter().try_fold(0_i64, |total, file| {
        total
            .checked_add(file.size_bytes)
            .ok_or_else(|| RegistryError::InvalidData("manifest size overflow".to_owned()))
    })?;
    Ok((file_count, size_bytes))
}

fn validate_requested_sources(
    requested_sources: &[ModelSource],
    current_source: ModelSource,
) -> Result<(), RegistryError> {
    let unique_sources = requested_sources
        .iter()
        .copied()
        .collect::<std::collections::HashSet<_>>();
    if requested_sources.is_empty()
        || unique_sources.len() != requested_sources.len()
        || !unique_sources.contains(&current_source)
    {
        return Err(RegistryError::InvalidData(
            "requested sources must be non-empty, unique, and contain the current source"
                .to_owned(),
        ));
    }
    Ok(())
}

fn valid_staging_key(value: &str) -> bool {
    let path = Path::new(value);
    value.starts_with("stg_")
        && value.len() > 4
        && matches!(
            path.components().collect::<Vec<_>>().as_slice(),
            [std::path::Component::Normal(_)]
        )
}

fn valid_path_component(value: &str) -> bool {
    matches!(
        Path::new(value).components().collect::<Vec<_>>().as_slice(),
        [std::path::Component::Normal(component)] if *component == std::ffi::OsStr::new(value)
    )
}

fn is_strict_descendant(root: &Path, path: &Path) -> bool {
    if !root.is_absolute() || !path.is_absolute() {
        return false;
    }
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let components = relative.components().collect::<Vec<_>>();
    !components.is_empty()
        && components
            .iter()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
}

fn validate_model_files(files: &[NewModelFile]) -> Result<(), RegistryError> {
    if files.is_empty() {
        return Err(RegistryError::InvalidData(
            "model file manifest cannot be empty".to_owned(),
        ));
    }
    let mut paths = std::collections::HashSet::with_capacity(files.len());
    for file in files {
        validate_model_file(file)?;
        if !paths.insert(&file.relative_path) {
            return Err(RegistryError::InvalidData(format!(
                "duplicate model file path: {}",
                file.relative_path
            )));
        }
    }
    Ok(())
}

fn validate_model_file(file: &NewModelFile) -> Result<(), RegistryError> {
    let path = Path::new(&file.relative_path);
    let mut normalized = PathBuf::new();
    let valid_components = path.components().all(|component| {
        if let std::path::Component::Normal(value) = component {
            normalized.push(value);
            true
        } else {
            false
        }
    });
    if file.relative_path.is_empty()
        || path.is_absolute()
        || !valid_components
        || normalized.to_string_lossy() != file.relative_path
    {
        return Err(RegistryError::InvalidData(format!(
            "unsafe model file path: {}",
            file.relative_path
        )));
    }
    if file.size_bytes < 0
        || (file.checksum_kind == ChecksumKind::None && file.checksum_value.is_some())
        || (file.checksum_kind != ChecksumKind::None && file.checksum_value.is_none())
    {
        return Err(RegistryError::InvalidData(format!(
            "invalid model file metadata: {}",
            file.relative_path
        )));
    }
    Ok(())
}

fn insert_model_files(
    connection: &Connection,
    model_id: &ModelId,
    files: &[NewModelFile],
) -> Result<(), rusqlite::Error> {
    for file in files {
        connection.execute(
            "INSERT INTO model_files (
                model_id, relative_path, size_bytes, checksum_kind, checksum_value,
                source_etag, verified
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                model_id.as_str(),
                file.relative_path,
                file.size_bytes,
                file.checksum_kind.to_string(),
                file.checksum_value,
                file.source_etag,
                file.verified,
            ],
        )?;
    }
    Ok(())
}

fn insert_completed_import_task(
    connection: &Connection,
    input: &NewImportedModel,
    requested_sources: &str,
    file_count: i64,
    size_bytes: i64,
) -> Result<(), rusqlite::Error> {
    connection.execute(
        "INSERT INTO pull_tasks (
            task_id, model_id, staging_key, status, state_version, current_source,
            requested_revision, requested_sources_json, resolved_revision, final_path,
            bytes_total, bytes_downloaded, files_total, files_downloaded,
            created_at, started_at, last_heartbeat_at, finished_at
         ) VALUES (?1, ?2, ?3, 'completed', 1, 'local', ?4, ?5, ?6, ?7,
            ?8, ?8, ?9, ?9, ?10, ?10, ?10, ?10)",
        params![
            input.task_id.as_str(),
            input.model_id.as_str(),
            format!("import_{}", input.task_id.as_str()),
            input.model_ref.revision,
            requested_sources,
            input.resolved_revision,
            input.final_path.to_string_lossy(),
            size_bytes,
            file_count,
            input.created_at,
        ],
    )?;
    connection.execute(
        "INSERT INTO task_source_attempts (
            task_id, attempt_number, source, status, started_at, finished_at, fallback
         ) VALUES (?1, 1, 'local', 'succeeded', ?2, ?2, 0)",
        params![input.task_id.as_str(), input.created_at],
    )?;
    Ok(())
}

fn insert_import_events(
    connection: &Connection,
    task_id: &TaskId,
    created_at: &str,
) -> Result<(), rusqlite::Error> {
    insert_event(
        connection,
        task_id,
        "task_created",
        &serde_json::json!({"status": "completed", "kind": "import"}),
        created_at,
    )?;
    insert_event(
        connection,
        task_id,
        "import_completed",
        &serde_json::json!({"status": "completed"}),
        created_at,
    )
}

fn insert_task_files(
    connection: &Connection,
    task_id: &TaskId,
    files: &[NewModelFile],
) -> Result<(), rusqlite::Error> {
    for file in files {
        connection.execute(
            "INSERT INTO task_files (
                task_id, relative_path, size_bytes, checksum_kind, checksum_value, source_etag
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                task_id.as_str(),
                file.relative_path,
                file.size_bytes,
                file.checksum_kind.to_string(),
                file.checksum_value,
                file.source_etag,
            ],
        )?;
    }
    Ok(())
}

fn populate_task_files(connection: &Connection, input: &NewTask) -> Result<(), RegistryError> {
    if let Some(files) = &input.files {
        insert_task_files(connection, &input.task_id, files)?;
        return Ok(());
    }
    let changed = if let Some(parent_task_id) = &input.parent_task_id {
        connection.execute(
            "INSERT INTO task_files (
                task_id, relative_path, size_bytes, checksum_kind,
                checksum_value, source_etag
             ) SELECT ?1, relative_path, size_bytes, checksum_kind,
                checksum_value, source_etag
             FROM task_files WHERE task_id = ?2",
            params![input.task_id.as_str(), parent_task_id.as_str()],
        )?
    } else {
        connection.execute(
            "INSERT INTO task_files (
                task_id, relative_path, size_bytes, checksum_kind,
                checksum_value, source_etag
             ) SELECT ?1, relative_path, size_bytes, checksum_kind,
                checksum_value, source_etag
             FROM model_files WHERE model_id = ?2",
            params![input.task_id.as_str(), input.model_id.as_str()],
        )?
    };
    if changed == 0 {
        return Err(RegistryError::InvalidData(
            "cannot create a task without a file manifest".to_owned(),
        ));
    }
    Ok(())
}

fn insert_event(
    connection: &Connection,
    task_id: &TaskId,
    event_type: &str,
    payload: &Value,
    created_at: &str,
) -> Result<(), rusqlite::Error> {
    connection.execute(
        "INSERT INTO task_events (task_id, event_type, payload_json, created_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![
            task_id.as_str(),
            event_type,
            payload.to_string(),
            created_at
        ],
    )?;
    Ok(())
}

fn model_summary_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ModelSummary> {
    Ok(ModelSummary {
        model_id: parse_column(row, 0, "model ID")?,
        task_id: parse_column(row, 1, "task ID")?,
        model_ref: row.get(2)?,
        source: parse_column(row, 3, "model source")?,
        revision: row.get(4)?,
        status: parse_column(row, 5, "task status")?,
        bytes_total: row.get(6)?,
        bytes_downloaded: row.get(7)?,
        size_bytes: row.get(8)?,
        created_at: row.get(9)?,
        updated_at: row.get(10)?,
    })
}

fn model_candidate_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ModelCandidate> {
    Ok(ModelCandidate {
        model_id: parse_column(row, 0, "model ID")?,
        model_ref: row.get(1)?,
        requested_revision: row.get(2)?,
        resolved_revision: row.get(3)?,
        source: parse_column(row, 4, "model source")?,
        final_path: PathBuf::from(row.get::<_, String>(5)?),
        verification_status: parse_column(row, 6, "verification status")?,
        size_bytes: row.get(7)?,
        updated_at: row.get(8)?,
        latest_task_id: parse_column(row, 9, "task ID")?,
        latest_task_status: parse_column(row, 10, "task status")?,
        latest_task_state_version: row.get(11)?,
    })
}

fn model_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ModelRecord> {
    let sources_json: String = row.get(5)?;
    let requested_sources = serde_json::from_str(&sources_json)
        .map_err(|error| conversion_error(5, "requested sources", error))?;
    Ok(ModelRecord {
        model_id: parse_column(row, 0, "model ID")?,
        namespace: row.get(1)?,
        repository: row.get(2)?,
        requested_revision: row.get(3)?,
        resolved_revision: row.get(4)?,
        requested_sources,
        actual_source: parse_column(row, 6, "model source")?,
        storage_root: PathBuf::from(row.get::<_, String>(7)?),
        final_path: PathBuf::from(row.get::<_, String>(8)?),
        verification_status: parse_column(row, 9, "verification status")?,
        file_count: row.get(10)?,
        size_bytes: row.get(11)?,
        latest_task_id: parse_column(row, 12, "task ID")?,
        created_at: row.get(13)?,
        updated_at: row.get(14)?,
        completed_at: row.get(15)?,
        removed_at: row.get(16)?,
    })
}

fn task_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    let sources_json: String = row.get(8)?;
    let requested_sources: Vec<ModelSource> = serde_json::from_str(&sources_json)
        .map_err(|error| conversion_error(8, "requested sources", error))?;
    let current_source = parse_optional_column(row, 6, "model source")?;
    let unique_sources = requested_sources
        .iter()
        .copied()
        .collect::<std::collections::HashSet<_>>();
    if requested_sources.is_empty()
        || unique_sources.len() != requested_sources.len()
        || current_source.is_some_and(|source| !unique_sources.contains(&source))
    {
        return Err(conversion_error(
            8,
            "requested sources",
            RegistryError::InvalidData(
                "task requested sources are empty, duplicated, or omit the current source"
                    .to_owned(),
            ),
        ));
    }
    Ok(TaskRecord {
        task_id: parse_column(row, 0, "task ID")?,
        model_id: parse_column(row, 1, "model ID")?,
        parent_task_id: parse_optional_column(row, 2, "task ID")?,
        staging_key: row.get(3)?,
        status: parse_column(row, 4, "task status")?,
        state_version: row.get(5)?,
        current_source,
        requested_revision: row.get(7)?,
        requested_sources,
        temp_path: row.get::<_, Option<String>>(9)?.map(PathBuf::from),
        resolved_revision: row.get(10)?,
        final_path: PathBuf::from(row.get::<_, String>(11)?),
        bytes_total: row.get(12)?,
        bytes_downloaded: row.get(13)?,
        files_total: row.get(14)?,
        files_downloaded: row.get(15)?,
        current_file: row.get(16)?,
        speed_bytes_per_second: row.get(17)?,
        eta_seconds: row.get(18)?,
        error_code: row.get(19)?,
        error_message: row.get(20)?,
        created_at: row.get(21)?,
        started_at: row.get(22)?,
        last_heartbeat_at: row.get(23)?,
        finished_at: row.get(24)?,
    })
}

fn model_file_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ModelFileRecord> {
    Ok(ModelFileRecord {
        relative_path: row.get(0)?,
        size_bytes: row.get(1)?,
        checksum_kind: parse_column(row, 2, "checksum kind")?,
        checksum_value: row.get(3)?,
        source_etag: row.get(4)?,
        verified: row.get(5)?,
    })
}

fn source_attempt_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SourceAttemptRecord> {
    Ok(SourceAttemptRecord {
        attempt_number: row.get(0)?,
        source: parse_column(row, 1, "model source")?,
        status: parse_column(row, 2, "source attempt status")?,
        started_at: row.get(3)?,
        finished_at: row.get(4)?,
        error_code: row.get(5)?,
        error_message: row.get(6)?,
        fallback: row.get(7)?,
    })
}

fn task_event_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskEventRecord> {
    let payload_json: String = row.get(2)?;
    let payload = serde_json::from_str(&payload_json)
        .map_err(|error| conversion_error(2, "event payload", error))?;
    Ok(TaskEventRecord {
        event_seq: row.get(0)?,
        event_type: row.get(1)?,
        payload,
        created_at: row.get(3)?,
    })
}

fn parse_column<T>(row: &rusqlite::Row<'_>, index: usize, kind: &'static str) -> rusqlite::Result<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    let value: String = row.get(index)?;
    value
        .parse()
        .map_err(|error| conversion_error(index, kind, error))
}

fn parse_optional_column<T>(
    row: &rusqlite::Row<'_>,
    index: usize,
    kind: &'static str,
) -> rusqlite::Result<Option<T>>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    row.get::<_, Option<String>>(index)?
        .map(|value| {
            value
                .parse()
                .map_err(|error| conversion_error(index, kind, error))
        })
        .transpose()
}

fn conversion_error(
    index: usize,
    kind: &'static str,
    error: impl std::error::Error + Send + Sync + 'static,
) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        index,
        rusqlite::types::Type::Text,
        format!("invalid {kind}: {error}").into(),
    )
}

#[cfg(test)]
mod tests {
    use std::thread;

    use tempfile::TempDir;

    use super::*;

    const NOW: &str = "2026-08-06T10:00:00.000Z";
    const MODEL_ID: &str = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TASK_ID: &str = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAV";

    fn fixture() -> (TempDir, Registry, ModelId, TaskId) {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let model_id: ModelId = MODEL_ID.parse().unwrap();
        let task_id: TaskId = TASK_ID.parse().unwrap();
        registry
            .create_model_with_task(&NewModelTask {
                model_id: model_id.clone(),
                task_id: task_id.clone(),
                model_ref: "Qwen/Qwen3.6-27B@main".parse().unwrap(),
                resolved_revision: "a1b2c3d4".to_owned(),
                requested_sources: vec![ModelSource::Modelscope, ModelSource::Huggingface],
                actual_source: ModelSource::Modelscope,
                storage_root: PathBuf::from("/models"),
                final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
                staging_key: "stg_fixture".to_owned(),
                temp_path: Some(PathBuf::from("/models/.modelship-staging/stg_fixture")),
                files: vec![NewModelFile {
                    relative_path: "weights.bin".to_owned(),
                    size_bytes: 4,
                    checksum_kind: ChecksumKind::None,
                    checksum_value: None,
                    source_etag: None,
                    verified: false,
                }],
                created_at: NOW.to_owned(),
            })
            .unwrap();
        (directory, registry, model_id, task_id)
    }

    fn transition(
        registry: &mut Registry,
        task_id: &TaskId,
        expected_status: TaskStatus,
        expected_version: i64,
        next_status: TaskStatus,
        changed_at: &str,
    ) -> i64 {
        registry
            .transition_task(
                task_id,
                &TaskTransition {
                    expected_status,
                    expected_version,
                    next_status,
                    changed_at: changed_at.to_owned(),
                    error_code: None,
                    error_message: None,
                },
            )
            .unwrap()
    }

    fn move_to_verifying(registry: &mut Registry, task_id: &TaskId) -> TaskRecord {
        let mut version = 0;
        for (status, next) in [
            (TaskStatus::Queued, TaskStatus::Resolving),
            (TaskStatus::Resolving, TaskStatus::Downloading),
            (TaskStatus::Downloading, TaskStatus::Verifying),
        ] {
            version = transition(
                registry,
                task_id,
                status,
                version,
                next,
                "2026-08-06T10:00:01.000Z",
            );
        }
        registry.task_details(task_id).unwrap().task
    }

    fn verified_fixture_file() -> NewModelFile {
        NewModelFile {
            relative_path: "weights.bin".to_owned(),
            size_bytes: 4,
            checksum_kind: ChecksumKind::None,
            checksum_value: None,
            source_etag: Some("etag-1".to_owned()),
            verified: true,
        }
    }

    fn create_second_model(
        registry: &mut Registry,
        model_id: &str,
        task_id: &str,
        created_at: &str,
    ) -> (ModelId, TaskId) {
        let model_id: ModelId = model_id.parse().unwrap();
        let task_id: TaskId = task_id.parse().unwrap();
        registry
            .create_model_with_task(&NewModelTask {
                model_id: model_id.clone(),
                task_id: task_id.clone(),
                model_ref: "BAAI/bge-small-en-v1.5@main".parse().unwrap(),
                resolved_revision: "e5f6a7b8".to_owned(),
                requested_sources: vec![ModelSource::Huggingface],
                actual_source: ModelSource::Huggingface,
                storage_root: PathBuf::from("/models"),
                final_path: PathBuf::from("/models/huggingface/BAAI/bge-small-en-v1.5/e5f6a7b8"),
                staging_key: format!("stg_{task_id}"),
                temp_path: Some(PathBuf::from(format!(
                    "/models/.modelship-staging/{task_id}"
                ))),
                files: vec![NewModelFile {
                    relative_path: "config.json".to_owned(),
                    size_bytes: 2,
                    checksum_kind: ChecksumKind::None,
                    checksum_value: None,
                    source_etag: None,
                    verified: false,
                }],
                created_at: created_at.to_owned(),
            })
            .unwrap();
        (model_id, task_id)
    }

    #[allow(clippy::too_many_arguments)]
    fn create_model_snapshot(
        registry: &mut Registry,
        model_id: &str,
        task_id: &str,
        model_ref: &str,
        resolved_revision: &str,
        source: ModelSource,
        storage_root: &str,
        final_path: &str,
        created_at: &str,
    ) -> (ModelId, TaskId) {
        let model_id: ModelId = model_id.parse().unwrap();
        let task_id: TaskId = task_id.parse().unwrap();
        registry
            .create_model_with_task(&NewModelTask {
                model_id: model_id.clone(),
                task_id: task_id.clone(),
                model_ref: model_ref.parse().unwrap(),
                resolved_revision: resolved_revision.to_owned(),
                requested_sources: vec![source],
                actual_source: source,
                storage_root: PathBuf::from(storage_root),
                final_path: PathBuf::from(final_path),
                staging_key: format!("stg_{task_id}"),
                temp_path: Some(PathBuf::from(format!(
                    "{storage_root}/.modelship-staging/{task_id}"
                ))),
                files: vec![NewModelFile {
                    relative_path: "config.json".to_owned(),
                    size_bytes: 2,
                    checksum_kind: ChecksumKind::None,
                    checksum_value: None,
                    source_etag: None,
                    verified: false,
                }],
                created_at: created_at.to_owned(),
            })
            .unwrap();
        (model_id, task_id)
    }

    #[test]
    fn registry_display_ids_are_unique_across_all_models_and_tasks() {
        let (_directory, mut registry, first_model_id, first_task_id) = fixture();
        let (second_model_id, second_task_id) = create_second_model(
            &mut registry,
            "mdl_01ARZ3NDEKTSW4RRFFQ69G5FAV",
            "pull_01ARZ3NDEKTSW4RRFFQ69G5FAV",
            "2026-08-06T10:00:01.000Z",
        );

        assert_eq!(
            registry
                .display_model_ids(&[first_model_id, second_model_id])
                .unwrap(),
            ["mdl_01ARZ3NDEKTSV", "mdl_01ARZ3NDEKTSW"]
        );
        assert_eq!(
            registry
                .display_task_ids(&[first_task_id, second_task_id])
                .unwrap(),
            ["pull_01ARZ3NDEKTSV", "pull_01ARZ3NDEKTSW"]
        );
    }

    #[test]
    fn local_import_creates_completed_task_and_can_be_replaced() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let model_id: ModelId = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();
        let first_task: TaskId = "imp_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();
        let mut input = NewImportedModel {
            model_id: model_id.clone(),
            task_id: first_task.clone(),
            model_ref: "local/Qwen3.6-27B@v1".parse().unwrap(),
            resolved_revision: format!("sha256-{}", "a".repeat(64)),
            storage_root: PathBuf::from("/imports"),
            final_path: PathBuf::from("/imports/Qwen3.6-27B"),
            files: vec![NewModelFile {
                relative_path: "weights.bin".to_owned(),
                size_bytes: 4,
                checksum_kind: ChecksumKind::Sha256,
                checksum_value: Some("a".repeat(64)),
                source_etag: None,
                verified: true,
            }],
            created_at: NOW.to_owned(),
        };
        registry.create_imported_model(&input).unwrap();
        let details = registry.model_details(&model_id).unwrap();
        assert_eq!(details.model.actual_source, ModelSource::Local);
        assert_eq!(details.model.latest_task_id, first_task);
        assert_eq!(details.tasks[0].status, TaskStatus::Completed);
        assert_eq!(
            registry.list_models(ModelListStatus::Completed).unwrap()[0].model_ref,
            "Qwen3.6-27B"
        );

        input.task_id = "imp_01ARZ3NDEKTSV4RRFFQ69G5FAX".parse().unwrap();
        input.resolved_revision = format!("sha256-{}", "b".repeat(64));
        input.created_at = "2026-08-06T10:00:01.000Z".to_owned();
        registry.replace_imported_model(&model_id, &input).unwrap();
        let details = registry.model_details(&model_id).unwrap();
        assert_eq!(details.model.resolved_revision, input.resolved_revision);
        assert_eq!(details.model.latest_task_id, input.task_id);
        assert_eq!(details.tasks.len(), 2);
    }

    #[test]
    fn async_local_import_persists_job_progress_and_content_digest() {
        let directory = TempDir::new().unwrap();
        let mut registry = Registry::open(&directory.path().join("models.db")).unwrap();
        let storage_root = directory.path().join("storage");
        let source_path = directory.path().join("Qwen3-32B");
        let model_id: ModelId = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAY".parse().unwrap();
        let task_id: TaskId = "imp_01ARZ3NDEKTSV4RRFFQ69G5FAY".parse().unwrap();
        let pending_path = storage_root
            .join("local/Qwen3-32B")
            .join(format!("pending-{}", task_id.as_str()));
        registry
            .create_import_task(&NewImportTask {
                model_id: model_id.clone(),
                existing_model_id: None,
                task_id: task_id.clone(),
                model_ref: "local/Qwen3-32B".parse().unwrap(),
                source_path: source_path.clone(),
                copy_mode: true,
                force_replace: false,
                storage_root: storage_root.clone(),
                provisional_final_path: pending_path,
                created_at: NOW.to_owned(),
            })
            .unwrap();

        let job = registry.import_job(&task_id).unwrap().unwrap();
        assert_eq!(job.source_path, source_path);
        assert_eq!(job.storage_root, storage_root);
        assert!(job.copy_mode);
        assert!(registry.task_files(&task_id).unwrap().is_empty());
        assert_eq!(
            registry.list_models(ModelListStatus::Active).unwrap()[0].revision,
            "calculating"
        );

        transition(
            &mut registry,
            &task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:01.000Z",
        );
        transition(
            &mut registry,
            &task_id,
            TaskStatus::Resolving,
            1,
            TaskStatus::Verifying,
            "2026-08-06T10:00:02.000Z",
        );
        let task = registry.task_details(&task_id).unwrap().task;
        let revision = "a".repeat(40);
        let digest = format!("{}{}", revision, "b".repeat(24));
        let final_path = storage_root.join("local/Qwen3-32B").join(&revision);
        registry
            .complete_import_task(
                &task,
                &revision,
                &digest,
                &storage_root,
                &final_path,
                &[NewModelFile {
                    relative_path: "model.safetensors".to_owned(),
                    size_bytes: 4,
                    checksum_kind: ChecksumKind::Sha256,
                    checksum_value: Some("c".repeat(64)),
                    source_etag: None,
                    verified: true,
                }],
                "2026-08-06T10:00:03.000Z",
            )
            .unwrap();

        let details = registry.model_details(&model_id).unwrap();
        assert_eq!(details.model.resolved_revision, revision);
        assert_eq!(details.content_digest_kind, Some(ChecksumKind::Sha256));
        assert_eq!(details.content_digest.as_deref(), Some(digest.as_str()));
        assert_eq!(details.tasks[0].status, TaskStatus::Completed);
        assert!(registry.import_job(&task_id).unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn local_import_rejects_non_utf8_identity_path_without_writes() {
        use std::os::unix::ffi::OsStringExt;

        let directory = TempDir::new().unwrap();
        let db_path = directory.path().join("models.db");
        let mut registry = Registry::open(&db_path).unwrap();
        let model_ref: ModelRef = "local/example".parse().unwrap();
        let invalid = PathBuf::from(std::ffi::OsString::from_vec(
            b"/imports/invalid-\xff".to_vec(),
        ));
        let error = registry
            .find_local_import(&model_ref, &invalid)
            .unwrap_err();
        assert!(matches!(error, RegistryError::InvalidData(message) if message.contains("UTF-8")));
        assert!(
            registry
                .create_import_task(&NewImportTask {
                    model_id: "mdl_01ARZ3NDEKTSV4RRFFQ69G5FB0".parse().unwrap(),
                    existing_model_id: None,
                    task_id: "imp_01ARZ3NDEKTSV4RRFFQ69G5FB0".parse().unwrap(),
                    model_ref,
                    source_path: invalid.clone(),
                    copy_mode: false,
                    force_replace: false,
                    storage_root: PathBuf::from("/imports"),
                    provisional_final_path: PathBuf::from("/imports/example/pending"),
                    created_at: NOW.to_owned(),
                })
                .is_err()
        );
        assert!(
            registry
                .task_details(&"imp_01ARZ3NDEKTSV4RRFFQ69G5FB0".parse().unwrap())
                .is_err()
        );
    }

    #[test]
    fn migration_is_idempotent_on_latest_database() {
        let (directory, registry, _, _) = fixture();
        drop(registry);
        let reopened = Registry::open(&directory.path().join("models.db")).unwrap();
        let versions: i64 = reopened
            .connection
            .query_row("SELECT count(*) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(versions, 7);
    }

    #[cfg(unix)]
    #[test]
    fn opening_registry_repairs_private_file_permissions() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = TempDir::new().unwrap();
        let path = directory.path().join("models.db");
        drop(Registry::open(&path).unwrap());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();

        drop(Registry::open(&path).unwrap());

        let mode = fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn migration_from_version_one_adds_progress_metrics() {
        let mut connection = Connection::open_in_memory().unwrap();
        apply_migrations(&mut connection, &MIGRATIONS[..1]).unwrap();
        assert!(
            connection
                .prepare("SELECT speed_bytes_per_second FROM pull_tasks")
                .is_err()
        );

        apply_migrations(&mut connection, MIGRATIONS).unwrap();
        connection
            .prepare("SELECT speed_bytes_per_second, eta_seconds FROM pull_tasks")
            .unwrap();
        let version: i64 = connection
            .query_row("SELECT max(version) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(version, 7);
    }

    #[test]
    fn model_removal_hides_registration_but_preserves_history_and_manifest() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let task = move_to_verifying(&mut registry, &task_id);
        registry
            .complete_verified_task(
                &task,
                &[verified_fixture_file()],
                "2026-08-06T10:00:04.000Z",
            )
            .unwrap();

        let removed = registry
            .remove_model_registration(&model_id, &task_id, 4, "2026-08-06T10:00:05.000Z")
            .unwrap();

        assert_eq!(
            removed.removed_at.as_deref(),
            Some("2026-08-06T10:00:05.000Z")
        );
        assert!(
            registry
                .list_models(ModelListStatus::All)
                .unwrap()
                .is_empty()
        );
        assert!(
            registry
                .model_candidates(&model_id.as_str().parse().unwrap(), 0, 10)
                .unwrap()
                .is_empty()
        );
        assert!(
            registry
                .find_model_ids(&"Qwen/Qwen3.6-27B@main".parse().unwrap())
                .unwrap()
                .is_empty()
        );
        let details = registry.model_details(&model_id).unwrap();
        assert_eq!(details.tasks.len(), 1);
        assert_eq!(details.files.len(), 1);
        assert_eq!(
            registry.task_details(&task_id).unwrap().task.model_id,
            model_id
        );

        assert!(
            registry
                .restore_model_registration(&model_id, "2026-08-06T10:00:06.000Z")
                .unwrap()
        );
        assert_eq!(registry.list_models(ModelListStatus::All).unwrap().len(), 1);
        assert!(
            registry
                .model_details(&model_id)
                .unwrap()
                .model
                .removed_at
                .is_none()
        );
    }

    #[test]
    fn model_removal_rejects_active_and_stale_task_snapshots() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let active = registry.remove_model_registration(&model_id, &task_id, 0, NOW);
        assert!(matches!(active, Err(RegistryError::ModelActive(id)) if id == task_id));

        let task = move_to_verifying(&mut registry, &task_id);
        registry
            .complete_verified_task(&task, &[verified_fixture_file()], NOW)
            .unwrap();
        let stale = registry.remove_model_registration(&model_id, &task_id, 3, NOW);
        assert!(matches!(stale, Err(RegistryError::StateConflict(id)) if id == task_id));
    }

    #[test]
    fn migration_from_version_two_backfills_task_identity_and_manifest() {
        let mut connection = Connection::open_in_memory().unwrap();
        apply_migrations(&mut connection, &MIGRATIONS[..2]).unwrap();
        connection
            .execute_batch(
                "INSERT INTO models (
                    model_id, namespace, repository, resolved_revision,
                    requested_sources_json, actual_source, storage_root, final_path,
                    created_at, updated_at
                 ) VALUES (
                    'mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV', 'owner', 'repo', 'commit',
                    '[\"huggingface\"]', 'huggingface', '/models',
                    '/models/huggingface/owner/repo/commit', 'now', 'now'
                 );
                 INSERT INTO pull_tasks (
                    task_id, model_id, staging_key, status, created_at
                 ) VALUES (
                    'pull_01ARZ3NDEKTSV4RRFFQ69G5FAV',
                    'mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV', 'stg_fixture', 'failed', 'now'
                 );
                 UPDATE models SET latest_task_id = 'pull_01ARZ3NDEKTSV4RRFFQ69G5FAV';
                 INSERT INTO model_files (
                    model_id, relative_path, size_bytes, checksum_kind, verified
                 ) VALUES (
                    'mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV', 'weights.bin', 4, 'none', 1
                 );",
            )
            .unwrap();

        apply_migrations(&mut connection, MIGRATIONS).unwrap();
        let identity: (String, String, Option<String>, String) = connection
            .query_row(
                "SELECT resolved_revision, final_path, requested_revision,
                    requested_sources_json FROM pull_tasks",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        let files: i64 = connection
            .query_row("SELECT count(*) FROM task_files", [], |row| row.get(0))
            .unwrap();
        assert_eq!(identity.0, "commit");
        assert_eq!(identity.1, "/models/huggingface/owner/repo/commit");
        assert_eq!(identity.2, None);
        assert_eq!(identity.3, "[\"huggingface\"]");
        assert_eq!(files, 1);
    }

    #[test]
    fn failed_migration_rolls_back_schema_and_version() {
        let connection = Connection::open_in_memory().unwrap();
        let mut connection = connection;
        let result = apply_migrations(
            &mut connection,
            &[(
                1,
                "CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT);\
                 CREATE TABLE should_rollback(value TEXT);\
                 THIS IS NOT SQL;",
            )],
        );
        assert!(matches!(result, Err(RegistryError::Migration { .. })));
        assert!(!table_exists(&connection, "schema_migrations").unwrap());
        assert!(!table_exists(&connection, "should_rollback").unwrap());
    }

    #[test]
    fn newer_schema_is_rejected_without_modification() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT);\
                 INSERT INTO schema_migrations VALUES (8, 'future');",
            )
            .unwrap();
        let result = apply_migrations(&mut connection, MIGRATIONS);
        assert!(matches!(
            result,
            Err(RegistryError::SchemaTooNew {
                found: 8,
                supported: 7
            })
        ));
        assert!(!table_exists(&connection, "models").unwrap());
    }

    #[test]
    fn active_task_unique_index_rejects_a_second_task() {
        let (_directory, registry, model_id, _) = fixture();
        let result = registry.connection.execute(
            "INSERT INTO pull_tasks (task_id, model_id, staging_key, status, created_at)
             VALUES (?1, ?2, 'stg_other', 'queued', ?3)",
            params!["pull_01ARZ3NDEKTSV4RRFFQ69G5FAW", model_id.as_str(), NOW],
        );
        assert!(result.is_err());
    }

    #[test]
    fn create_task_for_model_reports_the_existing_active_task() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let result = registry.create_task_for_model(&NewTask {
            task_id: "pull_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap(),
            model_id,
            parent_task_id: None,
            staging_key: "stg_second".to_owned(),
            source: ModelSource::Modelscope,
            requested_revision: Some("main".to_owned()),
            requested_sources: vec![ModelSource::Modelscope],
            temp_path: Some(PathBuf::from("/models/.modelship-staging/stg_second")),
            resolved_revision: "a1b2c3d4".to_owned(),
            final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
            files: None,
            created_at: "2026-08-06T10:00:01.000Z".to_owned(),
        });
        assert!(matches!(result, Err(RegistryError::StateConflict(id)) if id == task_id));
    }

    #[test]
    fn failed_task_can_create_retry_and_update_latest_task() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let version = transition(
            &mut registry,
            &task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:01.000Z",
        );
        transition(
            &mut registry,
            &task_id,
            TaskStatus::Resolving,
            version,
            TaskStatus::Failed,
            "2026-08-06T10:00:02.000Z",
        );

        let retry_id: TaskId = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();
        registry
            .create_task_for_model(&NewTask {
                task_id: retry_id.clone(),
                model_id: model_id.clone(),
                parent_task_id: Some(task_id.clone()),
                staging_key: "stg_retry".to_owned(),
                source: ModelSource::Modelscope,
                requested_revision: Some("main".to_owned()),
                requested_sources: vec![ModelSource::Modelscope, ModelSource::Huggingface],
                temp_path: Some(PathBuf::from("/models/.modelship-staging/stg_retry")),
                resolved_revision: "a1b2c3d4".to_owned(),
                final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
                files: None,
                created_at: "2026-08-06T10:00:03.000Z".to_owned(),
            })
            .unwrap();

        let model = registry.model_details(&model_id).unwrap();
        assert_eq!(model.model.latest_task_id, retry_id);
        assert_eq!(model.tasks.len(), 2);
        let retry = registry.task_details(&retry_id).unwrap();
        assert_eq!(retry.task.parent_task_id, Some(task_id.clone()));
        assert_eq!(retry.task.status, TaskStatus::Queued);
        assert_eq!(retry.task.requested_revision.as_deref(), Some("main"));
        assert_eq!(
            retry.task.requested_sources,
            [ModelSource::Modelscope, ModelSource::Huggingface]
        );
        assert_eq!(
            retry.source_attempts[0].status,
            SourceAttemptStatus::Pending
        );
        assert_eq!(
            registry.task_files(&retry_id).unwrap(),
            registry.task_files(&task_id).unwrap()
        );
    }

    #[test]
    fn completing_task_atomically_publishes_manifest_model_attempt_and_event() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let task = move_to_verifying(&mut registry, &task_id);
        let version = registry
            .complete_verified_task(
                &task,
                &[verified_fixture_file()],
                "2026-08-06T10:00:02.000Z",
            )
            .unwrap();

        let details = registry.model_details(&model_id).unwrap();
        assert_eq!(
            details.model.verification_status,
            VerificationStatus::Verified
        );
        assert_eq!(details.model.file_count, Some(1));
        assert_eq!(details.model.size_bytes, Some(4));
        assert_eq!(details.files[0].source_etag.as_deref(), Some("etag-1"));
        assert!(details.files[0].verified);
        let task = registry.task_details(&task_id).unwrap();
        assert_eq!(task.task.status, TaskStatus::Completed);
        assert_eq!(task.task.state_version, version);
        assert_eq!(
            task.source_attempts[0].status,
            SourceAttemptStatus::Succeeded
        );
        assert_eq!(task.events.last().unwrap().event_type, "status_changed");
    }

    #[test]
    fn completing_task_rolls_back_every_write_when_attempt_is_missing() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let task = move_to_verifying(&mut registry, &task_id);
        registry
            .connection
            .execute(
                "DELETE FROM task_source_attempts WHERE task_id = ?1",
                [task_id.as_str()],
            )
            .unwrap();
        let result = registry.complete_verified_task(
            &task,
            &[verified_fixture_file()],
            "2026-08-06T10:00:02.000Z",
        );
        assert!(matches!(result, Err(RegistryError::InvalidData(_))));
        assert_eq!(
            registry.task_details(&task_id).unwrap().task.status,
            TaskStatus::Verifying
        );
        let model = registry.model_details(&model_id).unwrap();
        assert_eq!(model.model.verification_status, VerificationStatus::Pending);
        assert_eq!(model.files[0].relative_path, "weights.bin");
        assert!(!model.files[0].verified);
    }

    #[test]
    fn failed_redownload_keeps_verified_manifest_and_completed_listing() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let task = move_to_verifying(&mut registry, &task_id);
        registry
            .complete_verified_task(
                &task,
                &[verified_fixture_file()],
                "2026-08-06T10:00:02.000Z",
            )
            .unwrap();
        let retry_id: TaskId = "pull_01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap();
        registry
            .create_task_for_model(&NewTask {
                task_id: retry_id.clone(),
                model_id: model_id.clone(),
                parent_task_id: None,
                staging_key: "stg_redownload".to_owned(),
                source: ModelSource::Modelscope,
                requested_revision: Some("main".to_owned()),
                requested_sources: vec![ModelSource::Modelscope, ModelSource::Huggingface],
                temp_path: Some(PathBuf::from(
                    "/models/.modelship-staging/stg_redownload/modelscope/snapshot",
                )),
                resolved_revision: "a1b2c3d4".to_owned(),
                final_path: PathBuf::from("/models/modelscope/Qwen/Qwen3.6-27B/a1b2c3d4"),
                files: Some(vec![NewModelFile {
                    relative_path: "replacement.bin".to_owned(),
                    size_bytes: 8,
                    checksum_kind: ChecksumKind::None,
                    checksum_value: None,
                    source_etag: None,
                    verified: false,
                }]),
                created_at: "2026-08-06T10:00:03.000Z".to_owned(),
            })
            .unwrap();
        let version = transition(
            &mut registry,
            &retry_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:04.000Z",
        );
        transition(
            &mut registry,
            &retry_id,
            TaskStatus::Resolving,
            version,
            TaskStatus::Failed,
            "2026-08-06T10:00:05.000Z",
        );

        let model = registry.model_details(&model_id).unwrap();
        assert_eq!(model.files[0].relative_path, "weights.bin");
        assert!(model.files[0].verified);
        let completed = registry.list_models(ModelListStatus::Completed).unwrap();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].task_id, task_id);
        let failed = registry.list_models(ModelListStatus::Failed).unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].task_id, retry_id);
    }

    #[test]
    fn next_queued_task_is_fifo_across_models() {
        let (_directory, mut registry, _, first_task_id) = fixture();
        let (_, second_task_id) = create_second_model(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "2026-08-06T10:00:01.000Z",
        );

        assert_eq!(
            registry.next_queued_task().unwrap().unwrap().task_id,
            first_task_id
        );
        transition(
            &mut registry,
            &first_task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Canceled,
            "2026-08-06T10:00:02.000Z",
        );
        assert_eq!(
            registry.next_queued_task().unwrap().unwrap().task_id,
            second_task_id
        );
    }

    #[test]
    fn model_list_pages_are_bounded_and_ordered() {
        let (_directory, mut registry, first_model_id, _) = fixture();
        let (second_model_id, _) = create_second_model(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "2026-08-06T10:00:01.000Z",
        );
        registry
            .connection
            .execute(
                "UPDATE models SET updated_at = ?1 WHERE model_id = ?2",
                params!["2026-08-07T11:00:00.000Z", second_model_id.as_str()],
            )
            .unwrap();

        let first_page = registry
            .list_models_page(ModelListStatus::All, 0, 1)
            .unwrap();
        let second_page = registry
            .list_models_page(ModelListStatus::All, 1, 1)
            .unwrap();

        assert_eq!(first_page.len(), 1);
        assert_eq!(first_page[0].model_id, second_model_id);
        assert_eq!(first_page[0].created_at, "2026-08-06T10:00:01.000Z");
        assert_eq!(first_page[0].updated_at, "2026-08-07T11:00:00.000Z");
        assert_eq!(second_page.len(), 1);
        assert_eq!(second_page[0].model_id, first_model_id);
        assert!(matches!(
            registry.list_models_page(ModelListStatus::All, 0, 0),
            Err(RegistryError::InvalidData(_))
        ));
    }

    #[test]
    fn stale_active_tasks_are_requeued_with_a_recovery_event() {
        let (_directory, mut registry, _, task_id) = fixture();
        transition(
            &mut registry,
            &task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:01.000Z",
        );

        let recovered = registry
            .recover_stale_tasks("2026-08-06T10:00:02.000Z", "2026-08-06T10:00:03.000Z")
            .unwrap();
        let details = registry.task_details(&task_id).unwrap();
        assert_eq!(recovered, 1);
        assert_eq!(details.task.status, TaskStatus::Queued);
        assert_eq!(details.task.state_version, 2);
        assert_eq!(details.events.last().unwrap().event_type, "task_recovered");
    }

    #[test]
    fn terminal_tasks_are_not_recovered() {
        let (_directory, mut registry, _, canceled_task_id) = fixture();
        transition(
            &mut registry,
            &canceled_task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Canceled,
            "2026-08-06T10:00:01.000Z",
        );
        let (_, completed_task_id) = create_second_model(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "2026-08-06T10:00:02.000Z",
        );
        let mut version = 0;
        for (status, next) in [
            (TaskStatus::Queued, TaskStatus::Resolving),
            (TaskStatus::Resolving, TaskStatus::Downloading),
            (TaskStatus::Downloading, TaskStatus::Verifying),
            (TaskStatus::Verifying, TaskStatus::Completed),
        ] {
            version = transition(
                &mut registry,
                &completed_task_id,
                status,
                version,
                next,
                "2026-08-06T10:00:03.000Z",
            );
        }

        assert_eq!(
            registry
                .recover_stale_tasks("2026-08-06T10:01:00.000Z", "2026-08-06T10:01:01.000Z",)
                .unwrap(),
            0
        );
        assert_eq!(
            registry
                .task_details(&canceled_task_id)
                .unwrap()
                .task
                .status,
            TaskStatus::Canceled
        );
        assert_eq!(
            registry
                .task_details(&completed_task_id)
                .unwrap()
                .task
                .status,
            TaskStatus::Completed
        );
    }

    #[test]
    fn optimistic_transition_rejects_stale_version_and_illegal_path() {
        let (_directory, mut registry, _, task_id) = fixture();
        let next_version = registry
            .transition_task(
                &task_id,
                &TaskTransition {
                    expected_status: TaskStatus::Queued,
                    expected_version: 0,
                    next_status: TaskStatus::Resolving,
                    changed_at: NOW.to_owned(),
                    error_code: None,
                    error_message: None,
                },
            )
            .unwrap();
        assert_eq!(next_version, 1);
        assert!(matches!(
            registry.transition_task(
                &task_id,
                &TaskTransition {
                    expected_status: TaskStatus::Queued,
                    expected_version: 0,
                    next_status: TaskStatus::Resolving,
                    changed_at: NOW.to_owned(),
                    error_code: None,
                    error_message: None,
                },
            ),
            Err(RegistryError::StateConflict(_))
        ));
        assert!(matches!(
            registry.transition_task(
                &task_id,
                &TaskTransition {
                    expected_status: TaskStatus::Resolving,
                    expected_version: 1,
                    next_status: TaskStatus::Completed,
                    changed_at: NOW.to_owned(),
                    error_code: None,
                    error_message: None,
                },
            ),
            Err(RegistryError::InvalidData(_))
        ));
    }

    #[test]
    fn progress_metrics_round_trip_through_registry() {
        let (_directory, mut registry, _, task_id) = fixture();
        let version = transition(
            &mut registry,
            &task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:01.000Z",
        );
        let next_version = registry
            .update_progress(
                &task_id,
                &TaskProgress {
                    expected_version: version,
                    bytes_total: Some(2_048),
                    bytes_downloaded: 1_024,
                    files_total: Some(2),
                    files_downloaded: 1,
                    current_file: Some("weights.bin".to_owned()),
                    speed_bytes_per_second: Some(512),
                    eta_seconds: Some(2),
                    heartbeat_at: "2026-08-06T10:00:02.000Z".to_owned(),
                },
            )
            .unwrap();

        let task = registry.task_details(&task_id).unwrap().task;
        assert_eq!(task.state_version, next_version);
        assert_eq!(task.speed_bytes_per_second, Some(512));
        assert_eq!(task.eta_seconds, Some(2));
        assert_eq!(task.current_file.as_deref(), Some("weights.bin"));
    }

    #[test]
    fn fallback_source_switch_updates_model_task_manifest_and_event() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        transition(
            &mut registry,
            &task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:01.000Z",
        );
        let files = [NewModelFile {
            relative_path: "config.json".to_owned(),
            size_bytes: 2,
            checksum_kind: ChecksumKind::Sha256,
            checksum_value: Some(
                "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a".to_owned(),
            ),
            source_etag: Some("hf-etag".to_owned()),
            verified: false,
        }];
        let final_path = Path::new("/models/huggingface/Qwen/Qwen3.6-27B/hf-commit");
        let temp_path = Path::new("/models/.modelship-staging/stg_fixture/huggingface/snapshot");
        registry
            .switch_task_source(
                &task_id,
                &model_id,
                ModelSource::Huggingface,
                "hf-commit",
                final_path,
                temp_path,
                &files,
                "2026-08-06T10:00:02.000Z",
            )
            .unwrap();

        let model = registry.model_details(&model_id).unwrap();
        assert_eq!(model.model.actual_source, ModelSource::Huggingface);
        assert_eq!(model.model.resolved_revision, "hf-commit");
        assert_eq!(model.model.final_path, final_path);
        assert_eq!(model.files.len(), 1);
        assert_eq!(model.files[0].relative_path, "config.json");
        let task = registry.task_details(&task_id).unwrap();
        assert_eq!(task.task.status, TaskStatus::Resolving);
        assert_eq!(task.task.current_source, Some(ModelSource::Huggingface));
        assert_eq!(task.task.temp_path.as_deref(), Some(temp_path));
        assert_eq!(task.events.last().unwrap().event_type, "source_fallback");
        assert_eq!(task.events.last().unwrap().payload["source"], "huggingface");
    }

    #[test]
    fn fallback_source_switch_rejects_wrong_state_and_outside_paths() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        let files = [NewModelFile {
            relative_path: "config.json".to_owned(),
            size_bytes: 2,
            checksum_kind: ChecksumKind::None,
            checksum_value: None,
            source_etag: None,
            verified: false,
        }];
        let result = registry.switch_task_source(
            &task_id,
            &model_id,
            ModelSource::Huggingface,
            "hf-commit",
            Path::new("/models/huggingface/owner/repo/hf-commit"),
            Path::new("/models/.modelship-staging/stg/huggingface/snapshot"),
            &files,
            NOW,
        );
        assert!(matches!(result, Err(RegistryError::StateConflict(_))));

        transition(
            &mut registry,
            &task_id,
            TaskStatus::Queued,
            0,
            TaskStatus::Resolving,
            "2026-08-06T10:00:01.000Z",
        );
        let result = registry.switch_task_source(
            &task_id,
            &model_id,
            ModelSource::Huggingface,
            "hf-commit",
            Path::new("/outside/hf-commit"),
            Path::new("/models/.modelship-staging/stg/huggingface/snapshot"),
            &files,
            NOW,
        );
        assert!(matches!(result, Err(RegistryError::InvalidData(_))));
        assert_eq!(
            registry
                .model_details(&model_id)
                .unwrap()
                .model
                .actual_source,
            ModelSource::Modelscope
        );
    }

    #[test]
    fn fixture_queries_list_model_task_files_attempts_and_events() {
        let (_directory, mut registry, model_id, task_id) = fixture();
        registry
            .replace_model_files(
                &model_id,
                &[NewModelFile {
                    relative_path: "config.json".to_owned(),
                    size_bytes: 128,
                    checksum_kind: ChecksumKind::Sha256,
                    checksum_value: Some("abc123".to_owned()),
                    source_etag: Some("etag-1".to_owned()),
                    verified: true,
                }],
            )
            .unwrap();
        registry
            .update_source_attempt(
                &task_id,
                &SourceAttemptUpdate {
                    attempt_number: 1,
                    source: ModelSource::Modelscope,
                    status: SourceAttemptStatus::Running,
                    started_at: Some(NOW.to_owned()),
                    finished_at: None,
                    error_code: None,
                    error_message: None,
                    fallback: false,
                },
            )
            .unwrap();
        registry
            .append_event(
                &task_id,
                "source_selected",
                &serde_json::json!({"source": "modelscope"}),
                NOW,
            )
            .unwrap();

        assert_eq!(
            registry.list_models(ModelListStatus::Active).unwrap().len(),
            1
        );
        assert!(
            registry
                .list_models(ModelListStatus::Completed)
                .unwrap()
                .is_empty()
        );
        let model = registry.model_details(&model_id).unwrap();
        assert_eq!(model.files.len(), 1);
        assert_eq!(model.tasks.len(), 1);
        let task = registry.task_details(&task_id).unwrap();
        assert_eq!(task.source_attempts[0].status, SourceAttemptStatus::Running);
        assert_eq!(task.events.len(), 2);
        let ids = registry
            .find_model_ids(&"Qwen/Qwen3.6-27B@a1b2c3d4".parse().unwrap())
            .unwrap();
        assert_eq!(ids, vec![model_id]);
    }

    #[test]
    fn model_candidates_cover_zero_one_many_revision_and_pagination() {
        let (_directory, mut registry, first_model_id, first_task_id) = fixture();
        let (second_model_id, second_task_id) = create_model_snapshot(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "Qwen/Qwen3.6-27B@main",
            "b2c3d4e5",
            ModelSource::Huggingface,
            "/models",
            "/models/huggingface/Qwen/Qwen3.6-27B/b2c3d4e5",
            "2026-08-06T10:00:01.000Z",
        );
        let (third_model_id, third_task_id) = create_model_snapshot(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "Qwen/Qwen3.6-27B@release",
            "a1b2c3d4",
            ModelSource::Huggingface,
            "/alternate-models",
            "/alternate-models/huggingface/Qwen/Qwen3.6-27B/a1b2c3d4",
            "2026-08-06T10:00:02.000Z",
        );

        let missing = registry
            .model_candidates(&"Other/missing".parse().unwrap(), 0, 10)
            .unwrap();
        assert!(missing.is_empty());

        let exact = registry
            .model_candidates(&first_model_id.as_str().parse().unwrap(), 0, 10)
            .unwrap();
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].model_id, first_model_id);
        assert_eq!(exact[0].latest_task_id, first_task_id);
        assert_eq!(exact[0].latest_task_status, TaskStatus::Queued);
        assert_eq!(exact[0].latest_task_state_version, 0);

        let all = registry
            .model_candidates(&"Qwen/Qwen3.6-27B".parse().unwrap(), 0, 10)
            .unwrap();
        assert_eq!(
            all.iter()
                .map(|candidate| candidate.model_id.clone())
                .collect::<Vec<_>>(),
            [
                third_model_id.clone(),
                second_model_id.clone(),
                first_model_id.clone()
            ]
        );
        assert_eq!(all[0].model_ref, "Qwen/Qwen3.6-27B");
        assert_eq!(all[0].requested_revision.as_deref(), Some("release"));
        assert_eq!(all[0].resolved_revision, "a1b2c3d4");
        assert_eq!(all[0].source, ModelSource::Huggingface);
        assert_eq!(
            all[0].final_path,
            PathBuf::from("/alternate-models/huggingface/Qwen/Qwen3.6-27B/a1b2c3d4")
        );
        assert_eq!(all[0].verification_status, VerificationStatus::Pending);
        assert_eq!(all[0].latest_task_id, third_task_id);

        let page = registry
            .model_candidates(&"Qwen/Qwen3.6-27B".parse().unwrap(), 1, 1)
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].model_id, second_model_id);
        assert_eq!(page[0].latest_task_id, second_task_id);

        let requested_revision_matches = registry
            .model_candidates(&"Qwen/Qwen3.6-27B@main".parse().unwrap(), 0, 10)
            .unwrap();
        assert_eq!(requested_revision_matches.len(), 2);
        let resolved_revision_matches = registry
            .model_candidates(&"Qwen/Qwen3.6-27B@a1b2c3d4".parse().unwrap(), 0, 10)
            .unwrap();
        assert_eq!(resolved_revision_matches.len(), 2);
        assert_ne!(
            resolved_revision_matches[0].source,
            resolved_revision_matches[1].source
        );
        assert_ne!(
            resolved_revision_matches[0].final_path,
            resolved_revision_matches[1].final_path
        );

        let shared_prefix = registry
            .model_candidates(&"mdl_01ARZ3NDEKTSV4RRFFQ69G5FA".parse().unwrap(), 0, 10)
            .unwrap();
        assert_eq!(shared_prefix.len(), 3);
        assert!(matches!(
            registry.model_candidates(&"Qwen/Qwen3.6-27B".parse().unwrap(), 0, 0),
            Err(RegistryError::InvalidData(_))
        ));
    }

    #[test]
    fn task_id_candidates_cover_zero_one_many_and_limit() {
        let (_directory, mut registry, _, first_task_id) = fixture();
        create_model_snapshot(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "Qwen/Qwen3.6-27B@main",
            "b2c3d4e5",
            ModelSource::Huggingface,
            "/models",
            "/models/huggingface/Qwen/Qwen3.6-27B/b2c3d4e5",
            "2026-08-06T10:00:01.000Z",
        );
        create_model_snapshot(
            &mut registry,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "pull_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "Qwen/Qwen3.6-27B@release",
            "a1b2c3d4",
            ModelSource::Huggingface,
            "/alternate-models",
            "/alternate-models/huggingface/Qwen/Qwen3.6-27B/a1b2c3d4",
            "2026-08-06T10:00:02.000Z",
        );

        let missing = registry
            .task_id_candidates(&"pull_01ARZ3NDEKTSV4RRFFQ69G5FAZ".parse().unwrap(), 0, 10)
            .unwrap();
        assert!(missing.is_empty());
        let exact = registry
            .task_id_candidates(&first_task_id.as_str().parse().unwrap(), 0, 10)
            .unwrap();
        assert_eq!(exact, [first_task_id]);

        let shared_prefix = registry
            .task_id_candidates(&"pull_01ARZ3NDEKTSV4RRFFQ69G5FA".parse().unwrap(), 0, 2)
            .unwrap();
        assert_eq!(shared_prefix.len(), 2);
        assert!(shared_prefix[0] < shared_prefix[1]);
        let following_page = registry
            .task_id_candidates(&"pull_01ARZ3NDEKTSV4RRFFQ69G5FA".parse().unwrap(), 2, 2)
            .unwrap();
        assert_eq!(following_page.len(), 1);
        assert!(shared_prefix[1] < following_page[0]);
        assert!(matches!(
            registry.task_id_candidates(&"pull_01ARZ3NDEKTSV4RRFFQ69G5FA".parse().unwrap(), 0, 0),
            Err(RegistryError::InvalidData(_))
        ));
    }

    #[test]
    fn unsafe_file_path_is_rejected_before_database_write() {
        let (_directory, mut registry, model_id, _) = fixture();
        let result = registry.replace_model_files(
            &model_id,
            &[NewModelFile {
                relative_path: "../outside".to_owned(),
                size_bytes: 1,
                checksum_kind: ChecksumKind::None,
                checksum_value: None,
                source_etag: None,
                verified: false,
            }],
        );
        assert!(matches!(result, Err(RegistryError::InvalidData(_))));

        let result = registry.replace_model_files(
            &model_id,
            &[NewModelFile {
                relative_path: "weights//model.bin".to_owned(),
                size_bytes: 1,
                checksum_kind: ChecksumKind::None,
                checksum_value: None,
                source_etag: None,
                verified: false,
            }],
        );
        assert!(matches!(result, Err(RegistryError::InvalidData(_))));
    }

    #[test]
    fn task_identity_rejects_path_components_and_lexical_escape() {
        assert!(valid_path_component("commit-123"));
        for revision in ["", ".", "..", "refs/pr/2", "../../outside", "/outside"] {
            assert!(!valid_path_component(revision));
        }
        assert!(is_strict_descendant(
            Path::new("/models"),
            Path::new("/models/huggingface/owner/repo/commit")
        ));
        assert!(!is_strict_descendant(
            Path::new("/models"),
            Path::new("/models/huggingface/../../outside")
        ));
    }

    #[test]
    fn wal_allows_reader_during_uncommitted_write() {
        let (directory, registry, _, _) = fixture();
        let database_path = directory.path().join("models.db");
        let writer = registry.connection;
        writer
            .execute_batch("BEGIN IMMEDIATE; UPDATE models SET updated_at = 'pending';")
            .unwrap();
        let reader = thread::spawn(move || {
            let registry = Registry::open(&database_path).unwrap();
            registry.list_models(ModelListStatus::Active).unwrap().len()
        });
        assert_eq!(reader.join().unwrap(), 1);
        writer.execute_batch("ROLLBACK;").unwrap();
    }
}
