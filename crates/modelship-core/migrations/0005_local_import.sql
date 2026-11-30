PRAGMA defer_foreign_keys = ON;

CREATE TABLE models_v5 (
    model_id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL CHECK (length(namespace) > 0),
    repository TEXT NOT NULL CHECK (length(repository) > 0),
    requested_revision TEXT,
    resolved_revision TEXT NOT NULL CHECK (length(resolved_revision) > 0),
    requested_sources_json TEXT NOT NULL CHECK (json_valid(requested_sources_json)),
    actual_source TEXT NOT NULL CHECK (actual_source IN ('huggingface', 'modelscope', 'local')),
    storage_root TEXT NOT NULL CHECK (substr(storage_root, 1, 1) = '/'),
    final_path TEXT NOT NULL CHECK (substr(final_path, 1, 1) = '/'),
    verification_status TEXT NOT NULL DEFAULT 'pending'
        CHECK (verification_status IN ('pending', 'verified', 'failed')),
    file_count INTEGER CHECK (file_count IS NULL OR file_count >= 0),
    size_bytes INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
    latest_task_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT,
    UNIQUE (actual_source, namespace, repository, resolved_revision, final_path),
    FOREIGN KEY (latest_task_id) REFERENCES pull_tasks_v5(task_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE TABLE pull_tasks_v5 (
    task_id TEXT PRIMARY KEY,
    model_id TEXT NOT NULL REFERENCES models_v5(model_id) ON DELETE RESTRICT,
    parent_task_id TEXT REFERENCES pull_tasks_v5(task_id) ON DELETE RESTRICT,
    staging_key TEXT NOT NULL CHECK (length(staging_key) > 0),
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'resolving', 'downloading', 'verifying', 'completed', 'failed', 'canceled')
    ),
    state_version INTEGER NOT NULL DEFAULT 0 CHECK (state_version >= 0),
    current_source TEXT CHECK (current_source IN ('huggingface', 'modelscope', 'local')),
    temp_path TEXT CHECK (temp_path IS NULL OR substr(temp_path, 1, 1) = '/'),
    bytes_total INTEGER CHECK (bytes_total IS NULL OR bytes_total >= 0),
    bytes_downloaded INTEGER NOT NULL DEFAULT 0 CHECK (bytes_downloaded >= 0),
    files_total INTEGER CHECK (files_total IS NULL OR files_total >= 0),
    files_downloaded INTEGER NOT NULL DEFAULT 0 CHECK (files_downloaded >= 0),
    current_file TEXT,
    error_code TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    last_heartbeat_at TEXT,
    finished_at TEXT,
    speed_bytes_per_second INTEGER CHECK (speed_bytes_per_second IS NULL OR speed_bytes_per_second >= 0),
    eta_seconds INTEGER CHECK (eta_seconds IS NULL OR eta_seconds >= 0),
    resolved_revision TEXT,
    final_path TEXT,
    requested_revision TEXT,
    requested_sources_json TEXT CHECK (requested_sources_json IS NULL OR json_valid(requested_sources_json))
) STRICT;

CREATE TABLE model_files_v5 (
    model_id TEXT NOT NULL REFERENCES models_v5(model_id) ON DELETE CASCADE,
    relative_path TEXT NOT NULL CHECK (
        length(relative_path) > 0 AND substr(relative_path, 1, 1) <> '/'
        AND relative_path NOT LIKE '../%' AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/..' AND relative_path <> '..'
    ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    checksum_kind TEXT NOT NULL CHECK (checksum_kind IN ('sha256', 'md5', 'none')),
    checksum_value TEXT,
    source_etag TEXT,
    verified INTEGER NOT NULL DEFAULT 0 CHECK (verified IN (0, 1)),
    PRIMARY KEY (model_id, relative_path),
    CHECK ((checksum_kind = 'none' AND checksum_value IS NULL)
        OR (checksum_kind <> 'none' AND checksum_value IS NOT NULL))
) STRICT;

CREATE TABLE task_source_attempts_v5 (
    task_id TEXT NOT NULL REFERENCES pull_tasks_v5(task_id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
    source TEXT NOT NULL CHECK (source IN ('huggingface', 'modelscope', 'local')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    started_at TEXT,
    finished_at TEXT,
    error_code TEXT,
    error_message TEXT,
    fallback INTEGER NOT NULL DEFAULT 0 CHECK (fallback IN (0, 1)),
    PRIMARY KEY (task_id, attempt_number)
) STRICT;

CREATE TABLE task_events_v5 (
    event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL REFERENCES pull_tasks_v5(task_id) ON DELETE CASCADE,
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    created_at TEXT NOT NULL
) STRICT;

CREATE TABLE task_files_v5 (
    task_id TEXT NOT NULL REFERENCES pull_tasks_v5(task_id) ON DELETE CASCADE,
    relative_path TEXT NOT NULL CHECK (
        length(relative_path) > 0 AND substr(relative_path, 1, 1) <> '/'
        AND relative_path NOT LIKE '../%' AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/..' AND relative_path <> '..'
    ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    checksum_kind TEXT NOT NULL CHECK (checksum_kind IN ('sha256', 'md5', 'none')),
    checksum_value TEXT,
    source_etag TEXT,
    PRIMARY KEY (task_id, relative_path),
    CHECK ((checksum_kind = 'none' AND checksum_value IS NULL)
        OR (checksum_kind <> 'none' AND checksum_value IS NOT NULL))
) STRICT;

INSERT INTO models_v5 SELECT * FROM models;
INSERT INTO pull_tasks_v5 SELECT * FROM pull_tasks;
INSERT INTO model_files_v5 SELECT * FROM model_files;
INSERT INTO task_source_attempts_v5 SELECT * FROM task_source_attempts;
INSERT INTO task_events_v5 SELECT * FROM task_events;
INSERT INTO task_files_v5 SELECT * FROM task_files;

DROP TABLE task_files;
DROP TABLE task_events;
DROP TABLE task_source_attempts;
DROP TABLE model_files;
DROP TABLE pull_tasks;
DROP TABLE models;

ALTER TABLE models_v5 RENAME TO models;
ALTER TABLE pull_tasks_v5 RENAME TO pull_tasks;
ALTER TABLE model_files_v5 RENAME TO model_files;
ALTER TABLE task_source_attempts_v5 RENAME TO task_source_attempts;
ALTER TABLE task_events_v5 RENAME TO task_events;
ALTER TABLE task_files_v5 RENAME TO task_files;

CREATE INDEX idx_pull_tasks_fifo ON pull_tasks(status, created_at, task_id);
CREATE INDEX idx_pull_tasks_model_history ON pull_tasks(model_id, created_at DESC, task_id DESC);
CREATE UNIQUE INDEX idx_pull_tasks_one_active_model
    ON pull_tasks(model_id)
    WHERE status IN ('queued', 'resolving', 'downloading', 'verifying');
CREATE INDEX idx_task_events_task_sequence ON task_events(task_id, event_seq);
