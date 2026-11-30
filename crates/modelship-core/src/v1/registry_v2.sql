-- Current Registry v2 schema. Fresh initialization is one caller-owned transaction.
PRAGMA application_id = 0x4d534831;
PRAGMA user_version = 2;

CREATE TABLE registry_metadata (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version TEXT NOT NULL CHECK (schema_version = '2'),
    schema_fingerprint TEXT NOT NULL
) STRICT;

INSERT INTO registry_metadata (singleton, schema_version, schema_fingerprint)
VALUES (1, '2', 'modelship-registry-v2-p24-remote-20261029');

CREATE TABLE registry_runtime (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    recovery_mode INTEGER NOT NULL DEFAULT 0 CHECK (recovery_mode IN (0, 1))
) STRICT;

INSERT INTO registry_runtime (singleton, recovery_mode) VALUES (1, 0);

CREATE TABLE remote_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    node_id TEXT NOT NULL UNIQUE CHECK (
        length(node_id) = 69
        AND substr(node_id, 1, 5) = 'node_'
        AND substr(node_id, 6) NOT GLOB '*[^0123456789abcdef]*'
    ),
    node_public_key TEXT NOT NULL UNIQUE CHECK (
        length(node_public_key) = 64
        AND node_public_key NOT GLOB '*[^0123456789abcdef]*'
    ),
    private_key_ref TEXT NOT NULL UNIQUE CHECK (length(private_key_ref) > 0),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0)
) STRICT;

CREATE TABLE remote_peers (
    node_id TEXT PRIMARY KEY CHECK (
        length(node_id) = 69
        AND substr(node_id, 1, 5) = 'node_'
        AND substr(node_id, 6) NOT GLOB '*[^0123456789abcdef]*'
    ),
    node_public_key TEXT NOT NULL CHECK (
        length(node_public_key) = 64
        AND node_public_key NOT GLOB '*[^0123456789abcdef]*'
    ),
    alias TEXT CHECK (
        alias IS NULL OR (
            length(alias) BETWEEN 1 AND 32
            AND alias = lower(alias)
            AND alias GLOB '[a-z]*'
            AND alias NOT GLOB '*[^a-z0-9_-]*'
            AND alias NOT IN ('local', 'modelscope', 'huggingface', 'modelship')
        )
    ),
    last_observed_ip TEXT,
    catalog_generation INTEGER NOT NULL DEFAULT 0 CHECK (catalog_generation >= 0),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0)
) STRICT;

CREATE UNIQUE INDEX uq_remote_peers_alias
    ON remote_peers(alias)
    WHERE alias IS NOT NULL;

CREATE TABLE models (
    model_id TEXT PRIMARY KEY CHECK (
        length(model_id) = 30
        AND substr(model_id, 1, 4) = 'mdl_'
        AND substr(model_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(model_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    source TEXT NOT NULL CHECK (
        source IN ('huggingface', 'modelscope', 'local', 'modelship')
    ),
    ownership TEXT NOT NULL CHECK (ownership IN ('external', 'managed')),
    namespace TEXT,
    repository TEXT,
    display_name TEXT NOT NULL CHECK (length(display_name) BETWEEN 1 AND 128),
    normalized_name TEXT,
    resolved_revision TEXT NOT NULL CHECK (length(resolved_revision) > 0),
    content_digest TEXT CHECK (
        content_digest IS NULL OR (
            length(content_digest) = 64
            AND content_digest NOT GLOB '*[^0123456789abcdef]*'
        )
    ),
    canonical_storage_root TEXT,
    canonical_source_path TEXT,
    final_path TEXT NOT NULL CHECK (substr(final_path, 1, 1) = '/'),
    label TEXT CHECK (label IS NULL OR length(label) <= 256),
    source_peer_id TEXT REFERENCES remote_peers(node_id) ON DELETE RESTRICT,
    source_ip_at_transfer TEXT,
    source_endpoint TEXT,
    remote_origin_json TEXT CHECK (
        remote_origin_json IS NULL OR (
            json_valid(remote_origin_json)
            AND length(CAST(remote_origin_json AS BLOB)) <= 4096
        )
    ),
    state TEXT NOT NULL CHECK (state IN ('pending', 'ready', 'failed')),
    state_version INTEGER NOT NULL DEFAULT 0 CHECK (state_version >= 0),
    latest_task_id TEXT,
    file_count INTEGER CHECK (file_count IS NULL OR file_count >= 0),
    size_bytes INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    ready_at TEXT,
    removed_at TEXT,
    superseded_at TEXT,
    CHECK (
        (
            source IN ('huggingface', 'modelscope')
            AND ownership = 'managed'
            AND namespace IS NOT NULL AND length(namespace) > 0
            AND repository IS NOT NULL AND length(repository) > 0
            AND normalized_name IS NULL
            AND content_digest IS NULL
            AND canonical_storage_root IS NOT NULL
            AND substr(canonical_storage_root, 1, 1) = '/'
            AND canonical_source_path IS NULL
            AND source_peer_id IS NULL
            AND source_ip_at_transfer IS NULL
            AND source_endpoint IS NULL
            AND remote_origin_json IS NULL
        ) OR (
            source = 'local'
            AND namespace IS NULL
            AND repository IS NULL
            AND normalized_name IS NOT NULL AND length(normalized_name) BETWEEN 1 AND 128
            AND content_digest IS NOT NULL AND length(content_digest) = 64
            AND resolved_revision = substr(content_digest, 1, 40)
            AND source_peer_id IS NULL
            AND source_ip_at_transfer IS NULL
            AND source_endpoint IS NULL
            AND remote_origin_json IS NULL
            AND (
                (
                    ownership = 'external'
                    AND canonical_storage_root IS NULL
                    AND canonical_source_path IS NOT NULL
                    AND substr(canonical_source_path, 1, 1) = '/'
                    AND final_path = canonical_source_path
                ) OR (
                    ownership = 'managed'
                    AND canonical_storage_root IS NOT NULL
                    AND substr(canonical_storage_root, 1, 1) = '/'
                    AND canonical_source_path IS NULL
                )
            )
        ) OR (
            source = 'modelship'
            AND ownership = 'managed'
            AND namespace IS NULL
            AND repository IS NULL
            AND normalized_name IS NOT NULL AND length(normalized_name) BETWEEN 1 AND 128
            AND content_digest IS NOT NULL
            AND resolved_revision = substr(content_digest, 1, 40)
            AND canonical_storage_root IS NOT NULL
            AND substr(canonical_storage_root, 1, 1) = '/'
            AND canonical_source_path IS NULL
            AND source_peer_id IS NOT NULL
            AND source_ip_at_transfer IS NOT NULL
        )
    ),
    CHECK ((state = 'ready' AND ready_at IS NOT NULL) OR (state <> 'ready' AND ready_at IS NULL)),
    FOREIGN KEY (latest_task_id) REFERENCES tasks(task_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE TABLE tasks (
    task_id TEXT PRIMARY KEY CHECK (
        length(task_id) = 30
        AND substr(task_id, 1, 4) = 'tsk_'
        AND substr(task_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(task_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    kind TEXT NOT NULL CHECK (kind IN ('pull', 'import', 'push', 'receive')),
    model_id TEXT REFERENCES models(model_id) ON DELETE RESTRICT,
    parent_task_id TEXT REFERENCES tasks(task_id) ON DELETE RESTRICT,
    import_ownership TEXT CHECK (import_ownership IN ('external', 'managed')),
    remote_peer_id TEXT REFERENCES remote_peers(node_id) ON DELETE RESTRICT,
    remote_model_id TEXT CHECK (
        remote_model_id IS NULL OR (
            length(remote_model_id) = 30
            AND substr(remote_model_id, 1, 4) = 'mdl_'
            AND substr(remote_model_id, 5, 1) BETWEEN '0' AND '7'
            AND substr(remote_model_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
        )
    ),
    remote_task_id TEXT CHECK (
        remote_task_id IS NULL OR (
            length(remote_task_id) = 30
            AND substr(remote_task_id, 1, 4) = 'tsk_'
            AND substr(remote_task_id, 5, 1) BETWEEN '0' AND '7'
            AND substr(remote_task_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
        )
    ),
    operation_id TEXT CHECK (
        operation_id IS NULL OR (
            length(operation_id) = 29
            AND substr(operation_id, 1, 3) = 'op_'
            AND substr(operation_id, 4, 1) BETWEEN '0' AND '7'
            AND substr(operation_id, 4) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
        )
    ),
    remote_commit_status TEXT CHECK (
        remote_commit_status IS NULL OR remote_commit_status IN (
            'not_started', 'pending', 'unknown', 'completed', 'not_committed'
        )
    ),
    remote_cancel_pending INTEGER NOT NULL DEFAULT 0 CHECK (remote_cancel_pending IN (0, 1)),
    progress_phase TEXT,
    status TEXT NOT NULL CHECK (
        status IN (
            'queued', 'resolving', 'downloading', 'copying', 'uploading',
            'receiving', 'committing', 'verifying', 'completed', 'failed', 'canceled'
        )
    ),
    state_version INTEGER NOT NULL DEFAULT 0 CHECK (state_version >= 0),
    bytes_total INTEGER CHECK (bytes_total IS NULL OR bytes_total >= 0),
    bytes_completed INTEGER NOT NULL DEFAULT 0 CHECK (bytes_completed >= 0),
    files_total INTEGER CHECK (files_total IS NULL OR files_total >= 0),
    files_completed INTEGER NOT NULL DEFAULT 0 CHECK (files_completed >= 0),
    current_file TEXT,
    speed_bytes_per_second INTEGER CHECK (
        speed_bytes_per_second IS NULL OR speed_bytes_per_second >= 0
    ),
    eta_seconds INTEGER CHECK (eta_seconds IS NULL OR eta_seconds >= 0),
    error_code TEXT,
    error_message TEXT,
    error_retryable INTEGER CHECK (error_retryable IN (0, 1)),
    error_action TEXT,
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    started_at TEXT,
    heartbeat_at TEXT,
    finished_at TEXT,
    CHECK (
        (
            kind = 'pull'
            AND import_ownership IS NULL
            AND status NOT IN ('copying', 'uploading', 'receiving', 'committing')
            AND (
                (
                    remote_peer_id IS NULL
                    AND model_id IS NOT NULL
                    AND remote_model_id IS NULL
                    AND remote_task_id IS NULL
                    AND operation_id IS NULL
                    AND remote_commit_status IS NULL
                    AND remote_cancel_pending = 0
                ) OR (
                    remote_peer_id IS NOT NULL
                    AND remote_model_id IS NOT NULL
                    AND operation_id IS NOT NULL
                    AND remote_commit_status IS NULL
                    AND (model_id IS NOT NULL OR status IN ('queued', 'resolving', 'failed', 'canceled'))
                )
            )
        ) OR (
            kind = 'import'
            AND import_ownership IS NOT NULL
            AND remote_peer_id IS NULL
            AND remote_model_id IS NULL
            AND remote_task_id IS NULL
            AND operation_id IS NULL
            AND remote_commit_status IS NULL
            AND remote_cancel_pending = 0
            AND status NOT IN ('downloading', 'uploading', 'receiving', 'committing')
            AND (status <> 'copying' OR import_ownership = 'managed')
            AND (status <> 'completed' OR model_id IS NOT NULL)
        ) OR (
            kind = 'push'
            AND model_id IS NOT NULL
            AND import_ownership IS NULL
            AND remote_peer_id IS NOT NULL
            AND operation_id IS NOT NULL
            AND remote_commit_status IS NOT NULL
            AND status IN ('queued', 'resolving', 'uploading', 'committing', 'completed', 'failed', 'canceled')
        ) OR (
            kind = 'receive'
            AND model_id IS NOT NULL
            AND import_ownership IS NULL
            AND remote_peer_id IS NOT NULL
            AND operation_id IS NOT NULL
            AND remote_model_id IS NULL
            AND status IN ('queued', 'receiving', 'verifying', 'completed', 'failed', 'canceled')
        )
    ),
    CHECK (
        (status IN ('completed', 'failed', 'canceled') AND finished_at IS NOT NULL)
        OR
        (status NOT IN ('completed', 'failed', 'canceled') AND finished_at IS NULL)
    ),
    CHECK (
        (
            status = 'failed'
            AND error_code IS NOT NULL
            AND error_message IS NOT NULL
            AND length(error_message) > 0
            AND error_retryable IS NOT NULL
        ) OR (
            status <> 'failed'
            AND error_code IS NULL
            AND error_message IS NULL
            AND error_retryable IS NULL
            AND error_action IS NULL
        )
    )
) STRICT;

CREATE TABLE model_files (
    model_id TEXT NOT NULL REFERENCES models(model_id) ON DELETE CASCADE,
    relative_path TEXT NOT NULL CHECK (
        length(relative_path) > 0
        AND substr(relative_path, 1, 1) <> '/'
        AND relative_path <> '..'
        AND relative_path NOT LIKE '../%'
        AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/..'
    ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    checksum_kind TEXT NOT NULL CHECK (checksum_kind IN ('sha256', 'md5', 'none')),
    checksum_value TEXT,
    source_etag TEXT,
    CHECK (
        (checksum_kind = 'none' AND checksum_value IS NULL)
        OR (checksum_kind = 'sha256' AND length(checksum_value) = 64)
        OR (checksum_kind = 'md5' AND length(checksum_value) = 32)
    ),
    PRIMARY KEY (model_id, relative_path)
) STRICT;

CREATE TABLE task_files (
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    relative_path TEXT NOT NULL CHECK (
        length(relative_path) > 0
        AND substr(relative_path, 1, 1) <> '/'
        AND relative_path <> '..'
        AND relative_path NOT LIKE '../%'
        AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/..'
    ),
    size_bytes INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
    checksum_kind TEXT NOT NULL CHECK (checksum_kind IN ('sha256', 'md5', 'none')),
    checksum_value TEXT,
    source_etag TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (
        status IN (
            'pending', 'downloading', 'copying', 'uploading', 'receiving',
            'verifying', 'cached', 'completed', 'retrying', 'failed'
        )
    ),
    bytes_completed INTEGER NOT NULL DEFAULT 0 CHECK (bytes_completed >= 0),
    CHECK (
        (checksum_kind = 'none' AND checksum_value IS NULL)
        OR (checksum_kind = 'sha256' AND length(checksum_value) = 64)
        OR (checksum_kind = 'md5' AND length(checksum_value) = 32)
    ),
    PRIMARY KEY (task_id, relative_path)
) STRICT;

CREATE TABLE task_source_attempts (
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
    source TEXT NOT NULL CHECK (source IN ('huggingface', 'modelscope')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    started_at TEXT,
    finished_at TEXT,
    error_code TEXT,
    error_message TEXT,
    fallback INTEGER NOT NULL DEFAULT 0 CHECK (fallback IN (0, 1)),
    PRIMARY KEY (task_id, attempt_number)
) STRICT;

CREATE TABLE task_events (
    event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
    state_version INTEGER NOT NULL CHECK (state_version >= 0),
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0)
) STRICT;

CREATE TABLE task_requests (
    task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    request_json TEXT NOT NULL CHECK (json_valid(request_json)),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0)
) STRICT;

CREATE TABLE local_managed_objects (
    canonical_storage_root TEXT NOT NULL CHECK (substr(canonical_storage_root, 1, 1) = '/'),
    content_digest TEXT NOT NULL CHECK (
        length(content_digest) = 64
        AND content_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    final_path TEXT NOT NULL UNIQUE CHECK (substr(final_path, 1, 1) = '/'),
    manifest_model_id TEXT NOT NULL REFERENCES models(model_id) ON DELETE RESTRICT,
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    PRIMARY KEY (canonical_storage_root, content_digest)
) STRICT;

CREATE TABLE task_delete_intents (
    intent_id TEXT PRIMARY KEY CHECK (
        length(intent_id) = 30
        AND substr(intent_id, 1, 4) = 'del_'
        AND substr(intent_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(intent_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    operation TEXT NOT NULL CHECK (operation IN ('task_delete', 'staging_gc')),
    task_id TEXT CHECK (
        task_id IS NULL OR (
            length(task_id) = 30
            AND substr(task_id, 1, 4) = 'tsk_'
            AND substr(task_id, 5, 1) BETWEEN '0' AND '7'
            AND substr(task_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
        )
    ),
    storage_root TEXT CHECK (storage_root IS NULL OR substr(storage_root, 1, 1) = '/'),
    staging_key TEXT CHECK (
        staging_key IS NULL OR (
            length(staging_key) > 0
            AND staging_key NOT IN ('.', '..')
            AND instr(staging_key, '/') = 0
        )
    ),
    staging_path TEXT CHECK (staging_path IS NULL OR substr(staging_path, 1, 1) = '/'),
    task_state TEXT CHECK (task_state IS NULL OR task_state IN ('failed', 'canceled')),
    task_state_version INTEGER CHECK (task_state_version IS NULL OR task_state_version >= 0),
    staging_existed INTEGER NOT NULL CHECK (staging_existed IN (0, 1)),
    staging_action TEXT NOT NULL CHECK (
        staging_action IN ('deleted', 'already_absent', 'preserved_shared', 'not_applicable')
    ),
    staging_bytes_deleted INTEGER NOT NULL DEFAULT 0 CHECK (staging_bytes_deleted >= 0),
    model_registration TEXT CHECK (
        model_registration IS NULL OR model_registration IN ('kept', 'removed', 'not_present')
    ),
    plan_digest TEXT NOT NULL CHECK (
        length(plan_digest) = 64
        AND plan_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    status TEXT NOT NULL CHECK (
        status IN ('prepared', 'deleting_files', 'files_deleted', 'committed', 'failed')
    ),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error_code TEXT,
    last_error_message TEXT,
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    completed_at TEXT,
    CHECK (
        (operation = 'task_delete' AND task_id IS NOT NULL
            AND task_state IS NOT NULL AND task_state_version IS NOT NULL
            AND model_registration IS NOT NULL)
        OR
        (operation = 'staging_gc' AND task_id IS NULL
            AND task_state IS NULL AND task_state_version IS NULL
            AND model_registration IS NULL AND storage_root IS NOT NULL
            AND staging_key IS NOT NULL AND staging_path IS NOT NULL)
    ),
    CHECK (
        (staging_path IS NULL AND storage_root IS NULL AND staging_key IS NULL
            AND staging_action = 'not_applicable' AND staging_bytes_deleted = 0)
        OR
        (staging_path IS NOT NULL AND storage_root IS NOT NULL AND staging_key IS NOT NULL
            AND staging_action <> 'not_applicable')
    ),
    CHECK (staging_action <> 'preserved_shared' OR staging_bytes_deleted = 0),
    CHECK ((status = 'committed') = (completed_at IS NOT NULL))
) STRICT;

CREATE UNIQUE INDEX uq_task_delete_intents_active_task
    ON task_delete_intents(task_id)
    WHERE task_id IS NOT NULL AND status <> 'committed';

CREATE UNIQUE INDEX uq_task_delete_intents_active_staging
    ON task_delete_intents(storage_root, staging_key)
    WHERE storage_root IS NOT NULL AND staging_key IS NOT NULL AND status <> 'committed';

CREATE UNIQUE INDEX uq_models_remote_identity
    ON models(source, namespace, repository, resolved_revision, canonical_storage_root)
    WHERE source IN ('huggingface', 'modelscope');

CREATE UNIQUE INDEX uq_models_local_external_identity
    ON models(normalized_name, content_digest, canonical_source_path, ownership)
    WHERE source = 'local' AND ownership = 'external';

CREATE UNIQUE INDEX uq_models_local_managed_identity
    ON models(normalized_name, content_digest, canonical_storage_root, ownership)
    WHERE source = 'local' AND ownership = 'managed';

CREATE UNIQUE INDEX uq_models_modelship_identity
    ON models(source_peer_id, normalized_name, content_digest, canonical_storage_root)
    WHERE source = 'modelship';

CREATE UNIQUE INDEX uq_tasks_one_active_acquisition
    ON tasks(model_id)
    WHERE model_id IS NOT NULL
      AND kind IN ('pull', 'import', 'receive')
      AND status IN (
          'queued', 'resolving', 'downloading', 'copying', 'receiving', 'verifying'
      );

CREATE UNIQUE INDEX uq_tasks_one_active_push_destination
    ON tasks(model_id, remote_peer_id)
    WHERE kind = 'push'
      AND status IN ('queued', 'resolving', 'uploading', 'committing');

CREATE UNIQUE INDEX uq_tasks_one_active_remote_operation
    ON tasks(operation_id)
    WHERE operation_id IS NOT NULL
      AND status IN (
          'queued', 'resolving', 'downloading', 'uploading', 'receiving',
          'committing', 'verifying'
      );

CREATE INDEX idx_models_visible_name
    ON models(normalized_name, created_at DESC, model_id DESC)
    WHERE state = 'ready' AND removed_at IS NULL AND superseded_at IS NULL;

CREATE INDEX idx_models_remote_lookup
    ON models(source, namespace, repository, resolved_revision, created_at DESC, model_id DESC);

CREATE INDEX idx_models_modelship_lookup
    ON models(source_peer_id, normalized_name, content_digest, created_at DESC, model_id DESC)
    WHERE source = 'modelship';

CREATE INDEX idx_models_state_list
    ON models(state, updated_at DESC, latest_task_id DESC)
    WHERE removed_at IS NULL AND superseded_at IS NULL;

CREATE INDEX idx_tasks_fifo ON tasks(status, created_at, task_id);
CREATE INDEX idx_tasks_model_history ON tasks(model_id, updated_at DESC, task_id DESC);
CREATE INDEX idx_tasks_status_list ON tasks(status, updated_at DESC, task_id DESC);
CREATE INDEX idx_task_events_sequence ON task_events(task_id, event_seq);
CREATE INDEX idx_task_requests_remote_target ON task_requests(
    json_extract(request_json, '$.model.source'),
    json_extract(request_json, '$.model.namespace'),
    json_extract(request_json, '$.model.repository'),
    json_extract(request_json, '$.model.revision'),
    json_extract(request_json, '$.resolved_revision')
);
CREATE INDEX idx_task_requests_local_target
    ON task_requests(json_extract(request_json, '$.name.normalized'));

CREATE VIEW visible_models AS
SELECT *
FROM models
WHERE state = 'ready' AND removed_at IS NULL AND superseded_at IS NULL;

CREATE VIEW listable_models AS
SELECT models.*
FROM models
WHERE models.superseded_at IS NULL
  AND (
      (models.state = 'ready' AND models.removed_at IS NULL)
      OR (
          models.removed_at IS NOT NULL
          AND EXISTS (
              SELECT 1
              FROM tasks
              WHERE tasks.model_id = models.model_id
                AND tasks.kind IN ('pull', 'import', 'receive')
                AND tasks.status IN (
                    'queued', 'resolving', 'downloading', 'copying', 'receiving', 'verifying'
                )
          )
      )
  );

CREATE TRIGGER models_identity_is_immutable
BEFORE UPDATE OF source, ownership, namespace, repository, normalized_name,
    resolved_revision, content_digest, canonical_storage_root, canonical_source_path,
    final_path, source_peer_id, source_ip_at_transfer, source_endpoint, remote_origin_json
ON models
WHEN NEW.source IS NOT OLD.source
  OR NEW.ownership IS NOT OLD.ownership
  OR NEW.namespace IS NOT OLD.namespace
  OR NEW.repository IS NOT OLD.repository
  OR NEW.normalized_name IS NOT OLD.normalized_name
  OR NEW.resolved_revision IS NOT OLD.resolved_revision
  OR NEW.content_digest IS NOT OLD.content_digest
  OR NEW.canonical_storage_root IS NOT OLD.canonical_storage_root
  OR NEW.canonical_source_path IS NOT OLD.canonical_source_path
  OR NEW.final_path IS NOT OLD.final_path
  OR NEW.source_peer_id IS NOT OLD.source_peer_id
  OR NEW.source_ip_at_transfer IS NOT OLD.source_ip_at_transfer
  OR NEW.source_endpoint IS NOT OLD.source_endpoint
  OR NEW.remote_origin_json IS NOT OLD.remote_origin_json
BEGIN
    SELECT RAISE(ABORT, 'model identity is immutable');
END;

CREATE TRIGGER tasks_identity_is_immutable
BEFORE UPDATE OF task_id, kind, parent_task_id, import_ownership, remote_peer_id, operation_id
ON tasks
WHEN NEW.task_id IS NOT OLD.task_id
  OR NEW.kind IS NOT OLD.kind
  OR NEW.parent_task_id IS NOT OLD.parent_task_id
  OR NEW.import_ownership IS NOT OLD.import_ownership
  OR NEW.remote_peer_id IS NOT OLD.remote_peer_id
  OR NEW.operation_id IS NOT OLD.operation_id
BEGIN
    SELECT RAISE(ABORT, 'task identity is immutable');
END;

CREATE TRIGGER tasks_model_binding_is_immutable
BEFORE UPDATE OF model_id
ON tasks
WHEN OLD.model_id IS NOT NULL AND NEW.model_id IS NOT OLD.model_id
BEGIN
    SELECT RAISE(ABORT, 'task model binding is immutable');
END;

CREATE TRIGGER tasks_status_transition_is_legal
BEFORE UPDATE OF status
ON tasks
WHEN NEW.status <> OLD.status
  AND NOT (
      (OLD.status = 'queued' AND NEW.status = 'resolving')
      OR (
          OLD.status = 'queued' AND NEW.status = 'downloading'
          AND OLD.kind = 'pull' AND OLD.remote_peer_id IS NULL
      )
      OR (OLD.status = 'resolving' AND NEW.status = 'downloading' AND OLD.kind = 'pull')
      OR (
          OLD.status = 'resolving' AND NEW.status = 'copying'
          AND OLD.kind = 'import' AND OLD.import_ownership = 'managed'
      )
      OR (OLD.status = 'resolving' AND NEW.status = 'uploading' AND OLD.kind = 'push')
      OR (OLD.status = 'queued' AND NEW.status = 'receiving' AND OLD.kind = 'receive')
      OR (
          OLD.status IN ('resolving', 'downloading', 'copying', 'receiving')
          AND NEW.status = 'verifying'
          AND OLD.kind IN ('pull', 'import', 'receive')
      )
      OR (OLD.status = 'uploading' AND NEW.status = 'committing' AND OLD.kind = 'push')
      OR (OLD.status = 'downloading' AND NEW.status = 'resolving' AND OLD.kind = 'pull')
      OR (
          OLD.status IN (
              'queued', 'resolving', 'downloading', 'copying', 'uploading',
              'receiving', 'committing', 'verifying'
          )
          AND NEW.status = 'failed'
      )
      OR (
          OLD.status IN (
              'queued', 'resolving', 'downloading', 'copying', 'uploading',
              'receiving', 'verifying'
          )
          AND NEW.status = 'canceled'
      )
      OR (OLD.status = 'verifying' AND NEW.status = 'completed' AND OLD.kind <> 'push')
      OR (OLD.status = 'committing' AND NEW.status = 'completed' AND OLD.kind = 'push')
      OR (
          OLD.status IN (
              'resolving', 'downloading', 'copying', 'uploading',
              'receiving', 'committing', 'verifying'
          )
          AND NEW.status = 'queued'
          AND (SELECT recovery_mode FROM registry_runtime WHERE singleton = 1) = 1
      )
  )
BEGIN
    SELECT RAISE(ABORT, 'illegal task status transition');
END;

CREATE TRIGGER task_requests_are_immutable
BEFORE UPDATE ON task_requests
BEGIN
    SELECT RAISE(ABORT, 'task request is immutable');
END;

CREATE TABLE remote_endpoints (
    endpoint_id TEXT PRIMARY KEY CHECK (
        length(endpoint_id) = 30
        AND substr(endpoint_id, 1, 4) = 'end_'
        AND substr(endpoint_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(endpoint_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    peer_node_id TEXT NOT NULL REFERENCES remote_peers(node_id) ON DELETE CASCADE,
    normalized_url TEXT NOT NULL CHECK (
        normalized_url GLOB 'https://*'
        AND length(substr(normalized_url, 9)) > 0
        AND instr(substr(normalized_url, 9), '/') = 0
        AND instr(normalized_url, '@') = 0
        AND instr(normalized_url, '?') = 0
        AND instr(normalized_url, '#') = 0
    ),
    preferred INTEGER NOT NULL DEFAULT 0 CHECK (preferred IN (0, 1)),
    trust_mode TEXT NOT NULL CHECK (trust_mode IN ('public_pki', 'private_ca', 'pinned_spki')),
    trust_ref TEXT,
    tls_spki_sha256 TEXT NOT NULL CHECK (
        length(tls_spki_sha256) = 64
        AND tls_spki_sha256 NOT GLOB '*[^0123456789abcdef]*'
    ),
    last_verified_ip TEXT,
    verified_at TEXT NOT NULL CHECK (length(verified_at) > 0),
    UNIQUE (peer_node_id, normalized_url),
    CHECK (
        (trust_mode = 'public_pki' AND trust_ref IS NULL)
        OR (trust_mode <> 'public_pki' AND trust_ref IS NOT NULL)
    )
) STRICT;

CREATE UNIQUE INDEX uq_remote_endpoints_preferred
    ON remote_endpoints(peer_node_id)
    WHERE preferred = 1;

CREATE TABLE server_settings (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    desired_running INTEGER NOT NULL CHECK (desired_running IN (0, 1)),
    host TEXT NOT NULL CHECK (length(host) > 0),
    port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
    foreground INTEGER NOT NULL DEFAULT 0 CHECK (foreground IN (0, 1)),
    key_generation INTEGER NOT NULL CHECK (key_generation >= 1),
    bootstrap_key_ref TEXT NOT NULL UNIQUE CHECK (length(bootstrap_key_ref) > 0),
    tls_mode TEXT NOT NULL CHECK (tls_mode IN ('self_signed', 'provided')),
    tls_cert_ref TEXT NOT NULL CHECK (length(tls_cert_ref) > 0),
    tls_key_ref TEXT NOT NULL CHECK (length(tls_key_ref) > 0),
    tls_spki_sha256 TEXT NOT NULL CHECK (
        length(tls_spki_sha256) = 64
        AND tls_spki_sha256 NOT GLOB '*[^0123456789abcdef]*'
    ),
    last_error_code TEXT,
    last_error_message TEXT,
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    CHECK ((last_error_code IS NULL) = (last_error_message IS NULL))
) STRICT;

CREATE TABLE server_sessions (
    session_id TEXT PRIMARY KEY CHECK (
        length(session_id) = 30
        AND substr(session_id, 1, 4) = 'ses_'
        AND substr(session_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(session_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    client_node_id TEXT NOT NULL REFERENCES remote_peers(node_id) ON DELETE RESTRICT,
    access_token_digest TEXT NOT NULL UNIQUE CHECK (
        length(access_token_digest) = 64
        AND access_token_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    revoke_token_digest TEXT NOT NULL UNIQUE CHECK (
        length(revoke_token_digest) = 64
        AND revoke_token_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    key_generation INTEGER NOT NULL CHECK (key_generation >= 1),
    expires_at TEXT NOT NULL CHECK (length(expires_at) > 0),
    revoked_at TEXT,
    created_at TEXT NOT NULL CHECK (length(created_at) > 0)
) STRICT;

CREATE INDEX idx_server_sessions_client
    ON server_sessions(client_node_id, expires_at, session_id);

CREATE TABLE client_sessions (
    peer_node_id TEXT NOT NULL REFERENCES remote_peers(node_id) ON DELETE CASCADE,
    session_id TEXT NOT NULL CHECK (
        length(session_id) = 30
        AND substr(session_id, 1, 4) = 'ses_'
        AND substr(session_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(session_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    access_credential_ref TEXT,
    revoke_credential_ref TEXT,
    expires_at TEXT NOT NULL CHECK (length(expires_at) > 0),
    local_generation INTEGER NOT NULL CHECK (local_generation >= 1),
    disabled INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0, 1)),
    revocation_state TEXT NOT NULL CHECK (
        revocation_state IN ('not_needed', 'pending', 'revoked', 'expired')
    ),
    next_retry_at TEXT,
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    PRIMARY KEY (peer_node_id, session_id),
    CHECK (
        (
            disabled = 0
            AND revocation_state = 'not_needed'
            AND access_credential_ref IS NOT NULL
            AND revoke_credential_ref IS NOT NULL
        ) OR (
            disabled = 1
            AND revocation_state = 'pending'
            AND access_credential_ref IS NULL
            AND revoke_credential_ref IS NOT NULL
        ) OR (
            disabled = 1
            AND revocation_state IN ('revoked', 'expired')
            AND access_credential_ref IS NULL
            AND revoke_credential_ref IS NULL
        )
    )
) STRICT;

CREATE TABLE export_sessions (
    export_id TEXT PRIMARY KEY CHECK (
        length(export_id) = 30
        AND substr(export_id, 1, 4) = 'exp_'
        AND substr(export_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(export_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    owner_node_id TEXT NOT NULL REFERENCES remote_peers(node_id) ON DELETE RESTRICT,
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 128),
    local_task_id TEXT CHECK (
        local_task_id IS NULL OR (
            length(local_task_id) = 30
            AND substr(local_task_id, 1, 4) = 'tsk_'
        )
    ),
    preparation_generation INTEGER NOT NULL CHECK (preparation_generation >= 1),
    source_model_id TEXT NOT NULL REFERENCES models(model_id) ON DELETE RESTRICT,
    state TEXT NOT NULL CHECK (state IN ('preparing', 'ready', 'failed', 'released')),
    content_digest TEXT CHECK (
        content_digest IS NULL OR (
            length(content_digest) = 64
            AND content_digest NOT GLOB '*[^0123456789abcdef]*'
        )
    ),
    file_count INTEGER CHECK (file_count IS NULL OR file_count BETWEEN 1 AND 100000),
    size_bytes INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
    staging_root TEXT CHECK (staging_root IS NULL OR substr(staging_root, 1, 1) = '/'),
    staging_key TEXT CHECK (staging_key IS NULL OR instr(staging_key, '/') = 0),
    progress_bytes INTEGER NOT NULL DEFAULT 0 CHECK (progress_bytes >= 0),
    progress_files INTEGER NOT NULL DEFAULT 0 CHECK (progress_files >= 0),
    lease_expires_at TEXT NOT NULL CHECK (length(lease_expires_at) > 0),
    error_code TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    UNIQUE (owner_node_id, idempotency_key),
    CHECK (
        (state = 'ready' AND content_digest IS NOT NULL AND file_count IS NOT NULL AND size_bytes IS NOT NULL)
        OR state <> 'ready'
    ),
    CHECK ((state = 'failed') = (error_code IS NOT NULL AND error_message IS NOT NULL))
) STRICT;

CREATE TABLE export_manifest_pages (
    export_id TEXT NOT NULL REFERENCES export_sessions(export_id) ON DELETE CASCADE,
    page_index INTEGER NOT NULL CHECK (page_index BETWEEN 0 AND 4294967295),
    page_digest TEXT NOT NULL CHECK (
        length(page_digest) = 64
        AND page_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    final_page INTEGER NOT NULL CHECK (final_page IN (0, 1)),
    item_count INTEGER NOT NULL CHECK (item_count BETWEEN 1 AND 256),
    PRIMARY KEY (export_id, page_index)
) STRICT;

CREATE TABLE export_files (
    export_id TEXT NOT NULL REFERENCES export_sessions(export_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL CHECK (file_index BETWEEN 0 AND 99999),
    relative_path TEXT NOT NULL CHECK (
        length(CAST(relative_path AS BLOB)) BETWEEN 1 AND 4096
        AND substr(relative_path, 1, 1) <> '/'
        AND relative_path NOT IN ('.', '..')
        AND relative_path NOT LIKE './%'
        AND relative_path NOT LIKE '../%'
        AND relative_path NOT LIKE '%/./%'
        AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/.'
        AND relative_path NOT LIKE '%/..'
        AND relative_path NOT LIKE '%//%'
    ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    sha256 TEXT NOT NULL CHECK (
        length(sha256) = 64 AND sha256 NOT GLOB '*[^0123456789abcdef]*'
    ),
    PRIMARY KEY (export_id, file_index),
    UNIQUE (export_id, relative_path)
) STRICT;

CREATE TABLE transfer_sessions (
    transfer_id TEXT PRIMARY KEY CHECK (
        length(transfer_id) = 30
        AND substr(transfer_id, 1, 4) = 'xfr_'
        AND substr(transfer_id, 5, 1) BETWEEN '0' AND '7'
        AND substr(transfer_id, 5) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    operation_id TEXT NOT NULL UNIQUE CHECK (
        length(operation_id) = 29
        AND substr(operation_id, 1, 3) = 'op_'
        AND substr(operation_id, 4, 1) BETWEEN '0' AND '7'
        AND substr(operation_id, 4) NOT GLOB '*[^0123456789ABCDEFGHJKMNPQRSTVWXYZ]*'
    ),
    owner_node_id TEXT NOT NULL REFERENCES remote_peers(node_id) ON DELETE RESTRICT,
    bound_session_id TEXT NOT NULL CHECK (length(bound_session_id) = 30),
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 128),
    display_name TEXT NOT NULL CHECK (length(display_name) BETWEEN 1 AND 128),
    normalized_name TEXT NOT NULL CHECK (length(normalized_name) BETWEEN 1 AND 128),
    content_digest TEXT NOT NULL CHECK (
        length(content_digest) = 64
        AND content_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    total_files INTEGER NOT NULL CHECK (total_files BETWEEN 1 AND 100000),
    total_size_bytes INTEGER NOT NULL CHECK (total_size_bytes >= 0),
    canonical_storage_root TEXT NOT NULL CHECK (substr(canonical_storage_root, 1, 1) = '/'),
    lifecycle_state TEXT NOT NULL CHECK (
        lifecycle_state IN (
            'awaiting_manifest', 'active', 'commit_decided',
            'completed', 'canceled', 'expired'
        )
    ),
    current_receive_task_id TEXT REFERENCES tasks(task_id) ON DELETE RESTRICT,
    manifest_pages_received INTEGER NOT NULL DEFAULT 0 CHECK (manifest_pages_received >= 0),
    reserved_payload_bytes INTEGER NOT NULL CHECK (reserved_payload_bytes >= 0),
    reserved_metadata_bytes INTEGER NOT NULL CHECK (
        reserved_metadata_bytes BETWEEN 1048576 AND 134217728
    ),
    commit_decided_at TEXT,
    receipt_model_id TEXT REFERENCES models(model_id) ON DELETE RESTRICT,
    receipt_task_id TEXT REFERENCES tasks(task_id) ON DELETE RESTRICT,
    receipt_committed_at TEXT,
    error_code TEXT,
    error_message TEXT,
    expires_at TEXT NOT NULL CHECK (length(expires_at) > 0),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0),
    UNIQUE (owner_node_id, idempotency_key),
    CHECK ((commit_decided_at IS NOT NULL) = (lifecycle_state IN ('commit_decided', 'completed'))),
    CHECK (
        (lifecycle_state = 'completed'
            AND receipt_model_id IS NOT NULL
            AND receipt_task_id IS NOT NULL
            AND receipt_committed_at IS NOT NULL)
        OR
        (lifecycle_state <> 'completed'
            AND receipt_model_id IS NULL
            AND receipt_task_id IS NULL
            AND receipt_committed_at IS NULL)
    ),
    CHECK ((error_code IS NULL) = (error_message IS NULL))
) STRICT;

CREATE INDEX idx_transfer_sessions_owner_state
    ON transfer_sessions(owner_node_id, lifecycle_state, updated_at, transfer_id);

CREATE TABLE transfer_manifest_pages (
    transfer_id TEXT NOT NULL REFERENCES transfer_sessions(transfer_id) ON DELETE CASCADE,
    page_index INTEGER NOT NULL CHECK (page_index BETWEEN 0 AND 4294967295),
    page_digest TEXT NOT NULL CHECK (
        length(page_digest) = 64
        AND page_digest NOT GLOB '*[^0123456789abcdef]*'
    ),
    final_page INTEGER NOT NULL CHECK (final_page IN (0, 1)),
    item_count INTEGER NOT NULL CHECK (item_count BETWEEN 1 AND 256),
    PRIMARY KEY (transfer_id, page_index)
) STRICT;

CREATE TABLE transfer_files (
    transfer_id TEXT NOT NULL REFERENCES transfer_sessions(transfer_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL CHECK (file_index BETWEEN 0 AND 99999),
    relative_path TEXT NOT NULL CHECK (
        length(CAST(relative_path AS BLOB)) BETWEEN 1 AND 4096
        AND substr(relative_path, 1, 1) <> '/'
        AND relative_path NOT IN ('.', '..')
        AND relative_path NOT LIKE './%'
        AND relative_path NOT LIKE '../%'
        AND relative_path NOT LIKE '%/./%'
        AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/.'
        AND relative_path NOT LIKE '%/..'
        AND relative_path NOT LIKE '%//%'
    ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    sha256 TEXT NOT NULL CHECK (
        length(sha256) = 64 AND sha256 NOT GLOB '*[^0123456789abcdef]*'
    ),
    durable_offset INTEGER NOT NULL DEFAULT 0 CHECK (
        durable_offset BETWEEN 0 AND size_bytes
    ),
    last_chunk_offset INTEGER,
    last_chunk_length INTEGER,
    last_chunk_sha256 TEXT,
    completed INTEGER NOT NULL DEFAULT 0 CHECK (completed IN (0, 1)),
    PRIMARY KEY (transfer_id, file_index),
    UNIQUE (transfer_id, relative_path),
    CHECK (
        (last_chunk_offset IS NULL AND last_chunk_length IS NULL AND last_chunk_sha256 IS NULL)
        OR (
            last_chunk_offset IS NOT NULL AND last_chunk_offset >= 0
            AND last_chunk_length IS NOT NULL AND last_chunk_length BETWEEN 1 AND 8388608
            AND last_chunk_sha256 IS NOT NULL AND length(last_chunk_sha256) = 64
        )
    ),
    CHECK (completed = 0 OR durable_offset = size_bytes)
) STRICT;
