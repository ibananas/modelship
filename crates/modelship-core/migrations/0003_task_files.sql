ALTER TABLE pull_tasks ADD COLUMN resolved_revision TEXT;
ALTER TABLE pull_tasks ADD COLUMN final_path TEXT;

UPDATE pull_tasks
SET resolved_revision = (
        SELECT model.resolved_revision FROM models model WHERE model.model_id = pull_tasks.model_id
    ),
    final_path = (
        SELECT model.final_path FROM models model WHERE model.model_id = pull_tasks.model_id
    );

CREATE TABLE task_files (
    task_id TEXT NOT NULL REFERENCES pull_tasks(task_id) ON DELETE CASCADE,
    relative_path TEXT NOT NULL CHECK (
        length(relative_path) > 0
        AND substr(relative_path, 1, 1) <> '/'
        AND relative_path NOT LIKE '../%'
        AND relative_path NOT LIKE '%/../%'
        AND relative_path NOT LIKE '%/..'
        AND relative_path <> '..'
    ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    checksum_kind TEXT NOT NULL CHECK (checksum_kind IN ('sha256', 'md5', 'none')),
    checksum_value TEXT,
    source_etag TEXT,
    PRIMARY KEY (task_id, relative_path),
    CHECK (
        (checksum_kind = 'none' AND checksum_value IS NULL)
        OR (checksum_kind <> 'none' AND checksum_value IS NOT NULL)
    )
) STRICT;

INSERT INTO task_files (
    task_id, relative_path, size_bytes, checksum_kind, checksum_value, source_etag
)
SELECT
    task.task_id, file.relative_path, file.size_bytes, file.checksum_kind,
    file.checksum_value, file.source_etag
FROM pull_tasks task
JOIN model_files file ON file.model_id = task.model_id;
