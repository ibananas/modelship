ALTER TABLE models ADD COLUMN content_digest_kind TEXT
    CHECK (content_digest_kind IS NULL OR content_digest_kind = 'sha256');
ALTER TABLE models ADD COLUMN content_digest TEXT
    CHECK (content_digest IS NULL OR length(content_digest) = 64);

UPDATE models
SET content_digest_kind = 'sha256',
    content_digest = substr(resolved_revision, 8)
WHERE actual_source = 'local'
  AND length(resolved_revision) = 71
  AND substr(resolved_revision, 1, 7) = 'sha256-';

CREATE TABLE import_jobs (
    task_id TEXT PRIMARY KEY REFERENCES pull_tasks(task_id) ON DELETE CASCADE,
    source_path TEXT NOT NULL CHECK (substr(source_path, 1, 1) = '/'),
    storage_root TEXT NOT NULL CHECK (substr(storage_root, 1, 1) = '/'),
    copy_mode INTEGER NOT NULL CHECK (copy_mode IN (0, 1)),
    force_replace INTEGER NOT NULL CHECK (force_replace IN (0, 1))
) STRICT;
