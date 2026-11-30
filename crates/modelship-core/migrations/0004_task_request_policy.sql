ALTER TABLE pull_tasks ADD COLUMN requested_revision TEXT;
ALTER TABLE pull_tasks ADD COLUMN requested_sources_json TEXT
    CHECK (requested_sources_json IS NULL OR json_valid(requested_sources_json));

UPDATE pull_tasks
SET requested_revision = (
        SELECT model.requested_revision FROM models model WHERE model.model_id = pull_tasks.model_id
    ),
    requested_sources_json = (
        SELECT model.requested_sources_json FROM models model WHERE model.model_id = pull_tasks.model_id
    );
