ALTER TABLE models ADD COLUMN removed_at TEXT
    CHECK (removed_at IS NULL OR length(removed_at) > 0);

CREATE INDEX idx_models_registered_updated
    ON models(updated_at DESC, model_id)
    WHERE removed_at IS NULL;
