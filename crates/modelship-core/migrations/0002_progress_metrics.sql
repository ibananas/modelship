ALTER TABLE pull_tasks ADD COLUMN speed_bytes_per_second INTEGER
    CHECK (speed_bytes_per_second IS NULL OR speed_bytes_per_second >= 0);
ALTER TABLE pull_tasks ADD COLUMN eta_seconds INTEGER
    CHECK (eta_seconds IS NULL OR eta_seconds >= 0);
