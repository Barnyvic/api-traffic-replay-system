ALTER TABLE environments ADD COLUMN allow_internal   BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE environments ADD COLUMN production       BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE environments ADD COLUMN allowed_methods  TEXT[]  NOT NULL DEFAULT '{GET,HEAD,OPTIONS}';
ALTER TABLE environments ADD COLUMN updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE replay_jobs ADD COLUMN error_message TEXT;

ALTER TABLE replay_results ADD COLUMN response_body_omitted VARCHAR(40);
ALTER TABLE replay_results ADD COLUMN started_at   TIMESTAMPTZ;
ALTER TABLE replay_results ADD COLUMN completed_at TIMESTAMPTZ;

CREATE INDEX idx_replay_jobs_environment ON replay_jobs (environment_id);
CREATE UNIQUE INDEX idx_environments_name_lower ON environments (lower(name));
