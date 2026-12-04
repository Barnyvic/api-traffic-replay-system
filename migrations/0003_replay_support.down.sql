DROP INDEX IF EXISTS idx_replay_jobs_environment;
ALTER TABLE replay_results DROP COLUMN IF EXISTS completed_at;
ALTER TABLE replay_results DROP COLUMN IF EXISTS started_at;
ALTER TABLE replay_results DROP COLUMN IF EXISTS response_body_omitted;
ALTER TABLE replay_jobs DROP COLUMN IF EXISTS error_message;
ALTER TABLE environments DROP COLUMN IF EXISTS updated_at;
ALTER TABLE environments DROP COLUMN IF EXISTS allowed_methods;
ALTER TABLE environments DROP COLUMN IF EXISTS production;
ALTER TABLE environments DROP COLUMN IF EXISTS allow_internal;
