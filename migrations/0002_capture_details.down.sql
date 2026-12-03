DROP INDEX IF EXISTS idx_captures_created_at_id;
DROP INDEX IF EXISTS idx_captures_environment;
DROP INDEX IF EXISTS idx_captures_path;
ALTER TABLE captures DROP COLUMN IF EXISTS response_body_omitted;
ALTER TABLE captures DROP COLUMN IF EXISTS request_body_omitted;
ALTER TABLE captures DROP COLUMN IF EXISTS path;
