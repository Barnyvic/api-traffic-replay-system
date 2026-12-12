ALTER TABLE replay_results DROP COLUMN IF EXISTS position;
DROP INDEX IF EXISTS idx_replay_jobs_collection;
ALTER TABLE replay_jobs DROP COLUMN IF EXISTS skipped_requests;
ALTER TABLE replay_jobs DROP COLUMN IF EXISTS mode;
ALTER TABLE replay_jobs DROP COLUMN IF EXISTS collection_id;
DROP TABLE IF EXISTS collection_captures;
DROP TABLE IF EXISTS collections;
