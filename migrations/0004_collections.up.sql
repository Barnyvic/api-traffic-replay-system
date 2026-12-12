CREATE TABLE collections (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        VARCHAR(100) NOT NULL,
    description TEXT,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX idx_collections_name_lower ON collections (lower(name));

CREATE TABLE collection_captures (
    collection_id UUID        NOT NULL REFERENCES collections (id) ON DELETE CASCADE,
    capture_id    UUID        NOT NULL REFERENCES captures (id) ON DELETE CASCADE,
    added_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (collection_id, capture_id)
);
CREATE INDEX idx_collection_captures_capture ON collection_captures (capture_id);

-- a replay job can now cover a whole collection, in order (SEQUENTIAL) or in parallel (CONCURRENT)
ALTER TABLE replay_jobs ADD COLUMN collection_id UUID REFERENCES collections (id) ON DELETE SET NULL;
ALTER TABLE replay_jobs ADD COLUMN mode VARCHAR(12) NOT NULL DEFAULT 'SINGLE'
    CHECK (mode IN ('SINGLE','SEQUENTIAL','CONCURRENT'));
ALTER TABLE replay_jobs ADD COLUMN skipped_requests INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_replay_jobs_collection ON replay_jobs (collection_id);

-- the replay order of a result within its job
ALTER TABLE replay_results ADD COLUMN position INTEGER NOT NULL DEFAULT 0;
