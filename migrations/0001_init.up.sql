-- Columns beyond the PRD's tables (needed by its requirements): captures.redacted, captures.body_truncated,
-- replay_jobs.options, replay_jobs.created_at, replay_results.status, replay_results.target_url,
-- replay_results.attempt_count.

CREATE TABLE environments (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name           VARCHAR(100) NOT NULL UNIQUE,
    base_url       TEXT         NOT NULL,
    -- a reference to a secret store entry, never the credential itself
    credential_ref VARCHAR(255),
    -- disabled by default so production can never be a replay target by accident
    enabled        BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE captures (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name      VARCHAR(100) NOT NULL,
    environment       VARCHAR(100) NOT NULL,
    method            VARCHAR(16)  NOT NULL,
    url               TEXT         NOT NULL,
    request_headers   JSONB        NOT NULL DEFAULT '{}'::jsonb,
    request_body      JSONB,
    response_status   INTEGER      NOT NULL,
    response_headers  JSONB        NOT NULL DEFAULT '{}'::jsonb,
    response_body     JSONB,
    duration_ms       BIGINT       NOT NULL,
    request_id        VARCHAR(100),
    redaction_version VARCHAR(50)  NOT NULL,
    redacted          BOOLEAN      NOT NULL DEFAULT TRUE,
    body_truncated    BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_captures_created_at      ON captures (created_at DESC);
CREATE INDEX idx_captures_service_name    ON captures (service_name);
CREATE INDEX idx_captures_method          ON captures (method);
CREATE INDEX idx_captures_response_status ON captures (response_status);
CREATE INDEX idx_captures_request_id      ON captures (request_id);

CREATE TABLE replay_jobs (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    environment_id     UUID        NOT NULL REFERENCES environments (id),
    status             VARCHAR(30) NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED','RUNNING','COMPLETED','PARTIALLY_COMPLETED','FAILED','CANCELLED')),
    concurrency        INTEGER     NOT NULL DEFAULT 1 CHECK (concurrency >= 1),
    total_requests     INTEGER     NOT NULL DEFAULT 0,
    completed_requests INTEGER     NOT NULL DEFAULT 0,
    failed_requests    INTEGER     NOT NULL DEFAULT 0,
    options            JSONB       NOT NULL DEFAULT '{}'::jsonb,
    started_at         TIMESTAMPTZ,
    completed_at       TIMESTAMPTZ,
    created_by         UUID,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_replay_jobs_status     ON replay_jobs (status);
CREATE INDEX idx_replay_jobs_created_at ON replay_jobs (created_at DESC);

CREATE TABLE replay_results (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    replay_job_id     UUID        NOT NULL REFERENCES replay_jobs (id) ON DELETE CASCADE,
    capture_id        UUID        NOT NULL REFERENCES captures (id),
    status            VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','TIMED_OUT','SKIPPED')),
    target_url        TEXT,
    status_code       INTEGER,
    response_headers  JSONB,
    response_body     JSONB,
    duration_ms       BIGINT,
    comparison_status VARCHAR(20)
        CHECK (comparison_status IN ('MATCH','MISMATCH','NOT_COMPARABLE','ERROR')),
    differences       JSONB,
    error_message     TEXT,
    attempt_count     INTEGER     NOT NULL DEFAULT 1,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_replay_results_job     ON replay_results (replay_job_id);
CREATE INDEX idx_replay_results_capture ON replay_results (capture_id);
