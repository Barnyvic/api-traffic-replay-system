ALTER TABLE captures ADD COLUMN path TEXT NOT NULL DEFAULT '';
ALTER TABLE captures ADD COLUMN request_body_omitted VARCHAR(40);
ALTER TABLE captures ADD COLUMN response_body_omitted VARCHAR(40);

CREATE INDEX idx_captures_path          ON captures (path);
CREATE INDEX idx_captures_environment   ON captures (environment);
CREATE INDEX idx_captures_created_at_id ON captures (created_at DESC, id DESC);
