CREATE TABLE IF NOT EXISTS sandbox.e2b_sandboxes (
    sandbox_id           TEXT PRIMARY KEY REFERENCES sandbox.sandboxes(id) ON DELETE CASCADE,
    template_id          TEXT NOT NULL,
    alias                TEXT NOT NULL DEFAULT '',
    metadata             JSONB NOT NULL DEFAULT '{}'::jsonb,
    envd_access_token    TEXT NOT NULL DEFAULT '',
    traffic_access_token TEXT NOT NULL DEFAULT '',
    allow_public_traffic BOOLEAN NOT NULL DEFAULT TRUE,
    expires_at_ns        BIGINT NOT NULL,
    ephemeral_volume_id  TEXT NOT NULL DEFAULT '',
    created_at_ns        BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_e2b_sandboxes_expires_at
    ON sandbox.e2b_sandboxes (expires_at_ns);
