ALTER TABLE sandbox.instances
    ADD COLUMN access_token TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS sandbox.ssh_keys (
    id            TEXT PRIMARY KEY,
    sandbox_id    TEXT NOT NULL REFERENCES sandbox.instances(id) ON DELETE CASCADE,
    fingerprint   TEXT NOT NULL,
    public_key    TEXT NOT NULL,
    created_at_ns BIGINT NOT NULL,
    UNIQUE (sandbox_id, fingerprint)
);
