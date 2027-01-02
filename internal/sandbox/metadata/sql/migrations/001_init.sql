CREATE SCHEMA IF NOT EXISTS sandbox;

CREATE TABLE IF NOT EXISTS sandbox.instances (
    id                TEXT PRIMARY KEY,
    env_name          TEXT NOT NULL,
    env_version       TEXT NOT NULL,
    state             TEXT NOT NULL,
    error_reason      TEXT NOT NULL DEFAULT '',
    vcpu              INT NOT NULL CHECK (vcpu > 0),
    memory_mb         INT NOT NULL CHECK (memory_mb > 0),
    rootfs_size_bytes BIGINT NOT NULL CHECK (rootfs_size_bytes > 0),
    env_json          JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at_ns     BIGINT NOT NULL,
    expires_at_ns     BIGINT NOT NULL,
    stopped_at_ns     BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_sandbox_instances_env_state
    ON sandbox.instances (env_name, env_version)
    WHERE state IN ('starting', 'running');

CREATE TABLE IF NOT EXISTS sandbox.idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    sandbox_id      TEXT NOT NULL REFERENCES sandbox.instances(id) ON DELETE CASCADE,
    expires_at_ns   BIGINT NOT NULL
);
