ALTER TABLE sandbox.instances
    ADD COLUMN on_timeout TEXT NOT NULL DEFAULT 'kill',
    ADD COLUMN auto_resume BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN paused_at_ns BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN pause_kernel_id TEXT NOT NULL DEFAULT '';

DROP INDEX IF EXISTS sandbox.idx_sandbox_instances_env_state;
CREATE INDEX idx_sandbox_instances_env_state
    ON sandbox.instances (env_name, env_version)
    WHERE state IN ('starting', 'running', 'pausing', 'paused', 'resuming');
