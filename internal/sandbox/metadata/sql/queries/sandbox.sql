-- name: InsertInstance :one
INSERT INTO sandbox.instances (
    id,
    env_name,
    env_version,
    state,
    error_reason,
    vcpu,
    memory_mb,
    rootfs_size_bytes,
    env_json,
    metadata_json,
    created_at_ns,
    expires_at_ns,
    stopped_at_ns,
    network_json,
    host_ip,
    ttl_ns,
    idle_timeout_ns,
    access_token
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15,
    $16, $17, $18
)
RETURNING id, env_name, env_version, state, error_reason,
          vcpu, memory_mb, rootfs_size_bytes, env_json, metadata_json,
          created_at_ns, expires_at_ns, stopped_at_ns, network_json, host_ip,
          ttl_ns, idle_timeout_ns, access_token;

-- name: GetInstance :one
SELECT id, env_name, env_version, state, error_reason,
       vcpu, memory_mb, rootfs_size_bytes, env_json, metadata_json,
       created_at_ns, expires_at_ns, stopped_at_ns, network_json, host_ip,
       ttl_ns, idle_timeout_ns, access_token
FROM sandbox.instances
WHERE id = $1;

-- name: ListInstances :many
SELECT id, env_name, env_version, state, error_reason,
       vcpu, memory_mb, rootfs_size_bytes, env_json, metadata_json,
       created_at_ns, expires_at_ns, stopped_at_ns, network_json, host_ip,
       ttl_ns, idle_timeout_ns, access_token
FROM sandbox.instances
WHERE (cardinality(sqlc.arg(states)::TEXT[]) = 0 OR state = ANY(sqlc.arg(states)::TEXT[]))
  AND (sqlc.arg(env_name)::TEXT = '' OR env_name = sqlc.arg(env_name))
  AND metadata_json @> sqlc.arg(metadata_json)::JSONB
ORDER BY created_at_ns DESC, id ASC;

-- name: UpdateInstanceStateIfActive :exec
UPDATE sandbox.instances
SET state = $2,
    error_reason = $3,
    stopped_at_ns = $4
WHERE id = $1
  AND state IN ('starting', 'running');

-- name: UpdateInstanceNetwork :one
UPDATE sandbox.instances
SET network_json = $2
WHERE id = $1
  AND state IN ('starting', 'running')
RETURNING id, env_name, env_version, state, error_reason,
          vcpu, memory_mb, rootfs_size_bytes, env_json, metadata_json,
          created_at_ns, expires_at_ns, stopped_at_ns, network_json, host_ip,
          ttl_ns, idle_timeout_ns, access_token;

-- name: ReconcileStaleInstances :exec
UPDATE sandbox.instances
SET state = 'failed',
    error_reason = 'Crashed',
    stopped_at_ns = $1
WHERE state IN ('starting', 'running');

-- name: HasActiveEnv :one
SELECT EXISTS (
    SELECT 1
    FROM sandbox.instances
    WHERE env_name = sqlc.arg(env_name)
      AND (sqlc.arg(env_version)::TEXT = '' OR env_version = sqlc.arg(env_version))
      AND state IN ('starting', 'running')
) AS active;

-- name: GetIdempotentInstance :one
SELECT i.id, i.env_name, i.env_version, i.state, i.error_reason,
       i.vcpu, i.memory_mb, i.rootfs_size_bytes, i.env_json, i.metadata_json,
       i.created_at_ns, i.expires_at_ns, i.stopped_at_ns, i.network_json, i.host_ip,
       i.ttl_ns, i.idle_timeout_ns, i.access_token
FROM sandbox.idempotency_keys k
JOIN sandbox.instances i ON i.id = k.sandbox_id
WHERE k.idempotency_key = $1
  AND k.expires_at_ns > $2;

-- name: UpsertIdempotencyKey :execrows
INSERT INTO sandbox.idempotency_keys (idempotency_key, sandbox_id, expires_at_ns)
VALUES ($1, $2, $3)
ON CONFLICT (idempotency_key) DO UPDATE
SET sandbox_id = EXCLUDED.sandbox_id,
    expires_at_ns = EXCLUDED.expires_at_ns
WHERE sandbox.idempotency_keys.expires_at_ns <= $4;

-- name: UpsertSSHKey :one
INSERT INTO sandbox.ssh_keys (id, sandbox_id, fingerprint, public_key, created_at_ns)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (sandbox_id, fingerprint) DO UPDATE
SET public_key = EXCLUDED.public_key
RETURNING id, sandbox_id, fingerprint, public_key, created_at_ns;

-- name: ListSSHKeys :many
SELECT id, sandbox_id, fingerprint, public_key, created_at_ns
FROM sandbox.ssh_keys
WHERE sandbox_id = $1
ORDER BY created_at_ns ASC, id ASC;

-- name: DeleteSSHKey :execrows
DELETE FROM sandbox.ssh_keys
WHERE sandbox_id = $1 AND id = $2;
