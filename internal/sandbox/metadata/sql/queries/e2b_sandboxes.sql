-- name: UpsertE2BSandbox :one
INSERT INTO sandbox.e2b_sandboxes (
    sandbox_id, template_id, alias, metadata,
    envd_access_token, traffic_access_token, allow_public_traffic,
    expires_at_ns, ephemeral_volume_id, created_at_ns
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7,
    $8, $9, $10
)
ON CONFLICT (sandbox_id) DO UPDATE SET
    template_id = EXCLUDED.template_id,
    alias = EXCLUDED.alias,
    metadata = EXCLUDED.metadata,
    envd_access_token = EXCLUDED.envd_access_token,
    traffic_access_token = EXCLUDED.traffic_access_token,
    allow_public_traffic = EXCLUDED.allow_public_traffic,
    expires_at_ns = EXCLUDED.expires_at_ns,
    ephemeral_volume_id = EXCLUDED.ephemeral_volume_id,
    created_at_ns = EXCLUDED.created_at_ns
RETURNING sandbox_id, template_id, alias, metadata,
    envd_access_token, traffic_access_token, allow_public_traffic,
    expires_at_ns, ephemeral_volume_id, created_at_ns;

-- name: GetE2BSandbox :one
SELECT e.sandbox_id, e.template_id, e.alias, e.metadata,
    e.envd_access_token, e.traffic_access_token, e.allow_public_traffic,
    e.expires_at_ns, e.ephemeral_volume_id, e.created_at_ns,
    s.status, s.vcpu_count, s.mem_size_mib
FROM sandbox.e2b_sandboxes e
JOIN sandbox.sandboxes s ON s.id = e.sandbox_id
WHERE e.sandbox_id = $1;

-- name: ListE2BSandboxes :many
SELECT e.sandbox_id, e.template_id, e.alias, e.metadata,
    e.envd_access_token, e.traffic_access_token, e.allow_public_traffic,
    e.expires_at_ns, e.ephemeral_volume_id, e.created_at_ns,
    s.status, s.vcpu_count, s.mem_size_mib
FROM sandbox.e2b_sandboxes e
JOIN sandbox.sandboxes s ON s.id = e.sandbox_id
ORDER BY e.created_at_ns DESC, e.sandbox_id ASC;

-- name: UpdateE2BSandboxExpiry :execrows
UPDATE sandbox.e2b_sandboxes
SET expires_at_ns = $2
WHERE sandbox_id = $1;

-- name: ListExpiredE2BSandboxes :many
SELECT e.sandbox_id, e.template_id, e.alias, e.metadata,
    e.envd_access_token, e.traffic_access_token, e.allow_public_traffic,
    e.expires_at_ns, e.ephemeral_volume_id, e.created_at_ns,
    s.status, s.vcpu_count, s.mem_size_mib
FROM sandbox.e2b_sandboxes e
JOIN sandbox.sandboxes s ON s.id = e.sandbox_id
WHERE e.expires_at_ns <= $1
ORDER BY e.expires_at_ns ASC, e.sandbox_id ASC;

-- name: DeleteE2BSandbox :execrows
DELETE FROM sandbox.e2b_sandboxes
WHERE sandbox_id = $1;
