-- name: InsertPolicy :one
INSERT INTO egress.policies (
    id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
)
RETURNING id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns;

-- name: GetPolicy :one
SELECT id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
FROM egress.policies
WHERE id = $1;

-- name: ListPolicies :many
SELECT id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
FROM egress.policies
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdatePolicy :one
UPDATE egress.policies
SET name = sqlc.arg(name),
    default_action = sqlc.arg(default_action),
    allow_domains = sqlc.arg(allow_domains),
    deny_domains = sqlc.arg(deny_domains),
    allow_cidrs = sqlc.arg(allow_cidrs),
    deny_cidrs = sqlc.arg(deny_cidrs),
    allowed_ports = sqlc.arg(allowed_ports),
    deny_private_ips = sqlc.arg(deny_private_ips),
    updated_at_ns = sqlc.arg(updated_at_ns)
WHERE id = sqlc.arg(id)
RETURNING id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns;

-- name: DeletePolicy :execrows
DELETE FROM egress.policies
WHERE id = $1;

-- name: BindPolicySecret :exec
INSERT INTO egress.policy_secrets (policy_id, secret_id, created_at_ns)
VALUES ($1, $2, $3)
ON CONFLICT (policy_id, secret_id) DO NOTHING;

-- name: UnbindPolicySecret :execrows
DELETE FROM egress.policy_secrets
WHERE policy_id = $1 AND secret_id = $2;

-- ListPolicySecretIDs orders by secret_id ASC for deterministic policy display.
-- Unlike ListPolicySecrets, which orders by secret creation time for runtime
-- injection evaluation, this query returns only bound IDs.
-- name: ListPolicySecretIDs :many
SELECT secret_id
FROM egress.policy_secrets
WHERE policy_id = $1
ORDER BY secret_id ASC;

-- ListAllPolicySecretIDs returns all policy-to-secret bindings grouped by
-- policy_id ASC, secret_id ASC to avoid N+1 queries in ListPolicies.
-- name: ListAllPolicySecretIDs :many
SELECT policy_id, secret_id
FROM egress.policy_secrets
ORDER BY policy_id ASC, secret_id ASC;

-- ListPolicySecrets orders bound secrets by secret created_at_ns ASC, id ASC
-- for deterministic runtime secret injection order.
-- name: ListPolicySecrets :many
SELECT s.id, s.name, s.placeholder, s.ciphertext, s.nonce,
    s.allowed_hosts, s.header_names, s.created_at_ns, s.updated_at_ns
FROM egress.secrets s
JOIN egress.policy_secrets ps ON ps.secret_id = s.id
WHERE ps.policy_id = $1
ORDER BY s.created_at_ns ASC, s.id ASC;
