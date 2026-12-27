-- name: InsertSecret :one
INSERT INTO egress.secrets (
    id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9
)
RETURNING id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns;

-- name: GetSecret :one
SELECT id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
FROM egress.secrets
WHERE id = $1;

-- name: ListSecrets :many
SELECT id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
FROM egress.secrets
ORDER BY created_at_ns ASC, id ASC;

-- UpdateSecret atomically updates secret metadata and optionally rotates
-- ciphertext/nonce when non-NULL values are supplied.
-- name: UpdateSecret :one
UPDATE egress.secrets
SET name = sqlc.arg(name),
    placeholder = sqlc.arg(placeholder),
    ciphertext = COALESCE(sqlc.narg(ciphertext), ciphertext),
    nonce = COALESCE(sqlc.narg(nonce), nonce),
    allowed_hosts = sqlc.arg(allowed_hosts),
    header_names = sqlc.arg(header_names),
    updated_at_ns = sqlc.arg(updated_at_ns)
WHERE id = sqlc.arg(id)
RETURNING id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns;

-- name: DeleteSecret :execrows
DELETE FROM egress.secrets
WHERE id = $1;
