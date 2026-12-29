-- name: UpsertComposeCache :exec
INSERT INTO layer.compose_cache (
    stack_digest,
    parent_digest,
    tree_id,
    usage_bytes,
    usage_files,
    runtime_json,
    detected_abi,
    created_at_ns,
    last_used_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9
)
ON CONFLICT (stack_digest) DO UPDATE
SET last_used_at_ns = EXCLUDED.last_used_at_ns;

-- name: GetComposeCache :one
SELECT
    stack_digest,
    parent_digest,
    tree_id,
    usage_bytes,
    usage_files,
    runtime_json,
    detected_abi,
    created_at_ns,
    last_used_at_ns
FROM layer.compose_cache
WHERE stack_digest = $1;

-- name: GetComposeCacheByDigests :many
SELECT
    stack_digest,
    parent_digest,
    tree_id,
    usage_bytes,
    usage_files,
    runtime_json,
    detected_abi,
    created_at_ns,
    last_used_at_ns
FROM layer.compose_cache
WHERE stack_digest = ANY($1::text[]);

-- name: TouchComposeCache :exec
UPDATE layer.compose_cache
SET last_used_at_ns = $2
WHERE stack_digest = $1;

-- name: ListComposeCacheLRU :many
SELECT
    stack_digest,
    parent_digest,
    tree_id,
    usage_bytes,
    usage_files,
    runtime_json,
    detected_abi,
    created_at_ns,
    last_used_at_ns
FROM layer.compose_cache
ORDER BY last_used_at_ns ASC, stack_digest ASC;

-- name: DeleteComposeCache :execrows
DELETE FROM layer.compose_cache
WHERE stack_digest = $1;
