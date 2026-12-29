-- name: UpsertRef :exec
INSERT INTO layer.refs (
    ref,
    digest,
    updated_at_ns
) VALUES (
    $1, $2, $3
)
ON CONFLICT (ref) DO UPDATE
SET digest = EXCLUDED.digest,
    updated_at_ns = EXCLUDED.updated_at_ns;

-- name: GetRef :one
SELECT
    ref,
    digest,
    updated_at_ns
FROM layer.refs
WHERE ref = $1;

-- name: ListRefs :many
SELECT
    ref,
    digest,
    updated_at_ns
FROM layer.refs
ORDER BY ref ASC;

-- name: ListRefsByDigest :many
SELECT ref
FROM layer.refs
WHERE digest = $1
ORDER BY ref ASC;

-- name: CountRefsByDigest :one
SELECT COUNT(*)
FROM layer.refs
WHERE digest = $1;

-- name: DeleteRef :execrows
DELETE FROM layer.refs
WHERE ref = $1;
