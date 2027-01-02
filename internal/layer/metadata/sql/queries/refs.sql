-- name: UpsertRef :exec
INSERT INTO layer.refs (
    ref,
    os,
    arch,
    digest,
    updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5
)
ON CONFLICT (ref, os, arch) DO UPDATE
SET digest = EXCLUDED.digest,
    updated_at_ns = EXCLUDED.updated_at_ns;

-- name: ListRefsByRef :many
SELECT os, arch, digest
FROM layer.refs
WHERE ref = $1
ORDER BY os ASC, arch ASC;

-- name: ListRefs :many
SELECT DISTINCT ref, digest
FROM layer.refs
ORDER BY ref ASC;

-- name: ListRefsByDigest :many
SELECT DISTINCT ref
FROM layer.refs
WHERE digest = $1
ORDER BY ref ASC;

-- name: CountRefsByDigest :one
SELECT COUNT(*)
FROM layer.refs
WHERE digest = $1;

-- name: DeleteRefByPlatform :execrows
DELETE FROM layer.refs
WHERE ref = $1 AND os = $2 AND arch = $3;

-- name: DeleteRefAllPlatforms :execrows
DELETE FROM layer.refs
WHERE ref = $1;

-- name: DeleteRefsByPrefix :execrows
DELETE FROM layer.refs
WHERE starts_with(ref, $1::text);
