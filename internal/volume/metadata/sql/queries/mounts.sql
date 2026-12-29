-- name: DeleteExpiredMounts :many
DELETE FROM volume.mounts
WHERE expires_at_ns <= sqlc.arg(now_ns)
RETURNING pinned_tree_id;

-- name: InsertMount :one
INSERT INTO volume.mounts (
    id, volume_id, branch, commit_id, mode, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, pinned_tree_id
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10
)
RETURNING
    id, volume_id, branch, commit_id, mode, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, pinned_tree_id;

-- name: GetMount :one
SELECT
    id, volume_id, branch, commit_id, mode, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, pinned_tree_id
FROM volume.mounts
WHERE id = $1;

-- name: HeartbeatMount :one
UPDATE volume.mounts
SET heartbeat_at_ns = sqlc.arg(now_ns),
    expires_at_ns = sqlc.arg(expires_at_ns)
WHERE id = sqlc.arg(id) AND expires_at_ns > sqlc.arg(now_ns)
RETURNING
    id, volume_id, branch, commit_id, mode, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, pinned_tree_id;

-- name: DeleteMount :one
DELETE FROM volume.mounts
WHERE id = $1
RETURNING pinned_tree_id;

-- name: ListActiveVolumeMounts :many
SELECT
    id, volume_id, branch, commit_id, mode, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, pinned_tree_id
FROM volume.mounts
WHERE volume_id = $1 AND expires_at_ns > sqlc.arg(now_ns)
ORDER BY created_at_ns ASC, id ASC;

-- name: GetActiveBranchRWMount :one
SELECT
    id, volume_id, branch, commit_id, mode, holder_id,
    created_at_ns, heartbeat_at_ns, expires_at_ns, pinned_tree_id
FROM volume.mounts
WHERE volume_id = $1 AND branch = $2 AND mode = 'rw' AND expires_at_ns > sqlc.arg(now_ns);

-- name: CountActiveVolumeMounts :one
SELECT COUNT(*)
FROM volume.mounts
WHERE volume_id = $1 AND expires_at_ns > sqlc.arg(now_ns);

-- name: CountActiveBranchMounts :one
SELECT COUNT(*)
FROM volume.mounts
WHERE volume_id = $1 AND branch = $2 AND expires_at_ns > sqlc.arg(now_ns);

-- name: CountActiveMountsByPinnedTree :one
SELECT COUNT(*)
FROM volume.mounts
WHERE pinned_tree_id = $1 AND expires_at_ns > sqlc.arg(now_ns);

-- name: IsTreeReferenced :one
SELECT (
    EXISTS (SELECT 1 FROM volume.commits WHERE tree_id = sqlc.arg(tree_id))
    OR EXISTS (SELECT 1 FROM volume.branches WHERE upper_tree_id = sqlc.arg(tree_id))
    OR EXISTS (
        SELECT 1
        FROM volume.mounts
        WHERE pinned_tree_id = sqlc.arg(tree_id)
          AND expires_at_ns > sqlc.arg(now_ns)
    )
)::boolean AS referenced;
