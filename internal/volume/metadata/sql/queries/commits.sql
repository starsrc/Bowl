-- name: InsertCommit :one
INSERT INTO volume.commits (
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10
)
RETURNING
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns;

-- name: GetCommit :one
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns
FROM volume.commits
WHERE volume_id = $1 AND id = $2;

-- name: ListVolumeCommits :many
SELECT
    id, volume_id, layer_id, parent_ids, merged_subpath,
    message, author, snapshot_bytes, snapshot_files, created_at_ns
FROM volume.commits
WHERE volume_id = $1
ORDER BY created_at_ns ASC, id ASC;

-- name: ListVolumeLayersForReclaim :many
SELECT layers.layer_id FROM (
    SELECT c.layer_id AS layer_id
    FROM volume.commits c
    WHERE c.volume_id = sqlc.arg(volume_id)
    UNION
    SELECT b.upper_layer_id AS layer_id
    FROM volume.branches b
    WHERE b.volume_id = sqlc.arg(volume_id) AND b.upper_layer_id <> ''
    UNION
    SELECT m.staging_layer_id AS layer_id
    FROM volume.mounts m
    WHERE m.volume_id = sqlc.arg(volume_id) AND m.staging_layer_id <> ''
    UNION
    SELECT m.pinned_layer_id AS layer_id
    FROM volume.mounts m
    WHERE m.volume_id = sqlc.arg(volume_id) AND m.pinned_layer_id <> ''
) AS layers
ORDER BY layers.layer_id ASC;

-- DeleteUnreachableCommits removes commits not reachable from any branch head
-- or mounted commit in the volume and returns their layer IDs in deterministic
-- order. Callers must hold GetVolumeForUpdate in the enclosing transaction.
-- UNION (rather than UNION ALL) deduplicates diamonds and guards against cyclic
-- parent links.
-- name: DeleteUnreachableCommits :many
WITH RECURSIVE roots AS (
    SELECT b.commit_id
    FROM volume.branches b
    WHERE b.volume_id = sqlc.arg(volume_id)
    UNION
    SELECT m.commit_id
    FROM volume.mounts m
    WHERE m.volume_id = sqlc.arg(volume_id)
      AND m.commit_id IS NOT NULL
),
walk AS (
    SELECT c.id, c.parent_ids
    FROM volume.commits c
    JOIN roots r ON r.commit_id = c.id
    WHERE c.volume_id = sqlc.arg(volume_id)
    UNION
    SELECT p.id, p.parent_ids
    FROM volume.commits p
    JOIN walk w ON p.id = ANY(w.parent_ids)
    WHERE p.volume_id = sqlc.arg(volume_id)
),
deleted AS (
    DELETE FROM volume.commits c
    WHERE c.volume_id = sqlc.arg(volume_id)
      AND NOT EXISTS (
          SELECT 1
          FROM walk w
          WHERE w.id = c.id
      )
    RETURNING c.layer_id
)
SELECT layer_id
FROM deleted
ORDER BY layer_id ASC;
