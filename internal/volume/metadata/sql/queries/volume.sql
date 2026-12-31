-- name: UpsertTreeNode :one
INSERT INTO volume.tree_nodes (
    hash, ref_count, subtree_bytes, subtree_files, entries, child_hashes, object_keys
) VALUES (
    $1, 1, $2, $3, $4, $5, $6
)
ON CONFLICT (hash) DO UPDATE
SET ref_count = volume.tree_nodes.ref_count + 1
RETURNING (xmax = 0)::boolean AS inserted;

-- name: GetTreeNode :one
SELECT hash, ref_count, subtree_bytes, subtree_files, entries, child_hashes, object_keys
FROM volume.tree_nodes
WHERE hash = $1;

-- name: IncTreeNodeRefs :exec
WITH input AS (
    SELECT h AS hash, COUNT(*)::BIGINT AS delta
    FROM unnest(sqlc.arg(hashes)::TEXT[]) AS h
    GROUP BY h
),
locked AS MATERIALIZED (
    SELECT t.hash, i.delta
    FROM volume.tree_nodes t
    JOIN input i ON i.hash = t.hash
    ORDER BY t.hash ASC
    FOR UPDATE OF t
)
UPDATE volume.tree_nodes t
SET ref_count = t.ref_count + l.delta
FROM locked l
WHERE t.hash = l.hash;

-- name: DecTreeNodeRefs :many
WITH input AS (
    SELECT h AS hash, COUNT(*)::BIGINT AS delta
    FROM unnest(sqlc.arg(hashes)::TEXT[]) AS h
    GROUP BY h
),
locked AS MATERIALIZED (
    SELECT t.hash, t.ref_count, i.delta
    FROM volume.tree_nodes t
    JOIN input i ON i.hash = t.hash
    ORDER BY t.hash ASC
    FOR UPDATE OF t
),
updated AS (
    UPDATE volume.tree_nodes t
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE t.hash = l.hash AND l.ref_count > l.delta
),
deleted AS (
    DELETE FROM volume.tree_nodes t
    USING locked l
    WHERE t.hash = l.hash AND l.ref_count <= l.delta
    RETURNING t.hash, t.child_hashes, t.object_keys
)
SELECT hash, child_hashes, object_keys
FROM deleted
ORDER BY hash ASC;

-- name: InsertVolume :one
INSERT INTO volume.volumes (
    id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7
)
RETURNING id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns;

-- name: GetVolume :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
WHERE id = $1;

-- name: GetVolumeForShare :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
WHERE id = $1
FOR SHARE;

-- name: GetVolumeForUpdate :one
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
WHERE id = $1
FOR UPDATE;

-- name: ListVolumes :many
SELECT id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns
FROM volume.volumes
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdateVolumeQuota :one
UPDATE volume.volumes
SET max_bytes = $2,
    max_files = $3,
    updated_at_ns = $4
WHERE id = $1
RETURNING id, name, default_branch, max_bytes, max_files, created_at_ns, updated_at_ns;

-- name: DeleteVolume :execrows
DELETE FROM volume.volumes
WHERE id = $1;

-- name: InsertCommit :one
INSERT INTO volume.commits (
    id, volume_id, root_hash, parent_ids, message, author, created_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7
)
RETURNING id, volume_id, root_hash, parent_ids, message, author, created_at_ns;

-- name: GetCommit :one
SELECT
    c.id, c.volume_id, c.root_hash, c.parent_ids, c.message, c.author, c.created_at_ns,
    t.subtree_bytes, t.subtree_files
FROM volume.commits c
JOIN volume.tree_nodes t ON t.hash = c.root_hash
WHERE c.volume_id = $1 AND c.id = $2;

-- name: ListVolumeCommits :many
SELECT
    c.id, c.volume_id, c.root_hash, c.parent_ids, c.message, c.author, c.created_at_ns,
    t.subtree_bytes, t.subtree_files
FROM volume.commits c
JOIN volume.tree_nodes t ON t.hash = c.root_hash
WHERE c.volume_id = $1
ORDER BY c.created_at_ns ASC, c.id ASC;

-- name: DeleteVolumeCommits :many
DELETE FROM volume.commits
WHERE volume_id = $1
RETURNING root_hash;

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
    RETURNING c.root_hash
)
SELECT root_hash
FROM deleted
ORDER BY root_hash ASC;

-- name: InsertBranch :one
INSERT INTO volume.branches (
    volume_id, name, commit_id, work_root_hash, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6
)
RETURNING volume_id, name, commit_id, work_root_hash, created_at_ns, updated_at_ns;

-- name: GetBranch :one
SELECT
    b.volume_id, b.name, b.commit_id, b.work_root_hash, b.created_at_ns,
    GREATEST(b.updated_at_ns, COALESCE(w.updated_at_ns, 0))::BIGINT AS updated_at_ns,
    c.root_hash AS commit_root_hash,
    (w.id IS NOT NULL)::BOOLEAN AS has_workspace,
    COALESCE(w.dirty, FALSE)::BOOLEAN AS workspace_dirty,
    COALESCE(w.used_bytes, t.subtree_bytes)::BIGINT AS used_bytes,
    COALESCE(w.used_files, t.subtree_files)::BIGINT AS used_files
FROM volume.branches b
JOIN volume.commits c ON c.id = b.commit_id
JOIN volume.tree_nodes t ON t.hash = b.work_root_hash
LEFT JOIN vfs.workspaces w ON w.id = 'branch:' || b.volume_id || ':' || b.name
WHERE b.volume_id = $1 AND b.name = $2;

-- name: GetBranchForUpdate :one
SELECT
    b.volume_id, b.name, b.commit_id, b.work_root_hash, b.created_at_ns, b.updated_at_ns,
    (w.id IS NOT NULL)::BOOLEAN AS has_workspace
FROM volume.branches b
LEFT JOIN vfs.workspaces w ON w.id = 'branch:' || b.volume_id || ':' || b.name
WHERE b.volume_id = $1 AND b.name = $2
FOR UPDATE OF b;

-- name: ListBranches :many
SELECT
    b.volume_id, b.name, b.commit_id, b.work_root_hash, b.created_at_ns,
    GREATEST(b.updated_at_ns, COALESCE(w.updated_at_ns, 0))::BIGINT AS updated_at_ns,
    c.root_hash AS commit_root_hash,
    COALESCE(w.dirty, FALSE)::BOOLEAN AS workspace_dirty,
    COALESCE(w.used_bytes, t.subtree_bytes)::BIGINT AS used_bytes,
    COALESCE(w.used_files, t.subtree_files)::BIGINT AS used_files
FROM volume.branches b
JOIN volume.commits c ON c.id = b.commit_id
JOIN volume.tree_nodes t ON t.hash = b.work_root_hash
LEFT JOIN vfs.workspaces w ON w.id = 'branch:' || b.volume_id || ':' || b.name
WHERE b.volume_id = $1
ORDER BY b.name ASC;

-- name: ListVolumeBranchWorkspacesForUpdate :many
SELECT w.id
FROM volume.branches b
JOIN vfs.workspaces w ON w.id = 'branch:' || b.volume_id || ':' || b.name
WHERE b.volume_id = $1
ORDER BY w.id ASC
FOR UPDATE OF w;

-- name: UpdateBranchWorkRoot :exec
UPDATE volume.branches
SET work_root_hash = $3,
    updated_at_ns = $4
WHERE volume_id = $1 AND name = $2;

-- name: UpdateBranchCommit :exec
UPDATE volume.branches
SET commit_id = $3,
    work_root_hash = $4,
    updated_at_ns = $5
WHERE volume_id = $1 AND name = $2;

-- name: UpdateBranchHead :one
UPDATE volume.branches
SET commit_id = $3,
    work_root_hash = $4,
    updated_at_ns = $5
WHERE volume_id = $1 AND name = $2
RETURNING volume_id, name, commit_id, work_root_hash, created_at_ns, updated_at_ns;

-- name: DeleteBranch :one
DELETE FROM volume.branches
WHERE volume_id = $1 AND name = $2
RETURNING work_root_hash,
    EXISTS (SELECT 1 FROM vfs.workspaces w WHERE w.id = 'branch:' || volume_id || ':' || name)::BOOLEAN AS has_workspace;

-- name: DeleteVolumeBranches :many
DELETE FROM volume.branches
WHERE volume_id = $1
RETURNING work_root_hash;

-- name: GetWorkspaceDirtyForUpdate :one
SELECT dirty
FROM vfs.workspaces
WHERE id = $1
FOR UPDATE;

-- name: DeleteExpiredMounts :many
DELETE FROM volume.mounts
WHERE expires_at_ns <= $1
RETURNING id, commit_id;

-- name: InsertMount :one
INSERT INTO volume.mounts (
    id, volume_id, branch, commit_id, mode, mountpoint, created_at_ns, heartbeat_ns, expires_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9
)
RETURNING id, volume_id, branch, commit_id, mode, mountpoint, created_at_ns, heartbeat_ns, expires_at_ns;

-- name: HeartbeatMount :one
UPDATE volume.mounts
SET heartbeat_ns = $3,
    expires_at_ns = $4
WHERE id = $1 AND volume_id = $2 AND expires_at_ns > $3
RETURNING id, volume_id, branch, commit_id, mode, mountpoint, created_at_ns, heartbeat_ns, expires_at_ns;

-- name: DeleteMount :many
DELETE FROM volume.mounts
WHERE id = $1 AND volume_id = $2
RETURNING mode, commit_id;

-- name: GetActiveMountVFS :one
SELECT m.id, m.mode, w.id AS workspace_id
FROM volume.mounts m
JOIN vfs.workspaces w ON w.id = CASE
    WHEN m.branch IS NOT NULL THEN 'branch:' || m.volume_id || ':' || m.branch
    ELSE 'mount:' || m.id
END
WHERE m.id = $1 AND m.volume_id = $2 AND m.expires_at_ns > $3;

-- name: ListActiveVolumeMounts :many
SELECT id, volume_id, branch, commit_id, mode, mountpoint, created_at_ns, heartbeat_ns, expires_at_ns
FROM volume.mounts
WHERE volume_id = $1 AND expires_at_ns > $2
ORDER BY created_at_ns ASC, id ASC;

-- name: GetActiveBranchRWMount :one
SELECT id, volume_id, branch, commit_id, mode, mountpoint, created_at_ns, heartbeat_ns, expires_at_ns
FROM volume.mounts
WHERE volume_id = $1 AND branch = $2 AND mode = 'rw' AND expires_at_ns > $3;

-- name: CountActiveVolumeMounts :one
SELECT COUNT(*)
FROM volume.mounts
WHERE volume_id = $1 AND expires_at_ns > $2;

-- name: GetExtentFragmentationStats :one
SELECT
    COUNT(*) FILTER (WHERE jsonb_array_length(extents) > sqlc.arg(threshold)::INT)::BIGINT AS fragmented_files,
    COALESCE(MAX(jsonb_array_length(extents)), 0)::BIGINT AS max_file_extents
FROM vfs.inodes
WHERE kind = 2;

-- name: GetSpaceUsageStats :one
WITH live_ranges AS (
    SELECT ext->>'Key' AS object_key,
           int8range((ext->>'Offset')::BIGINT, (ext->>'Offset')::BIGINT + (ext->>'Length')::BIGINT, '[)') AS r
    FROM vfs.inodes i, jsonb_array_elements(i.extents) AS ext
    WHERE i.kind = 2 AND ext->>'Key' <> ''
    UNION ALL
    SELECT ext->>'Key' AS object_key,
           int8range((ext->>'Offset')::BIGINT, (ext->>'Offset')::BIGINT + (ext->>'Length')::BIGINT, '[)') AS r
    FROM volume.tree_nodes t,
         jsonb_array_elements(t.entries) AS e,
         jsonb_array_elements(COALESCE(e->'e', '[]'::jsonb)) AS ext
    WHERE (e->>'k')::INT = 2 AND ext->>'Key' <> ''
),
merged AS (
    SELECT object_key, range_agg(r) AS mr
    FROM live_ranges
    GROUP BY object_key
),
valid_per_obj AS (
    SELECT m.object_key, SUM(upper(u) - lower(u))::BIGINT AS valid_bytes
    FROM merged m, LATERAL unnest(m.mr) AS u
    GROUP BY m.object_key
)
SELECT
    COALESCE(SUM(o.size_bytes), 0)::BIGINT AS physical_bytes,
    COALESCE(SUM(v.valid_bytes), 0)::BIGINT AS valid_bytes
FROM vfs.object_refs o
LEFT JOIN valid_per_obj v ON v.object_key = o.object_key;
