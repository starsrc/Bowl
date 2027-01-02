-- name: InsertWorkspace :exec
INSERT INTO vfs.workspaces (
    id, base_root_hash, next_ino, used_bytes, used_files, max_bytes, max_files, dirty, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, 2, $3, $4, $5, $6, FALSE, $7, $7
);

-- name: GetWorkspaceForUpdate :one
SELECT id, base_root_hash, next_ino, used_bytes, used_files, max_bytes, max_files, dirty, created_at_ns, updated_at_ns
FROM vfs.workspaces
WHERE id = $1
FOR UPDATE;

-- name: UpdateWorkspaceQuota :execrows
UPDATE vfs.workspaces
SET max_bytes = $2,
    max_files = $3,
    updated_at_ns = $4
WHERE id = $1;

-- name: AllocInos :one
UPDATE vfs.workspaces
SET next_ino = next_ino + sqlc.arg(count)::BIGINT
WHERE id = $1
RETURNING (next_ino - sqlc.arg(count)::BIGINT)::BIGINT AS first_ino;

-- name: UpdateWorkspaceUsage :exec
UPDATE vfs.workspaces
SET used_bytes = used_bytes + $2,
    used_files = used_files + $3,
    dirty = TRUE,
    updated_at_ns = $4
WHERE id = $1;

-- name: UpdateWorkspaceUsageOnly :exec
UPDATE vfs.workspaces
SET used_bytes = used_bytes + $2,
    used_files = used_files + $3,
    updated_at_ns = $4
WHERE id = $1;

-- name: MarkWorkspaceDirty :exec
UPDATE vfs.workspaces
SET dirty = TRUE,
    updated_at_ns = $2
WHERE id = $1;

-- name: FinishWorkspaceFreeze :exec
UPDATE vfs.workspaces
SET base_root_hash = $2,
    dirty = FALSE,
    updated_at_ns = $3
WHERE id = $1;

-- name: DeleteWorkspaceDentries :exec
DELETE FROM vfs.dentries
WHERE workspace_id = $1;

-- name: DeleteWorkspace :exec
DELETE FROM vfs.workspaces
WHERE id = $1;

-- name: InsertInode :exec
INSERT INTO vfs.inodes (
    workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
    symlink_target, content_hash, extents, base_node_hash, expanded, dirty
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16
);

-- name: GetInode :one
SELECT workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
       symlink_target, content_hash, extents, base_node_hash, expanded, dirty
FROM vfs.inodes
WHERE workspace_id = $1 AND ino = $2;

-- name: GetInodeForUpdate :one
SELECT workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
       symlink_target, content_hash, extents, base_node_hash, expanded, dirty
FROM vfs.inodes
WHERE workspace_id = $1 AND ino = $2
FOR UPDATE;

-- name: LockInodesForUpdate :many
SELECT workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
       symlink_target, content_hash, extents, base_node_hash, expanded, dirty
FROM vfs.inodes
WHERE workspace_id = $1 AND ino = ANY(sqlc.arg(inos)::BIGINT[])
ORDER BY ino ASC
FOR UPDATE;

-- name: UpdateInodeExpanded :exec
UPDATE vfs.inodes
SET expanded = TRUE,
    nlink = $3
WHERE workspace_id = $1 AND ino = $2;

-- name: UpdateInodeNlinkCtime :one
UPDATE vfs.inodes
SET nlink = nlink + $3,
    ctime_ns = $4
WHERE workspace_id = $1 AND ino = $2
RETURNING workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
          symlink_target, content_hash, extents, base_node_hash, expanded, dirty;

-- name: UpdateDirNlinkTimes :exec
UPDATE vfs.inodes
SET nlink = nlink + $3,
    mtime_ns = $4,
    ctime_ns = $4
WHERE workspace_id = $1 AND ino = $2;

-- name: UpdateInodeTimes :exec
UPDATE vfs.inodes
SET mtime_ns = $3,
    ctime_ns = $3
WHERE workspace_id = $1 AND ino = $2;

-- name: UpdateInodeCtime :exec
UPDATE vfs.inodes
SET ctime_ns = $3
WHERE workspace_id = $1 AND ino = $2;

-- name: UpdateInodeAttr :one
UPDATE vfs.inodes
SET mode = $3,
    uid = $4,
    gid = $5,
    size = $6,
    mtime_ns = $7,
    ctime_ns = $8,
    content_hash = $9,
    extents = $10
WHERE workspace_id = $1 AND ino = $2
RETURNING workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
          symlink_target, content_hash, extents, base_node_hash, expanded, dirty;

-- name: UpdateInodeWrite :one
UPDATE vfs.inodes
SET size = $3,
    mtime_ns = $4,
    ctime_ns = $4,
    content_hash = '',
    extents = $5
WHERE workspace_id = $1 AND ino = $2
RETURNING workspace_id, ino, kind, mode, uid, gid, nlink, size, mtime_ns, ctime_ns,
          symlink_target, content_hash, extents, base_node_hash, expanded, dirty;

-- name: UpdateInodeFrozenDir :exec
UPDATE vfs.inodes
SET base_node_hash = $3,
    dirty = FALSE
WHERE workspace_id = $1 AND ino = $2;

-- name: UpdateInodeFrozenFile :exec
UPDATE vfs.inodes
SET content_hash = $3
WHERE workspace_id = $1 AND ino = $2;

-- name: DeleteInode :exec
DELETE FROM vfs.inodes
WHERE workspace_id = $1 AND ino = $2;

-- name: ListWorkspaceRegularExtents :many
SELECT extents
FROM vfs.inodes
WHERE workspace_id = $1 AND kind = 2;

-- name: MarkAncestorsDirty :exec
WITH RECURSIVE chain(ino) AS (
    SELECT unnest(sqlc.arg(start_inos)::BIGINT[])
    UNION
    SELECT d.parent_ino
    FROM vfs.dentries d
    JOIN chain c ON d.workspace_id = sqlc.arg(workspace_id) AND d.child_ino = c.ino
    JOIN vfs.inodes p ON p.workspace_id = d.workspace_id AND p.ino = d.parent_ino
    WHERE NOT p.dirty
),
locked AS MATERIALIZED (
    SELECT i.ino
    FROM vfs.inodes i
    JOIN chain c ON i.ino = c.ino
    WHERE i.workspace_id = sqlc.arg(workspace_id) AND NOT i.dirty
    ORDER BY i.ino ASC
    FOR UPDATE OF i
)
UPDATE vfs.inodes i
SET dirty = TRUE
FROM locked l
WHERE i.workspace_id = sqlc.arg(workspace_id) AND i.ino = l.ino;

-- name: MarkParentsDirty :exec
WITH RECURSIVE chain(ino) AS (
    SELECT d.parent_ino
    FROM vfs.dentries d
    WHERE d.workspace_id = sqlc.arg(workspace_id) AND d.child_ino = sqlc.arg(child_ino)
    UNION
    SELECT d.parent_ino
    FROM vfs.dentries d
    JOIN chain c ON d.workspace_id = sqlc.arg(workspace_id) AND d.child_ino = c.ino
    JOIN vfs.inodes p ON p.workspace_id = d.workspace_id AND p.ino = d.parent_ino
    WHERE NOT p.dirty
),
locked AS MATERIALIZED (
    SELECT i.ino
    FROM vfs.inodes i
    JOIN chain c ON i.ino = c.ino
    WHERE i.workspace_id = sqlc.arg(workspace_id) AND NOT i.dirty
    ORDER BY i.ino ASC
    FOR UPDATE OF i
)
UPDATE vfs.inodes i
SET dirty = TRUE
FROM locked l
WHERE i.workspace_id = sqlc.arg(workspace_id) AND i.ino = l.ino;

-- name: IsAncestor :one
WITH RECURSIVE walk AS (
    SELECT sqlc.arg(start_ino)::BIGINT AS ino
    UNION
    SELECT d.parent_ino AS ino
    FROM vfs.dentries d
    JOIN walk w ON d.workspace_id = sqlc.arg(workspace_id) AND d.child_ino = w.ino
)
SELECT EXISTS (SELECT 1 FROM walk WHERE ino = sqlc.arg(ancestor_ino)::BIGINT)::BOOLEAN;

-- name: InsertDentry :exec
INSERT INTO vfs.dentries (workspace_id, parent_ino, name, child_ino, kind)
VALUES ($1, $2, $3, $4, $5);

-- name: GetDentry :one
SELECT workspace_id, parent_ino, name, child_ino, kind
FROM vfs.dentries
WHERE workspace_id = $1 AND parent_ino = $2 AND name = $3;

-- name: GetDentryWithInode :one
SELECT i.workspace_id, i.ino, i.kind, i.mode, i.uid, i.gid, i.nlink, i.size, i.mtime_ns, i.ctime_ns
FROM vfs.dentries d
JOIN vfs.inodes i ON i.workspace_id = d.workspace_id AND i.ino = d.child_ino
WHERE d.workspace_id = $1 AND d.parent_ino = $2 AND d.name = $3;

-- name: UpdateDentryChild :exec
UPDATE vfs.dentries
SET child_ino = $4,
    kind = $5
WHERE workspace_id = $1 AND parent_ino = $2 AND name = $3;

-- name: DeleteDentry :exec
DELETE FROM vfs.dentries
WHERE workspace_id = $1 AND parent_ino = $2 AND name = $3;

-- name: CountDirEntries :one
SELECT COUNT(*)
FROM vfs.dentries
WHERE workspace_id = $1 AND parent_ino = $2;

-- name: ListDirEntries :many
SELECT name, child_ino, kind
FROM vfs.dentries
WHERE workspace_id = $1 AND parent_ino = $2
ORDER BY name ASC;

-- name: ListDirEntriesWithInode :many
SELECT d.name, i.ino, i.kind, i.mode, i.uid, i.gid, i.nlink, i.size, i.mtime_ns, i.ctime_ns,
       i.symlink_target, i.content_hash, i.extents, i.base_node_hash, i.expanded, i.dirty
FROM vfs.dentries d
JOIN vfs.inodes i ON i.workspace_id = d.workspace_id AND i.ino = d.child_ino
WHERE d.workspace_id = $1 AND d.parent_ino = $2
ORDER BY d.name ASC;

-- name: GetXattr :one
SELECT value
FROM vfs.xattrs
WHERE workspace_id = $1 AND ino = $2 AND name = $3;

-- name: UpsertXattr :exec
INSERT INTO vfs.xattrs (workspace_id, ino, name, value)
VALUES ($1, $2, $3, $4)
ON CONFLICT (workspace_id, ino, name) DO UPDATE
SET value = EXCLUDED.value;

-- name: ListXattrNames :many
SELECT name
FROM vfs.xattrs
WHERE workspace_id = $1 AND ino = $2
ORDER BY name ASC;

-- name: ListXattrsForInos :many
SELECT ino, name, value
FROM vfs.xattrs
WHERE workspace_id = $1 AND ino = ANY(sqlc.arg(inos)::BIGINT[])
ORDER BY ino ASC, name ASC;

-- name: DeleteXattr :execrows
DELETE FROM vfs.xattrs
WHERE workspace_id = $1 AND ino = $2 AND name = $3;

-- name: ListActiveFlocks :many
SELECT f.session_id, f.owner, f.lock_type
FROM vfs.flocks f
JOIN vfs.sessions s ON s.id = f.session_id
WHERE f.workspace_id = $1 AND f.ino = $2 AND s.expires_at_ns > $3;

-- name: UpsertFlock :exec
INSERT INTO vfs.flocks (workspace_id, ino, session_id, owner, lock_type)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (workspace_id, ino, session_id, owner) DO UPDATE
SET lock_type = EXCLUDED.lock_type;

-- name: DeleteFlock :exec
DELETE FROM vfs.flocks
WHERE workspace_id = $1 AND ino = $2 AND session_id = $3 AND owner = $4;

-- name: ListActivePlocks :many
SELECT p.session_id, p.owner, p.pid, p.lock_type, p.start_off, p.end_off
FROM vfs.plocks p
JOIN vfs.sessions s ON s.id = p.session_id
WHERE p.workspace_id = $1 AND p.ino = $2 AND s.expires_at_ns > $3
ORDER BY p.start_off ASC;

-- name: DeleteOwnerPlocks :exec
DELETE FROM vfs.plocks
WHERE workspace_id = $1 AND ino = $2 AND session_id = $3 AND owner = $4;

-- name: InsertPlock :exec
INSERT INTO vfs.plocks (workspace_id, ino, session_id, owner, pid, lock_type, start_off, end_off)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8);

-- name: InsertSession :exec
INSERT INTO vfs.sessions (id, workspace_id, expires_at_ns)
VALUES ($1, $2, $3);

-- name: GetActiveSession :one
SELECT id, workspace_id, expires_at_ns
FROM vfs.sessions
WHERE id = $1 AND expires_at_ns > $2;

-- name: HeartbeatSession :execrows
UPDATE vfs.sessions
SET expires_at_ns = $2
WHERE id = $1;

-- name: DeleteSession :exec
DELETE FROM vfs.sessions
WHERE id = $1;

-- name: ListExpiredSessions :many
SELECT id
FROM vfs.sessions
WHERE expires_at_ns <= $1;

-- name: DeleteSessionsByIDs :exec
DELETE FROM vfs.sessions
WHERE id = ANY(sqlc.arg(session_ids)::TEXT[]);

-- name: UpsertOpenFile :exec
INSERT INTO vfs.open_files (session_id, workspace_id, ino, open_count)
VALUES ($1, $2, $3, 1)
ON CONFLICT (session_id, ino) DO UPDATE
SET open_count = vfs.open_files.open_count + 1;

-- name: DecOpenFile :one
WITH locked AS MATERIALIZED (
    SELECT c.open_count
    FROM vfs.open_files c
    WHERE c.session_id = $1 AND c.workspace_id = $2 AND c.ino = $3
    FOR UPDATE OF c
),
updated AS (
    UPDATE vfs.open_files o
    SET open_count = o.open_count - 1
    FROM locked l
    WHERE o.session_id = $1 AND o.workspace_id = $2 AND o.ino = $3 AND l.open_count > 1
),
deleted AS (
    DELETE FROM vfs.open_files o
    USING locked l
    WHERE o.session_id = $1 AND o.workspace_id = $2 AND o.ino = $3 AND l.open_count <= 1
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM deleted)::BOOLEAN AS closed;

-- name: ListOpenSessionsForInode :many
SELECT session_id
FROM vfs.open_files
WHERE workspace_id = $1 AND ino = $2;

-- name: InsertSustainedBatch :exec
INSERT INTO vfs.sustained (session_id, workspace_id, ino)
SELECT sid, sqlc.arg(workspace_id), sqlc.arg(ino)
FROM unnest(sqlc.arg(session_ids)::TEXT[]) AS sid
ON CONFLICT DO NOTHING;

-- name: DeleteSustainedEntry :execrows
DELETE FROM vfs.sustained
WHERE session_id = $1 AND ino = $2;

-- name: DeleteSustainedBySessions :many
DELETE FROM vfs.sustained
WHERE session_id = ANY(sqlc.arg(session_ids)::TEXT[])
RETURNING workspace_id, ino;

-- name: CountSustainedForInode :one
SELECT COUNT(*)
FROM vfs.sustained
WHERE workspace_id = $1 AND ino = $2;

-- name: InsertObjectRefs :exec
INSERT INTO vfs.object_refs (object_key, ref_count, size_bytes)
SELECT k.object_key, 1, s.size_bytes
FROM unnest(sqlc.arg(object_keys)::TEXT[]) WITH ORDINALITY AS k(object_key, ord)
JOIN unnest(sqlc.arg(object_sizes)::BIGINT[]) WITH ORDINALITY AS s(size_bytes, ord) USING (ord);

-- name: IncObjectRefs :exec
WITH input AS (
    SELECT k AS object_key, COUNT(*)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS k
    GROUP BY k
)
INSERT INTO vfs.object_refs (object_key, ref_count)
SELECT object_key, delta
FROM input
ORDER BY object_key ASC
ON CONFLICT (object_key) DO UPDATE
SET ref_count = vfs.object_refs.ref_count + EXCLUDED.ref_count;

-- name: DecObjectRefs :many
WITH input AS (
    SELECT k AS object_key, COUNT(*)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS k
    GROUP BY k
),
locked AS MATERIALIZED (
    SELECT o.object_key, o.ref_count, i.delta
    FROM vfs.object_refs o
    JOIN input i ON i.object_key = o.object_key
    ORDER BY o.object_key ASC
    FOR UPDATE OF o
),
updated AS (
    UPDATE vfs.object_refs o
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE o.object_key = l.object_key AND l.ref_count > l.delta
),
deleted AS (
    DELETE FROM vfs.object_refs o
    USING locked l
    WHERE o.object_key = l.object_key AND l.ref_count <= l.delta
    RETURNING o.object_key
)
SELECT object_key
FROM deleted
ORDER BY object_key ASC;

-- name: InsertDeletedObjects :exec
INSERT INTO vfs.deleted_objects (object_key, delete_after_ns)
SELECT k, sqlc.arg(delete_after_ns)
FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS k
ON CONFLICT (object_key) DO UPDATE
SET delete_after_ns = EXCLUDED.delete_after_ns;

-- name: DeleteFromDeletedObjects :exec
DELETE FROM vfs.deleted_objects
WHERE object_key = ANY(sqlc.arg(object_keys)::TEXT[]);

-- name: SelectDueDeletedObjects :many
SELECT d.object_key
FROM vfs.deleted_objects d
WHERE d.delete_after_ns <= $1
  AND NOT EXISTS (
      SELECT 1 FROM vfs.object_refs o WHERE o.object_key = d.object_key
  )
ORDER BY d.delete_after_ns ASC
LIMIT $2
FOR UPDATE OF d SKIP LOCKED;
