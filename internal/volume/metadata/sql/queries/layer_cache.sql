-- name: InsertLayerCacheEntry :execrows
INSERT INTO volume.layer_cache_entries (
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
) VALUES (
    sqlc.arg(layer_id),
    sqlc.arg(parent_layer_id),
    sqlc.arg(format_version),
    sqlc.arg(ext4_disk_size_bytes),
    sqlc.arg(raw_meta_extents),
    sqlc.arg(raw_meta_bytes),
    sqlc.arg(raw_meta_compressed_bytes),
    sqlc.arg(ext4_meta_extents),
    sqlc.arg(ext4_meta_bytes),
    sqlc.arg(ext4_meta_compressed_bytes),
    sqlc.arg(inode_count),
    sqlc.arg(created_at_ns)
)
ON CONFLICT (layer_id) DO NOTHING;

-- name: GetLayerCacheEntry :one
SELECT
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
FROM volume.layer_cache_entries
WHERE layer_id = $1;

-- GetLayerCacheEntryForShare locks a parent cache row in shared mode while a
-- child entry increments shared object refcounts, preventing concurrent parent
-- deletion (which acquires FOR UPDATE) from freeing referenced objects.
-- name: GetLayerCacheEntryForShare :one
SELECT
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
FROM volume.layer_cache_entries
WHERE layer_id = $1
FOR SHARE;

-- GetLayerCacheEntryForUpdate acquires an exclusive lock on a cache row before
-- deleting it and decrementing its object refcounts, serializing against
-- GetLayerCacheEntryForShare in concurrent child builds.
-- name: GetLayerCacheEntryForUpdate :one
SELECT
    layer_id,
    parent_layer_id,
    format_version,
    ext4_disk_size_bytes,
    raw_meta_extents,
    raw_meta_bytes,
    raw_meta_compressed_bytes,
    ext4_meta_extents,
    ext4_meta_bytes,
    ext4_meta_compressed_bytes,
    inode_count,
    created_at_ns
FROM volume.layer_cache_entries
WHERE layer_id = $1
FOR UPDATE;

-- name: DeleteLayerCacheEntry :execrows
DELETE FROM volume.layer_cache_entries
WHERE layer_id = $1;

-- name: IncLayerCacheObjectRefs :exec
WITH input AS (
    SELECT k.object_key, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) WITH ORDINALITY AS k(object_key, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.object_key
)
INSERT INTO volume.layer_cache_object_refs (object_key, ref_count)
SELECT object_key, delta
FROM input
ORDER BY object_key ASC
ON CONFLICT (object_key) DO UPDATE
SET ref_count = volume.layer_cache_object_refs.ref_count + EXCLUDED.ref_count;

-- DecLayerCacheObjectRefs locks target ref rows in ascending object_key order
-- inside a MATERIALIZED CTE to prevent deadlocks, decrements surviving rows,
-- and deletes/returns keys whose ref_count reaches zero.
-- name: DecLayerCacheObjectRefs :many
WITH input AS (
    SELECT k.object_key, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) WITH ORDINALITY AS k(object_key, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.object_key
),
locked AS MATERIALIZED (
    SELECT o.object_key, o.ref_count, i.delta
    FROM volume.layer_cache_object_refs o
    JOIN input i ON i.object_key = o.object_key
    ORDER BY o.object_key ASC
    FOR UPDATE OF o
),
updated AS (
    UPDATE volume.layer_cache_object_refs o
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE o.object_key = l.object_key AND l.ref_count > l.delta
),
deleted AS (
    DELETE FROM volume.layer_cache_object_refs o
    USING locked l
    WHERE o.object_key = l.object_key AND l.ref_count <= l.delta
    RETURNING o.object_key
)
SELECT object_key
FROM deleted
ORDER BY object_key ASC;

-- name: InsertLayerCachePendingObjectDeletes :exec
INSERT INTO volume.layer_cache_pending_object_deletes (object_key, created_at_ns)
SELECT DISTINCT key, sqlc.arg(created_at_ns)::BIGINT
FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS t(key)
ORDER BY key ASC
ON CONFLICT (object_key) DO NOTHING;

-- name: ListLayerCachePendingObjectDeletes :many
SELECT object_key
FROM volume.layer_cache_pending_object_deletes
ORDER BY created_at_ns ASC, object_key ASC
LIMIT $1;

-- name: DeleteLayerCachePendingObjectDeletes :exec
DELETE FROM volume.layer_cache_pending_object_deletes
WHERE object_key = ANY(sqlc.arg(object_keys)::TEXT[]);
