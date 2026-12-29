-- name: InsertImage :execrows
INSERT INTO env.images (
    stack_digest,
    disk_size_bytes,
    ext4_meta_extents,
    blob_digests,
    inode_count,
    created_at_ns,
    last_used_at_ns
) VALUES (
    sqlc.arg(stack_digest),
    sqlc.arg(disk_size_bytes),
    sqlc.arg(ext4_meta_extents),
    sqlc.arg(blob_digests),
    sqlc.arg(inode_count),
    sqlc.arg(created_at_ns),
    sqlc.arg(last_used_at_ns)
)
ON CONFLICT (stack_digest) DO NOTHING;

-- name: GetImage :one
SELECT
    stack_digest,
    disk_size_bytes,
    ext4_meta_extents,
    blob_digests,
    inode_count,
    created_at_ns,
    last_used_at_ns
FROM env.images
WHERE stack_digest = $1;

-- name: TouchImage :exec
UPDATE env.images
SET last_used_at_ns = sqlc.arg(last_used_at_ns)
WHERE stack_digest = sqlc.arg(stack_digest);

-- name: ListImagesLRUForUpdate :many
SELECT
    stack_digest,
    disk_size_bytes,
    ext4_meta_extents,
    blob_digests,
    inode_count,
    created_at_ns,
    last_used_at_ns
FROM env.images
ORDER BY last_used_at_ns ASC, stack_digest ASC
FOR UPDATE;

-- name: DeleteImage :execrows
DELETE FROM env.images
WHERE stack_digest = $1;
