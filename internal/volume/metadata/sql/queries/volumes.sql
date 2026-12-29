-- name: InsertVolume :one
INSERT INTO volume.volumes (
    id, name, default_branch, max_bytes, max_files,
    created_at_ns, updated_at_ns, kind, image_ref, layer_refs, runtime_json
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9, $10, $11
)
RETURNING
    id, name, default_branch, max_bytes, max_files,
    created_at_ns, updated_at_ns, kind, image_ref, layer_refs, runtime_json;

-- name: GetVolume :one
SELECT
    id, name, default_branch, max_bytes, max_files,
    created_at_ns, updated_at_ns, kind, image_ref, layer_refs, runtime_json
FROM volume.volumes
WHERE id = $1;

-- name: GetVolumeForUpdate :one
SELECT
    id, name, default_branch, max_bytes, max_files,
    created_at_ns, updated_at_ns, kind, image_ref, layer_refs, runtime_json
FROM volume.volumes
WHERE id = $1
FOR UPDATE;

-- name: ListVolumes :many
SELECT
    id, name, default_branch, max_bytes, max_files,
    created_at_ns, updated_at_ns, kind, image_ref, layer_refs, runtime_json
FROM volume.volumes
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdateVolumeQuota :one
UPDATE volume.volumes
SET max_bytes = sqlc.arg(max_bytes),
    max_files = sqlc.arg(max_files),
    updated_at_ns = sqlc.arg(updated_at_ns)
WHERE id = sqlc.arg(id)
RETURNING
    id, name, default_branch, max_bytes, max_files,
    created_at_ns, updated_at_ns, kind, image_ref, layer_refs, runtime_json;

-- name: DeleteVolume :execrows
DELETE FROM volume.volumes
WHERE id = $1;
