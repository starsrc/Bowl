-- name: InsertBlobManifest :execrows
INSERT INTO env.blob_manifests (
    blob_digest,
    manifest_extents,
    object_keys,
    detected_abi,
    created_at_ns
) VALUES (
    sqlc.arg(blob_digest),
    sqlc.arg(manifest_extents),
    sqlc.arg(object_keys),
    sqlc.arg(detected_abi),
    sqlc.arg(created_at_ns)
)
ON CONFLICT (blob_digest) DO NOTHING;

-- name: GetBlobManifest :one
SELECT
    blob_digest,
    manifest_extents,
    object_keys,
    detected_abi,
    created_at_ns
FROM env.blob_manifests
WHERE blob_digest = $1;

-- name: LockBlobManifestsForShare :many
SELECT blob_digest
FROM env.blob_manifests
WHERE blob_digest = ANY(sqlc.arg(blob_digests)::TEXT[])
ORDER BY blob_digest ASC
FOR SHARE;

-- name: ListUnreferencedBlobManifestsForUpdate :many
SELECT
    bm.blob_digest,
    bm.manifest_extents,
    bm.object_keys,
    bm.detected_abi,
    bm.created_at_ns
FROM env.blob_manifests bm
WHERE NOT EXISTS (
    SELECT 1
    FROM env.images img
    WHERE bm.blob_digest = ANY(img.blob_digests)
)
ORDER BY bm.blob_digest ASC
FOR UPDATE OF bm;

-- name: DeleteBlobManifest :execrows
DELETE FROM env.blob_manifests bm
WHERE bm.blob_digest = $1
  AND NOT EXISTS (
    SELECT 1
    FROM env.images img
    WHERE bm.blob_digest = ANY(img.blob_digests)
  );
