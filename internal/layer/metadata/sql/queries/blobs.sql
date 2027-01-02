-- name: UpsertBlob :exec
INSERT INTO layer.blobs (
    digest,
    media_type,
    size,
    diff_id,
    detected_abi,
    created_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6
)
ON CONFLICT (digest) DO UPDATE
SET diff_id = CASE
        WHEN EXCLUDED.diff_id <> '' THEN EXCLUDED.diff_id
        ELSE layer.blobs.diff_id
    END,
    detected_abi = CASE
        WHEN EXCLUDED.detected_abi <> '' THEN EXCLUDED.detected_abi
        ELSE layer.blobs.detected_abi
    END;

-- name: GetBlobsByDigests :many
SELECT
    digest,
    media_type,
    size,
    diff_id,
    detected_abi,
    created_at_ns
FROM layer.blobs
WHERE digest = ANY($1::text[]);

-- name: UpdateBlobDetectedABI :exec
UPDATE layer.blobs
SET detected_abi = $2
WHERE digest = $1;

-- name: ListBlobDigests :many
SELECT digest
FROM layer.blobs
ORDER BY digest ASC;

-- name: DeleteBlob :exec
DELETE FROM layer.blobs
WHERE digest = $1;
