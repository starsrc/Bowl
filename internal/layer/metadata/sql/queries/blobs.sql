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

-- name: GetBlob :one
SELECT
    digest,
    media_type,
    size,
    diff_id,
    detected_abi,
    created_at_ns
FROM layer.blobs
WHERE digest = $1;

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

-- name: UpdateBlobInspection :exec
UPDATE layer.blobs
SET diff_id = CASE WHEN sqlc.arg(diff_id)::text <> '' THEN sqlc.arg(diff_id)::text ELSE diff_id END,
    detected_abi = CASE WHEN sqlc.arg(detected_abi)::text <> '' THEN sqlc.arg(detected_abi)::text ELSE detected_abi END
WHERE digest = sqlc.arg(digest);

-- name: ListBlobDigests :many
SELECT digest
FROM layer.blobs
ORDER BY digest ASC;

-- name: DeleteBlob :execrows
DELETE FROM layer.blobs
WHERE digest = $1;
