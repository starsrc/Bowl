-- name: UpsertArtifact :exec
INSERT INTO layer.artifacts (
    digest,
    media_type,
    artifact_type,
    config_digest,
    kind,
    name,
    version,
    prefix,
    compat_os,
    compat_arch,
    compat_abi,
    detected_abi,
    config_json,
    runtime_json,
    layer_digests,
    total_size,
    created_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17
)
ON CONFLICT (digest) DO UPDATE
SET detected_abi = CASE
    WHEN layer.artifacts.detected_abi = '' AND EXCLUDED.detected_abi <> '' THEN EXCLUDED.detected_abi
    ELSE layer.artifacts.detected_abi
END;

-- name: GetArtifact :one
SELECT
    digest,
    media_type,
    artifact_type,
    config_digest,
    kind,
    name,
    version,
    prefix,
    compat_os,
    compat_arch,
    compat_abi,
    detected_abi,
    config_json,
    runtime_json,
    layer_digests,
    total_size,
    created_at_ns
FROM layer.artifacts
WHERE digest = $1;

-- name: ListArtifacts :many
SELECT
    digest,
    media_type,
    artifact_type,
    config_digest,
    kind,
    name,
    version,
    prefix,
    compat_os,
    compat_arch,
    compat_abi,
    detected_abi,
    config_json,
    runtime_json,
    layer_digests,
    total_size,
    created_at_ns
FROM layer.artifacts
WHERE ($1::text = '' OR kind = $1)
ORDER BY created_at_ns DESC, digest ASC;

-- name: UpdateArtifactDetectedABI :exec
UPDATE layer.artifacts
SET detected_abi = $2
WHERE digest = $1;

-- name: DeleteArtifact :execrows
DELETE FROM layer.artifacts
WHERE digest = $1;

-- name: DeleteUnreferencedArtifacts :execrows
DELETE FROM layer.artifacts a
WHERE NOT EXISTS (
    SELECT 1 FROM layer.refs r WHERE r.digest = a.digest
);
