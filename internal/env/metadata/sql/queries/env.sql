-- name: UpsertEnv :exec
INSERT INTO env.envs (name, active_version, created_at_ns, updated_at_ns)
VALUES ($1, $2, $3, $3)
ON CONFLICT (name) DO UPDATE
SET active_version = EXCLUDED.active_version,
    updated_at_ns = EXCLUDED.updated_at_ns;

-- name: GetEnv :one
SELECT name, active_version, created_at_ns, updated_at_ns
FROM env.envs
WHERE name = $1;

-- name: GetEnvForUpdate :one
SELECT name, active_version, created_at_ns, updated_at_ns
FROM env.envs
WHERE name = $1
FOR UPDATE;

-- name: ListEnvs :many
SELECT name, active_version, created_at_ns, updated_at_ns
FROM env.envs
ORDER BY name ASC;

-- name: UpdateEnvActiveVersion :one
UPDATE env.envs
SET active_version = $2,
    updated_at_ns = $3
WHERE name = $1
RETURNING name, active_version, created_at_ns, updated_at_ns;

-- name: DeleteEnv :exec
DELETE FROM env.envs
WHERE name = $1;

-- name: InsertVersion :one
INSERT INTO env.versions (
    env_name,
    version,
    envfile,
    envfile_hash,
    artifact_digests,
    blob_digests,
    runtime_json,
    detected_abi,
    disk_size_bytes,
    inode_count,
    ext4_meta_extents,
    created_at_ns
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8,
    $9, $10, $11, $12
)
RETURNING env_name, version, envfile, envfile_hash,
          artifact_digests, blob_digests, runtime_json, detected_abi,
          disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns;

-- name: GetVersion :one
SELECT env_name, version, envfile, envfile_hash,
       artifact_digests, blob_digests, runtime_json, detected_abi,
       disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns
FROM env.versions
WHERE env_name = $1 AND version = $2;

-- name: ListVersions :many
SELECT env_name, version, envfile, envfile_hash,
       artifact_digests, blob_digests, runtime_json, detected_abi,
       disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns
FROM env.versions
WHERE env_name = $1
ORDER BY created_at_ns ASC, version ASC;

-- name: DeleteVersion :one
DELETE FROM env.versions
WHERE env_name = $1 AND version = $2
RETURNING ext4_meta_extents;

-- name: ListVersionMetaExtents :many
SELECT ext4_meta_extents
FROM env.versions
WHERE env_name = $1;

-- name: InsertBlobManifest :execrows
INSERT INTO env.blob_manifests (blob_digest, manifest_extents, object_keys, detected_abi, created_at_ns)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (blob_digest) DO NOTHING;

-- name: GetBlobManifest :one
SELECT blob_digest, manifest_extents, object_keys, detected_abi, created_at_ns
FROM env.blob_manifests
WHERE blob_digest = $1;

-- name: LockBlobManifestsForShare :many
SELECT blob_digest
FROM env.blob_manifests
WHERE blob_digest = ANY(sqlc.arg(blob_digests)::TEXT[])
ORDER BY blob_digest ASC
FOR SHARE;

-- name: LockUnreferencedBlobManifests :many
SELECT bm.blob_digest
FROM env.blob_manifests bm
WHERE NOT EXISTS (
    SELECT 1
    FROM env.versions v
    WHERE bm.blob_digest = ANY(v.blob_digests)
)
ORDER BY bm.blob_digest ASC
FOR UPDATE OF bm;

-- name: DeleteUnreferencedBlobManifests :many
DELETE FROM env.blob_manifests bm
WHERE bm.blob_digest = ANY(sqlc.arg(blob_digests)::TEXT[])
  AND NOT EXISTS (
      SELECT 1
      FROM env.versions v
      WHERE bm.blob_digest = ANY(v.blob_digests)
  )
RETURNING bm.object_keys;

-- name: IncObjectRefs :exec
WITH input AS (
    SELECT k AS object_key, COUNT(*)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS k
    GROUP BY k
)
INSERT INTO env.object_refs (object_key, ref_count)
SELECT object_key, delta
FROM input
ORDER BY object_key ASC
ON CONFLICT (object_key) DO UPDATE
SET ref_count = env.object_refs.ref_count + EXCLUDED.ref_count;

-- name: DecObjectRefs :many
WITH input AS (
    SELECT k AS object_key, COUNT(*)::BIGINT AS delta
    FROM unnest(sqlc.arg(object_keys)::TEXT[]) AS k
    GROUP BY k
),
locked AS MATERIALIZED (
    SELECT o.object_key, o.ref_count, i.delta
    FROM env.object_refs o
    JOIN input i ON i.object_key = o.object_key
    ORDER BY o.object_key ASC
    FOR UPDATE OF o
),
updated AS (
    UPDATE env.object_refs o
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE o.object_key = l.object_key AND l.ref_count > l.delta
),
deleted AS (
    DELETE FROM env.object_refs o
    USING locked l
    WHERE o.object_key = l.object_key AND l.ref_count <= l.delta
    RETURNING o.object_key
)
SELECT object_key
FROM deleted
ORDER BY object_key ASC;
