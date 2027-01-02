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
    created_at_ns,
    os,
    arch,
    vcpu,
    memory_mb,
    kernel_id,
    vmstate_extents,
    vmstate_bytes,
    mem_extents,
    mem_size_bytes,
    mem_stored_bytes,
    disk_delta_extents,
    disk_delta_bytes
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8,
    $9, $10, $11, $12,
    $13, $14, $15, $16,
    $17, $18, $19, $20,
    $21, $22, $23, $24
)
RETURNING env_name, version, envfile, envfile_hash,
          artifact_digests, blob_digests, runtime_json, detected_abi,
          disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns,
          os, arch, vcpu, memory_mb, kernel_id,
          vmstate_extents, vmstate_bytes, mem_extents, mem_size_bytes, mem_stored_bytes,
          disk_delta_extents, disk_delta_bytes;

-- name: GetVersion :one
SELECT env_name, version, envfile, envfile_hash,
       artifact_digests, blob_digests, runtime_json, detected_abi,
       disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns,
       os, arch, vcpu, memory_mb, kernel_id,
       vmstate_extents, vmstate_bytes, mem_extents, mem_size_bytes, mem_stored_bytes,
       disk_delta_extents, disk_delta_bytes
FROM env.versions
WHERE env_name = $1 AND version = $2 AND os = $3 AND arch = $4;

-- name: GetVersionForShare :one
SELECT env_name, version, envfile, envfile_hash,
       artifact_digests, blob_digests, runtime_json, detected_abi,
       disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns,
       os, arch, vcpu, memory_mb, kernel_id,
       vmstate_extents, vmstate_bytes, mem_extents, mem_size_bytes, mem_stored_bytes,
       disk_delta_extents, disk_delta_bytes
FROM env.versions
WHERE env_name = $1 AND version = $2 AND os = $3 AND arch = $4
FOR SHARE;

-- name: GetLatestVersion :one
SELECT env_name, version, envfile, envfile_hash,
       artifact_digests, blob_digests, runtime_json, detected_abi,
       disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns,
       os, arch, vcpu, memory_mb, kernel_id,
       vmstate_extents, vmstate_bytes, mem_extents, mem_size_bytes, mem_stored_bytes,
       disk_delta_extents, disk_delta_bytes
FROM env.versions
WHERE env_name = $1 AND os = $2 AND arch = $3
ORDER BY created_at_ns DESC, version DESC
LIMIT 1;

-- name: ListVersions :many
SELECT env_name, version, envfile, envfile_hash,
       artifact_digests, blob_digests, runtime_json, detected_abi,
       disk_size_bytes, inode_count, ext4_meta_extents, created_at_ns,
       os, arch, vcpu, memory_mb, kernel_id,
       vmstate_extents, vmstate_bytes, mem_extents, mem_size_bytes, mem_stored_bytes,
       disk_delta_extents, disk_delta_bytes
FROM env.versions
WHERE (sqlc.arg(env_name)::TEXT = '' OR env_name = sqlc.arg(env_name))
  AND (sqlc.arg(os)::TEXT = '' OR os = sqlc.arg(os))
  AND (sqlc.arg(arch)::TEXT = '' OR arch = sqlc.arg(arch))
ORDER BY env_name ASC, created_at_ns ASC, version ASC, os ASC, arch ASC;

-- name: DeleteVersions :many
DELETE FROM env.versions
WHERE env_name = sqlc.arg(env_name)
  AND (sqlc.arg(version)::TEXT = '' OR version = sqlc.arg(version))
  AND (sqlc.arg(os)::TEXT = '' OR os = sqlc.arg(os))
  AND (sqlc.arg(arch)::TEXT = '' OR arch = sqlc.arg(arch))
RETURNING ext4_meta_extents, vmstate_extents, mem_extents, disk_delta_extents;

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
