CREATE SCHEMA IF NOT EXISTS env;

CREATE TABLE IF NOT EXISTS env.envs (
    name           TEXT PRIMARY KEY,
    active_version TEXT NOT NULL DEFAULT '',
    created_at_ns  BIGINT NOT NULL,
    updated_at_ns  BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS env.versions (
    env_name          TEXT NOT NULL REFERENCES env.envs(name) ON DELETE CASCADE,
    version           TEXT NOT NULL,
    envfile           TEXT NOT NULL,
    envfile_hash      TEXT NOT NULL,
    artifact_digests  TEXT[] NOT NULL DEFAULT '{}',
    blob_digests      TEXT[] NOT NULL DEFAULT '{}',
    runtime_json      JSONB NOT NULL DEFAULT '{}'::jsonb,
    detected_abi      TEXT NOT NULL DEFAULT '',
    disk_size_bytes   BIGINT NOT NULL CHECK (disk_size_bytes > 0),
    inode_count       BIGINT NOT NULL DEFAULT 0 CHECK (inode_count >= 0),
    ext4_meta_extents JSONB NOT NULL,
    created_at_ns     BIGINT NOT NULL,
    PRIMARY KEY (env_name, version)
);

CREATE TABLE IF NOT EXISTS env.blob_manifests (
    blob_digest      TEXT PRIMARY KEY,
    manifest_extents JSONB NOT NULL,
    object_keys      TEXT[] NOT NULL DEFAULT '{}',
    detected_abi     TEXT NOT NULL DEFAULT '',
    created_at_ns    BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS env.object_refs (
    object_key TEXT PRIMARY KEY,
    ref_count  BIGINT NOT NULL CHECK (ref_count > 0)
);
