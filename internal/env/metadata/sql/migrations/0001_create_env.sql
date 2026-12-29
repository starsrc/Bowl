CREATE SCHEMA IF NOT EXISTS env;

CREATE TABLE IF NOT EXISTS env.recipes (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL DEFAULT '',
    latest_version  INT NOT NULL DEFAULT 0 CHECK (latest_version >= 0),
    active_version  INT NOT NULL DEFAULT 0 CHECK (active_version >= 0),
    created_at_ns   BIGINT NOT NULL,
    updated_at_ns   BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS env.recipe_versions (
    recipe_id        TEXT NOT NULL REFERENCES env.recipes(id) ON DELETE CASCADE,
    version          INT NOT NULL CHECK (version > 0),
    spec_json        JSONB NOT NULL,
    artifact_digests TEXT[] NOT NULL DEFAULT '{}',
    stack_digest     TEXT NOT NULL,
    runtime_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    detected_abi     TEXT NOT NULL DEFAULT '',
    message          TEXT NOT NULL DEFAULT '',
    author           TEXT NOT NULL DEFAULT '',
    created_at_ns    BIGINT NOT NULL,
    PRIMARY KEY (recipe_id, version)
);
CREATE INDEX IF NOT EXISTS idx_env_recipe_versions_stack_digest
    ON env.recipe_versions (stack_digest);

CREATE TABLE IF NOT EXISTS env.blob_manifests (
    blob_digest      TEXT PRIMARY KEY,
    manifest_extents JSONB NOT NULL,
    object_keys      TEXT[] NOT NULL DEFAULT '{}',
    detected_abi     TEXT NOT NULL DEFAULT '',
    created_at_ns    BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS env.images (
    stack_digest      TEXT PRIMARY KEY,
    disk_size_bytes   BIGINT NOT NULL CHECK (disk_size_bytes > 0),
    ext4_meta_extents JSONB NOT NULL,
    blob_digests      TEXT[] NOT NULL DEFAULT '{}',
    inode_count       BIGINT NOT NULL DEFAULT 0 CHECK (inode_count >= 0),
    created_at_ns     BIGINT NOT NULL,
    last_used_at_ns   BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_env_images_last_used
    ON env.images (last_used_at_ns);

CREATE TABLE IF NOT EXISTS env.object_refs (
    object_key TEXT PRIMARY KEY,
    ref_count  BIGINT NOT NULL CHECK (ref_count > 0)
);

CREATE TABLE IF NOT EXISTS env.pending_object_deletes (
    object_key    TEXT PRIMARY KEY,
    created_at_ns BIGINT NOT NULL
);
