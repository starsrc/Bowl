CREATE SCHEMA IF NOT EXISTS layer;

CREATE TABLE IF NOT EXISTS layer.artifacts (
    digest          TEXT PRIMARY KEY,
    media_type      TEXT NOT NULL,
    artifact_type   TEXT NOT NULL DEFAULT '',
    config_digest   TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('rootfs', 'tool', 'data')),
    detected_abi    TEXT NOT NULL DEFAULT '',
    config_json     JSONB NOT NULL,
    layer_digests   TEXT[] NOT NULL DEFAULT '{}',
    total_size      BIGINT NOT NULL DEFAULT 0 CHECK (total_size >= 0),
    created_at_ns   BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS layer.blobs (
    digest          TEXT PRIMARY KEY,
    media_type      TEXT NOT NULL,
    size            BIGINT NOT NULL CHECK (size >= 0),
    diff_id         TEXT NOT NULL DEFAULT '',
    detected_abi    TEXT NOT NULL DEFAULT '',
    created_at_ns   BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS layer.refs (
    ref             TEXT PRIMARY KEY,
    digest          TEXT NOT NULL REFERENCES layer.artifacts(digest) ON DELETE RESTRICT,
    updated_at_ns   BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_layer_refs_digest ON layer.refs (digest);
