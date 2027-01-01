ALTER TABLE layer.refs ADD COLUMN IF NOT EXISTS os TEXT NOT NULL DEFAULT 'any';
ALTER TABLE layer.refs ADD COLUMN IF NOT EXISTS arch TEXT NOT NULL DEFAULT 'any';

UPDATE layer.refs r
SET os   = COALESCE(NULLIF(a.config_json->'compat'->>'os', ''), 'any'),
    arch = COALESCE(NULLIF(a.config_json->'compat'->>'arch', ''), 'any')
FROM layer.artifacts a
WHERE a.digest = r.digest;

ALTER TABLE layer.refs DROP CONSTRAINT refs_pkey;
ALTER TABLE layer.refs ADD PRIMARY KEY (ref, os, arch);
