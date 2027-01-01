ALTER TABLE env.versions ADD COLUMN IF NOT EXISTS os TEXT NOT NULL DEFAULT 'linux';
ALTER TABLE env.versions ADD COLUMN IF NOT EXISTS arch TEXT NOT NULL DEFAULT 'any';
ALTER TABLE env.versions DROP CONSTRAINT versions_pkey;
ALTER TABLE env.versions ADD PRIMARY KEY (env_name, version, os, arch);
