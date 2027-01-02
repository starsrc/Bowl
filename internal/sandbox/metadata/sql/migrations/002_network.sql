ALTER TABLE sandbox.instances
    ADD COLUMN network_json JSONB NOT NULL DEFAULT '{"allow_internet_access":false}'::jsonb,
    ADD COLUMN host_ip TEXT NOT NULL DEFAULT '';
