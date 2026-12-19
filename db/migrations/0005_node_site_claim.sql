-- Site-node tokens (iag-authentication#45) carry node_id and site claims.
--
-- Production runs this out of band (AUTO_MIGRATE=false) and it must be applied
-- BEFORE the code that reads these columns is deployed: node queries select
-- site, and scope reads and writes use source.
--
-- Additive only. Existing nodes get site = '' (no claim seen yet); existing
-- scope rows were all set by an operator through PUT /v1/nodes/:nodeId/scope,
-- so they get source = 'admin'.

-- The site the node's token named at its last registration.
ALTER TABLE federation_nodes
    ADD COLUMN IF NOT EXISTS site TEXT NOT NULL DEFAULT '';

-- Where a scope row came from: 'admin' (the operator scope PUT) or 'claim'
-- (the site claim in the node's token, written at registration). A pull with
-- a site claim uses the token's site plus the admin rows, never a stale
-- claim row for another site.
ALTER TABLE federation_node_scope
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'admin';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'federation_node_scope_source_check'
          AND conrelid = 'federation_node_scope'::regclass
    ) THEN
        ALTER TABLE federation_node_scope
            ADD CONSTRAINT federation_node_scope_source_check CHECK (source IN ('admin', 'claim'));
    END IF;
END $$;
