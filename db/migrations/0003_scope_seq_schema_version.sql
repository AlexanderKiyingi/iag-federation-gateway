-- Per-node scope on pull, node sequence on push, schemaVersion on changes.
--
-- Production runs this out of band (AUTO_MIGRATE=false) and it must be applied
-- BEFORE the code that reads these columns is deployed: every node query
-- selects last_push_seq, and push and pull read and write scope and
-- schema_version.
--
-- Additive only. Existing rows get:
--   * federation_nodes.last_push_seq = 0, so each node's next push starts at
--     seq 1;
--   * federation_log.scope = '{}', so entries written before this migration
--     match no node's scope and are no longer handed out by pull;
--   * schema_version = 1, the only version that existed before.

-- Which partitions (sites, depots, ...) a node receives on pull. A node with
-- no rows receives nothing. scope_value '*' matches every value of the key.
CREATE TABLE IF NOT EXISTS federation_node_scope (
    node_id     TEXT NOT NULL REFERENCES federation_nodes (node_id) ON DELETE CASCADE,
    scope_key   TEXT NOT NULL CHECK (scope_key <> ''),
    scope_value TEXT NOT NULL CHECK (scope_value <> ''),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (node_id, scope_key, scope_value)
);

-- The highest node seq the gateway has settled for each node. Push settles a
-- node's changes strictly in seq order.
-- seq_set_by / seq_set_at record the operator who last set it by hand
-- (PUT /v1/nodes/:nodeId/seq), e.g. for a rebuilt node.
ALTER TABLE federation_nodes
    ADD COLUMN IF NOT EXISTS last_push_seq BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS seq_set_by    TEXT,
    ADD COLUMN IF NOT EXISTS seq_set_at    TIMESTAMPTZ;

-- Scope tags and payload schema version travel with every log entry, and with
-- every parked conflict so that resolving it writes a deliverable log entry.
ALTER TABLE federation_log
    ADD COLUMN IF NOT EXISTS scope JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS schema_version INT NOT NULL DEFAULT 1;

ALTER TABLE federation_conflicts
    ADD COLUMN IF NOT EXISTS scope JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS schema_version INT NOT NULL DEFAULT 1;

CREATE INDEX IF NOT EXISTS idx_federation_log_scope
    ON federation_log USING GIN (scope jsonb_path_ops);
