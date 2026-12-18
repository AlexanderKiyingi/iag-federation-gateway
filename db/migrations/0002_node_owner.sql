-- Bind every edge node to the principal that registered it.
--
-- Before this, /v1/sync/push, /pull and /ack took nodeId from the request and
-- trusted it, so any token holding federation.sync could push, pull and ack as
-- any node - and attribute its edits to a sibling. owner_principal records who
-- owns a node ("client:<client_id>" for a service account, "sub:<subject>"
-- otherwise); the API refuses sync calls for a node the caller does not own.
--
-- Additive only. Rows that predate this migration get '' (unbound): sync calls
-- for an unbound node are refused until a caller re-registers it, and the first
-- caller to register an unbound node binds it. An operator with
-- federation.manage can release a binding (DELETE /v1/nodes/:nodeId/owner) when
-- a node's credentials change.

ALTER TABLE federation_nodes
    ADD COLUMN IF NOT EXISTS owner_principal TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_federation_nodes_owner
    ON federation_nodes (owner_principal);
