-- Results from owning services (appliers) and the reasons behind outcomes.
--
-- Production runs this out of band (AUTO_MIGRATE=false) and it must be applied
-- BEFORE the code that reads these columns is deployed: push records reason
-- and error_code, pull and replays read the applier result columns.
--
-- Additive only; every new column is nullable, so existing rows are untouched
-- and read as "no applier result" / "no recorded reason".

-- An entry written for a change applied through its owning service carries
-- the service's id and official number, so other nodes and the origin can
-- replace their provisional copies. change_id lets the origin match the entry
-- to its own command.
ALTER TABLE federation_log
    ADD COLUMN IF NOT EXISTS change_id       TEXT,
    ADD COLUMN IF NOT EXISTS applied_by      TEXT,
    ADD COLUMN IF NOT EXISTS server_id       TEXT,
    ADD COLUMN IF NOT EXISTS official_number TEXT,
    ADD COLUMN IF NOT EXISTS applied_data    JSONB;

-- The reason and the service's error code are kept with each settled change,
-- so a resent changeId is answered with the same explanation, and a child
-- change can see why its parent was rejected.
ALTER TABLE federation_changes
    ADD COLUMN IF NOT EXISTS reason     TEXT,
    ADD COLUMN IF NOT EXISTS error_code TEXT;

-- A parked change keeps its user, so resolving it in the node's favour can
-- still apply it through the owning service as that user.
ALTER TABLE federation_conflicts
    ADD COLUMN IF NOT EXISTS user_id TEXT;
