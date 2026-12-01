-- Every workflow entity of every definition: pgstore's Store keeps its status here, and the Driver leases the
-- due rows from here. Domain tables stay typed; a step writes them in the same transaction as its status.
CREATE TABLE workflow_entities (
    id          TEXT PRIMARY KEY CHECK (length(id) BETWEEN 1 AND 200),
    definition  TEXT NOT NULL CHECK (length(definition) BETWEEN 1 AND 200),
    -- The version of the definition that started the entity, and the only one that runs it.
    version     INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    status      TEXT NOT NULL CHECK (length(status) BETWEEN 1 AND 200),
    attempts    INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- When the driver is to run the entity next; NULL while it rests in an idle or final state.
    next_run_at TIMESTAMPTZ,
    -- Why the entity failed; empty unless it is in the definition's failed state.
    cause       TEXT NOT NULL DEFAULT '',
    payload     JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- The entity that started this one as a child, and waits for it to finish.
    parent_id   TEXT REFERENCES workflow_entities (id),
    -- The run that holds the entity: only it may move the entity until lease_until has passed.
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    -- When the entity reached a final state, or was cancelled; NULL while it is not finished.
    finished_at TIMESTAMPTZ,
    -- When the entity was cancelled: it stays in its status, and nothing moves it again.
    cancelled_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL))
);

-- The driver's scan: only rows that are to run again are indexed, however many finished rows the table keeps.
CREATE INDEX workflow_entities_due_idx ON workflow_entities (next_run_at) WHERE next_run_at IS NOT NULL;

-- A parent's join: its children, and which of them are not finished.
CREATE INDEX workflow_entities_parent_idx ON workflow_entities (parent_id) WHERE parent_id IS NOT NULL;
