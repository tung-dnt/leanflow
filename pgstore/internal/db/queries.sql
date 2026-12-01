-- name: InsertWorkflowEntity :one
-- Start: one row per id. A duplicate inserts nothing and returns no row. A due entity runs at once; one that
-- starts in an idle state waits (NULL next_run_at).
INSERT INTO workflow_entities (id, definition, version, status, payload, parent_id, next_run_at)
VALUES (
    sqlc.arg(id)::text, sqlc.arg(definition)::text, sqlc.arg(version)::integer, sqlc.arg(status)::text, sqlc.arg(payload)::jsonb,
    sqlc.narg(parent_id)::text, CASE WHEN sqlc.arg(due)::boolean THEN NOW() END
)
ON CONFLICT (id) DO NOTHING
RETURNING *;

-- name: GetWorkflowEntity :one
SELECT * FROM workflow_entities
WHERE id = sqlc.arg(id)::text AND definition = sqlc.arg(definition)::text AND version = sqlc.arg(version)::integer;

-- name: GetWorkflowEntityVersion :one
-- Which definition, and which version of it, the entity belongs to.
SELECT definition, version FROM workflow_entities
WHERE id = sqlc.arg(id)::text;

-- name: LockWorkflowEntity :one
-- Locks the row for one step, if the caller may move it: the holder of its lease, or, with no lease token,
-- anyone while no lease is live. No row is a conflict.
SELECT * FROM workflow_entities
WHERE id = sqlc.arg(id)::text AND definition = sqlc.arg(definition)::text AND version = sqlc.arg(version)::integer
  AND (lease_token = sqlc.narg(lease_token)::uuid
       OR (sqlc.narg(lease_token)::uuid IS NULL AND (lease_until IS NULL OR lease_until < NOW())))
FOR UPDATE;

-- name: ClaimWorkflowEntity :one
-- Counts an attempt, if the entity is still in status and the caller may move it (as in LockWorkflowEntity).
UPDATE workflow_entities
SET attempts = attempts + 1, updated_at = NOW()
WHERE id = sqlc.arg(id)::text AND definition = sqlc.arg(definition)::text AND version = sqlc.arg(version)::integer
  AND status = sqlc.arg(status)::text
  AND (lease_token = sqlc.narg(lease_token)::uuid
       OR (sqlc.narg(lease_token)::uuid IS NULL AND (lease_until IS NULL OR lease_until < NOW())))
RETURNING *;

-- name: MoveWorkflowEntity :one
-- The status write that ends a step, on a row the step has locked. A due entity runs again at once; one that comes
-- to rest waits, and a final one is finished.
UPDATE workflow_entities
SET status = sqlc.arg(status)::text,
    attempts = sqlc.arg(attempts)::integer,
    cause = sqlc.arg(cause)::text,
    payload = sqlc.arg(payload)::jsonb,
    next_run_at = CASE WHEN sqlc.arg(due)::boolean THEN NOW() END,
    finished_at = CASE WHEN sqlc.arg(final)::boolean THEN NOW() END,
    updated_at = NOW()
WHERE id = sqlc.arg(id)::text
RETURNING *;

-- name: LockWorkflowParent :exec
-- Serialises the children of one parent that finish at the same time: each takes this lock before it counts its
-- siblings, so the last one to commit sees every other one finished.
SELECT id FROM workflow_entities
WHERE id = sqlc.arg(id)::text
FOR UPDATE;

-- name: WakeFinishedWorkflowParent :execrows
-- Makes the parent due when none of its children is unfinished. Run after LockWorkflowParent in the same transaction.
UPDATE workflow_entities p
SET next_run_at = NOW(), updated_at = NOW()
WHERE p.id = sqlc.arg(id)::text
  AND p.finished_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM workflow_entities c WHERE c.parent_id = p.id AND c.finished_at IS NULL);

-- name: WorkflowChildrenFinished :one
-- Whether every child of the parent is finished; a parent with no children has nothing to wait for.
SELECT NOT EXISTS (
    SELECT 1 FROM workflow_entities
    WHERE parent_id = sqlc.arg(id)::text AND finished_at IS NULL
)::boolean AS finished;

-- name: LeaseDueWorkflowEntities :many
-- Leases up to batch due rows of the definitions to this run: due (next_run_at has come), and not held by a live
-- lease. SKIP LOCKED keeps two drivers from waiting on, or taking, the same row.
WITH due AS (
    SELECT id FROM workflow_entities
    WHERE (definition || ':' || version) = ANY(sqlc.arg(keys)::text[])
      AND next_run_at <= NOW()
      AND (lease_until IS NULL OR lease_until < NOW())
      AND cancelled_at IS NULL
    ORDER BY next_run_at, id
    LIMIT sqlc.arg(batch)::integer
    FOR UPDATE SKIP LOCKED
)
UPDATE workflow_entities w
SET lease_token = gen_random_uuid(),
    lease_until = NOW() + sqlc.arg(ttl_ms)::bigint * INTERVAL '1 millisecond',
    updated_at = NOW()
FROM due
WHERE w.id = due.id
RETURNING w.id, w.definition, w.version, w.lease_token;

-- name: LeaseWorkflowEntity :one
-- Leases one row to a run in a request: only if no live lease holds it and it is not waiting for a later
-- next_run_at (a retry's backoff). No row: see GetWorkflowLease for why.
UPDATE workflow_entities
SET lease_token = gen_random_uuid(),
    lease_until = NOW() + sqlc.arg(ttl_ms)::bigint * INTERVAL '1 millisecond',
    updated_at = NOW()
WHERE id = sqlc.arg(id)::text
  AND (lease_until IS NULL OR lease_until < NOW())
  AND (next_run_at IS NULL OR next_run_at <= NOW())
  AND cancelled_at IS NULL
RETURNING id, definition, version, lease_token;

-- name: GetWorkflowLease :one
-- Why LeaseWorkflowEntity took no row: how long a live lease still holds it, and how long until it is due, in
-- milliseconds (zero or less: not held, or due).
SELECT status,
       (cancelled_at IS NOT NULL)::boolean AS cancelled,
       COALESCE((EXTRACT(EPOCH FROM (lease_until - NOW())) * 1000)::bigint, 0)::bigint AS leased_ms,
       COALESCE((EXTRACT(EPOCH FROM (next_run_at - NOW())) * 1000)::bigint, 0)::bigint AS due_in_ms
FROM workflow_entities
WHERE id = sqlc.arg(id)::text;

-- name: LockLeasedWorkflowEntity :one
-- Locks a row its lease holder is about to release. No row: the lease was lost to another run.
SELECT id FROM workflow_entities
WHERE id = sqlc.arg(id)::text AND lease_token = sqlc.arg(lease_token)::uuid
FOR UPDATE;

-- name: ReleaseWorkflowEntity :execrows
-- Ends a lease and says when the entity runs next: after after_ms milliseconds, or, with NULL, not until something
-- makes it due (it rests).
UPDATE workflow_entities
SET lease_token = NULL,
    lease_until = NULL,
    -- A finished entity, cancelled ones included, is not to run again, whatever its last run asked for: a run that was
    -- stopped after its final move would otherwise make it due.
    next_run_at = CASE WHEN finished_at IS NULL THEN NOW() + sqlc.narg(after_ms)::bigint * INTERVAL '1 millisecond' END,
    updated_at = NOW()
WHERE id = sqlc.arg(id)::text AND lease_token = sqlc.arg(lease_token)::uuid;

-- name: NextWorkflowDue :one
-- Milliseconds until the next row of the definitions is to run (or its lease runs out), from the database's clock.
SELECT (EXTRACT(EPOCH FROM (GREATEST(next_run_at, lease_until) - NOW())) * 1000)::bigint AS wait_ms
FROM workflow_entities
WHERE (definition || ':' || version) = ANY(sqlc.arg(keys)::text[])
  AND next_run_at IS NOT NULL
ORDER BY GREATEST(next_run_at, lease_until)
LIMIT 1;

-- name: CancelWorkflowEntity :one
-- Cancels an entity of the definition, of any version, that is not finished: it keeps its status, is due no more, and
-- counts as finished for the join of its parent. No row: it does not exist, or is finished already.
UPDATE workflow_entities
SET cancelled_at = NOW(), finished_at = NOW(), next_run_at = NULL, updated_at = NOW()
WHERE id = sqlc.arg(id)::text AND definition = sqlc.arg(definition)::text AND finished_at IS NULL
RETURNING parent_id;
