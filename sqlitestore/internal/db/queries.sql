-- name: InsertWorkflowEntity :one
-- Start: one row per id. A duplicate inserts nothing and returns no row. A due entity runs at once; one that
-- starts in an idle state waits (NULL next_run_at).
INSERT INTO workflow_entities (id, definition, version, status, payload, parent_id, next_run_at, created_at, updated_at)
VALUES (
    sqlc.arg(id), sqlc.arg(definition), sqlc.arg(version), sqlc.arg(status), sqlc.arg(payload), sqlc.narg(parent_id),
    CASE WHEN CAST(sqlc.arg(due) AS BOOLEAN) THEN CAST(sqlc.arg(now) AS INTEGER) END, sqlc.arg(now), sqlc.arg(now)
)
ON CONFLICT (id) DO NOTHING
RETURNING *;

-- name: GetWorkflowEntity :one
SELECT * FROM workflow_entities
WHERE id = sqlc.arg(id) AND definition = sqlc.arg(definition) AND version = sqlc.arg(version);

-- name: GetWorkflowEntityVersion :one
-- Which definition, and which version of it, the entity belongs to.
SELECT definition, version FROM workflow_entities
WHERE id = sqlc.arg(id);

-- name: LockWorkflowEntity :one
-- Reads the row for one step, if the caller may move it: the holder of its lease, or, with no lease token,
-- anyone while no lease is live. No row is a conflict. The transaction of the step took the write lock when it
-- began, so no other writer changes the row before the step ends.
SELECT * FROM workflow_entities
WHERE id = sqlc.arg(id) AND definition = sqlc.arg(definition) AND version = sqlc.arg(version)
  AND (lease_token = sqlc.narg(lease_token)
       OR (sqlc.narg(lease_token) IS NULL AND (lease_until IS NULL OR lease_until < CAST(sqlc.arg(now) AS INTEGER))));

-- name: ClaimWorkflowEntity :one
-- Counts an attempt, if the entity is still in status and the caller may move it (as in LockWorkflowEntity).
UPDATE workflow_entities
SET attempts = attempts + 1, updated_at = sqlc.arg(now)
WHERE id = sqlc.arg(id) AND definition = sqlc.arg(definition) AND version = sqlc.arg(version)
  AND status = sqlc.arg(status)
  AND (lease_token = sqlc.narg(lease_token)
       OR (sqlc.narg(lease_token) IS NULL AND (lease_until IS NULL OR lease_until < sqlc.arg(now))))
RETURNING *;

-- name: MoveWorkflowEntity :one
-- The status write that ends a step, on a row the step has read. A due entity runs again at once; one that comes
-- to rest waits, and a final one is finished.
UPDATE workflow_entities
SET status = sqlc.arg(status),
    attempts = sqlc.arg(attempts),
    cause = sqlc.arg(cause),
    payload = sqlc.arg(payload),
    next_run_at = CASE WHEN CAST(sqlc.arg(due) AS BOOLEAN) THEN CAST(sqlc.arg(now) AS INTEGER) END,
    finished_at = CASE WHEN CAST(sqlc.arg(final) AS BOOLEAN) THEN sqlc.arg(now) END,
    updated_at = sqlc.arg(now)
WHERE id = sqlc.arg(id)
RETURNING *;

-- name: WakeFinishedWorkflowParent :execrows
-- Makes the parent due when none of its children is unfinished. Run in the transaction that finished a child: that
-- transaction holds the write lock, so children that finish together are serialised, and the last to commit sees
-- every other one finished.
UPDATE workflow_entities
SET updated_at = sqlc.arg(now), next_run_at = sqlc.arg(now)
WHERE workflow_entities.id = sqlc.arg(id)
  AND workflow_entities.finished_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM workflow_entities AS c WHERE c.parent_id = workflow_entities.id AND c.finished_at IS NULL);

-- name: WorkflowChildrenFinished :one
-- Whether every child of the parent is finished; a parent with no children has nothing to wait for.
SELECT CAST(NOT EXISTS (
    SELECT 1 FROM workflow_entities
    WHERE parent_id = CAST(sqlc.arg(id) AS TEXT) AND finished_at IS NULL
) AS BOOLEAN) AS finished;

-- name: LeaseDueWorkflowEntities :many
-- Leases up to batch due rows of the definitions to this run: due (next_run_at has come), and not held by a live
-- lease. Each row is leased under a token of its own, made as the row is updated (randomblob is not constant: it runs
-- for every row, not once for the statement) and returned with the row, so the run that holds one entity is fenced out
-- of every other that the scan leased. keys is a JSON array of name:version. The statement runs under the write lock,
-- so two drivers never take the same row: the one that comes second finds it held.
UPDATE workflow_entities
SET lease_token = lower(hex(randomblob(16))),
    lease_until = CAST(sqlc.arg(now) AS INTEGER) + CAST(sqlc.arg(ttl_ms) AS INTEGER),
    updated_at = sqlc.arg(now)
WHERE id IN (
    SELECT due.id FROM workflow_entities AS due
    WHERE (due.definition || ':' || due.version) IN (SELECT value FROM json_each(CAST(sqlc.arg(keys) AS TEXT)))
      AND due.next_run_at <= sqlc.arg(now)
      AND (due.lease_until IS NULL OR due.lease_until < sqlc.arg(now))
      AND due.cancelled_at IS NULL
    ORDER BY due.next_run_at, due.id
    LIMIT CAST(sqlc.arg(batch) AS INTEGER)
)
RETURNING id, definition, version, lease_token;

-- name: LeaseWorkflowEntity :one
-- Leases one row to a run in a request: only if no live lease holds it and it is not waiting for a later
-- next_run_at (a retry's backoff). No row: see GetWorkflowLease for why.
UPDATE workflow_entities
SET lease_token = CAST(sqlc.arg(token) AS TEXT),
    lease_until = CAST(sqlc.arg(now) AS INTEGER) + CAST(sqlc.arg(ttl_ms) AS INTEGER),
    updated_at = sqlc.arg(now)
WHERE id = sqlc.arg(id)
  AND (lease_until IS NULL OR lease_until < sqlc.arg(now))
  AND (next_run_at IS NULL OR next_run_at <= sqlc.arg(now))
  AND cancelled_at IS NULL
RETURNING id, definition, version, lease_token;

-- name: GetWorkflowLease :one
-- Why LeaseWorkflowEntity took no row: how long a live lease still holds it, and how long until it is due, in
-- milliseconds (zero or less: not held, or due).
SELECT status,
       CAST(cancelled_at IS NOT NULL AS BOOLEAN) AS cancelled,
       CAST(COALESCE(lease_until - CAST(sqlc.arg(now) AS INTEGER), 0) AS INTEGER) AS leased_ms,
       CAST(COALESCE(next_run_at - CAST(sqlc.arg(now) AS INTEGER), 0) AS INTEGER) AS due_in_ms
FROM workflow_entities
WHERE id = sqlc.arg(id);

-- name: LockLeasedWorkflowEntity :one
-- Reads a row its lease holder is about to release, in a transaction that holds the write lock. No row: the lease
-- was lost to another run.
SELECT id FROM workflow_entities
WHERE id = sqlc.arg(id) AND lease_token = sqlc.arg(lease_token);

-- name: ReleaseWorkflowEntity :execrows
-- Ends a lease and says when the entity runs next: after after_ms milliseconds, or, with NULL, not until something
-- makes it due (it rests).
UPDATE workflow_entities
SET lease_token = NULL,
    lease_until = NULL,
    -- A finished entity, cancelled ones included, is not to run again, whatever its last run asked for: a run that was
    -- stopped after its final move would otherwise make it due.
    next_run_at = CASE WHEN finished_at IS NULL THEN CAST(sqlc.arg(now) AS INTEGER) + CAST(sqlc.narg(after_ms) AS INTEGER) END,
    updated_at = sqlc.arg(now)
WHERE id = sqlc.arg(id) AND lease_token = sqlc.arg(lease_token);

-- name: NextWorkflowDue :one
-- Milliseconds until the next row of the definitions is to run (or its lease runs out). keys is a JSON array of
-- name:version.
SELECT CAST((CASE WHEN lease_until > next_run_at THEN lease_until ELSE next_run_at END) - CAST(sqlc.arg(now) AS INTEGER) AS INTEGER) AS wait_ms
FROM workflow_entities
WHERE (definition || ':' || version) IN (SELECT value FROM json_each(CAST(sqlc.arg(keys) AS TEXT)))
  AND next_run_at IS NOT NULL
ORDER BY wait_ms
LIMIT 1;

-- name: CancelWorkflowEntity :one
-- Cancels an entity of the definition, of any version, that is not finished: it keeps its status, is due no more, and
-- counts as finished for the join of its parent. No row: it does not exist, or is finished already.
UPDATE workflow_entities
SET updated_at = sqlc.arg(now), cancelled_at = sqlc.arg(now), finished_at = sqlc.arg(now), next_run_at = NULL
WHERE id = sqlc.arg(id) AND definition = sqlc.arg(definition) AND finished_at IS NULL
RETURNING parent_id;
