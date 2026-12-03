package sqlitestore_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/sqlitestore"
	workflow "github.com/tung-dnt/leanflow/workflow"
)

// state is a state of the test workflows.
type state = workflow.State

var errBoom = errors.New("boom")

// data is the payload of the entities of the database tests.
type data struct {
	Title string         `json:"title"`
	Tags  []string       `json:"tags,omitempty"`
	Seen  map[string]int `json:"seen,omitempty"`
}

type (
	entity  = sqlitestore.Instance[data]
	sqlDef  = workflow.Definition[*entity, *sql.Tx]
	sqlEdge = workflow.Transition[*entity, *sql.Tx]
	doFunc  = func(context.Context, *entity, any) error
)

var sequence atomic.Int64

// unique returns a name that no other test has, and no repeat of this one (-count) either. Every test has a database of
// its own, so this keeps the definitions and ids of one test apart inside it.
func unique(t *testing.T, what string) string {
	t.Helper()

	return fmt.Sprintf("%s.%s.%d", strings.ReplaceAll(t.Name(), "/", "."), what, sequence.Add(1))
}

// write is what a Commit of these tests does: it adds a row to the domain table, through the transaction of its step.
func write(ctx context.Context, tx *sql.Tx, id, step string) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_test_writes (entity, step) VALUES (?, ?)`, id, step); err != nil {
		return fmt.Errorf("write %q of %q: %w", step, id, err)
	}

	return nil
}

// committing is a Commit that writes the step it is given.
func committing(step string) func(context.Context, *sql.Tx, *entity) error {
	return func(ctx context.Context, tx *sql.Tx, e *entity) error { return write(ctx, tx, e.ID, step) }
}

// writesOf are the steps that the Commits wrote for the entity, in the order they were written.
func writesOf(t *testing.T, db *sql.DB, id string) []string {
	t.Helper()

	rows, err := db.QueryContext(t.Context(), `SELECT step FROM workflow_test_writes WHERE entity = ? ORDER BY seq`, id)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, rows.Close()) })

	var steps []string
	for rows.Next() {
		var step string
		require.NoError(t, rows.Scan(&step))
		steps = append(steps, step)
	}
	require.NoError(t, rows.Err())

	return steps
}

// workflowRow is a row of workflow_entities as it is stored: times are unix milliseconds, and a NULL column is Valid
// false.
type workflowRow struct {
	ID          string
	Definition  string
	Version     int64
	Status      string
	Attempts    int64
	NextRunAt   sql.NullInt64
	Cause       string
	Payload     string
	ParentID    sql.NullString
	LeaseToken  sql.NullString
	LeaseUntil  sql.NullInt64
	FinishedAt  sql.NullInt64
	CancelledAt sql.NullInt64
	CreatedAt   int64
	UpdatedAt   int64
}

// loadRow reads the row of the entity, and fails with sql.ErrNoRows if there is none.
func loadRow(ctx context.Context, db *sql.DB, definition, id string) (workflowRow, error) {
	var r workflowRow
	err := db.QueryRowContext(ctx, `SELECT id, definition, version, status, attempts, next_run_at, cause, payload, parent_id,
		lease_token, lease_until, finished_at, cancelled_at, created_at, updated_at
		FROM workflow_entities WHERE id = ? AND definition = ?`, id, definition).Scan(
		&r.ID, &r.Definition, &r.Version, &r.Status, &r.Attempts, &r.NextRunAt, &r.Cause, &r.Payload, &r.ParentID,
		&r.LeaseToken, &r.LeaseUntil, &r.FinishedAt, &r.CancelledAt, &r.CreatedAt, &r.UpdatedAt)

	return r, err
}

// rowOf is the row of the entity in workflow_entities, as it is now.
func rowOf(t *testing.T, db *sql.DB, definition, id string) workflowRow {
	t.Helper()

	row, err := loadRow(t.Context(), db, definition, id)
	require.NoError(t, err)

	return row
}

// now is the clock that leases and next_run_at are kept by: the store takes its times from Go, in unix milliseconds.
func now() time.Time { return time.Now() }

// takeLease makes the entity held, as a run that leased it does, and returns the token of the holder.
func takeLease(t *testing.T, db *sql.DB, id string, ttl time.Duration) string {
	t.Helper()

	raw := make([]byte, 16)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	var token string
	err = db.QueryRowContext(t.Context(), `UPDATE workflow_entities SET lease_token = ?, lease_until = ? WHERE id = ? RETURNING lease_token`,
		hex.EncodeToString(raw), now().Add(ttl).UnixMilli(), id).Scan(&token)
	require.NoError(t, err)

	return token
}

// expireLease makes the lease of the entity run out, one second ago.
func expireLease(t *testing.T, db *sql.DB, id string) {
	t.Helper()

	_, err := db.ExecContext(t.Context(), `UPDATE workflow_entities SET lease_until = ? WHERE id = ?`, now().Add(-time.Second).UnixMilli(), id)
	require.NoError(t, err)
}

// dueInMs is how long it is until the entity runs next, in milliseconds.
func dueInMs(t *testing.T, db *sql.DB, id string) int64 {
	t.Helper()

	var due sql.NullInt64
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT next_run_at FROM workflow_entities WHERE id = ?`, id).Scan(&due))
	require.True(t, due.Valid, "the entity is due at some time")

	return due.Int64 - now().UnixMilli()
}

// until polls cond until it holds. The bound is only there for a test that would hang: the result of a test never
// depends on how soon cond holds.
func until(t *testing.T, what string, cond func() (bool, error)) {
	t.Helper()

	deadline := time.Now().Add(30 * time.Second)
	for {
		ok, err := cond()
		require.NoError(t, err)
		if ok {
			return
		}
		require.True(t, time.Now().Before(deadline), "timed out waiting until %s", what)
		time.Sleep(5 * time.Millisecond)
	}
}

// await receives from ch, and fails the test if nothing comes within a bound that only a hung test reaches: a test
// that waits for a channel for ever would also hold up the join of every driver that it started.
func await[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()

	select {
	case v := <-ch:
		return v
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for "+what)

		var none T

		return none
	}
}

// block holds a Do until the test lets it go, or its context ends, as the context of a Do does when a driver is
// stopped: a Do that outlived a test that failed would hold up the join of the driver.
func block(ctx context.Context, release <-chan struct{}) {
	select {
	case <-release:
	case <-ctx.Done():
	}
}

// statusIs holds when the entity is in the state.
func statusIs(t *testing.T, db *sql.DB, definition, id string, want state) func() (bool, error) {
	t.Helper()

	return func() (bool, error) {
		row, err := loadRow(t.Context(), db, definition, id)

		return err == nil && state(row.Status) == want, err
	}
}

// flow is one workflow on a test database: its definition, the store that keeps its entities, and the orchestrator.
type flow struct {
	def   sqlDef
	store *sqlitestore.Store[data]
	o     *workflow.Orchestrator[*entity, *sql.Tx]
}

func newFlow(t *testing.T, db *sql.DB, def sqlDef) *flow {
	t.Helper()

	store, err := sqlitestore.NewStore[data](db, def)
	require.NoError(t, err)
	o, err := workflow.New(def, store)
	require.NoError(t, err)

	return &flow{def: def, store: store, o: o}
}

// start takes the entity in, in the initial state.
func (f *flow) start(t *testing.T, id string) {
	t.Helper()

	res, err := f.o.Start(t.Context(), id, &entity{ID: id})
	require.NoError(t, err)
	require.Equal(t, workflow.Advanced, res.Outcome)
}

// stepped is queued > stepped > done. Its steps run the Do that the caller gives (nil: none) and write their name in
// their Commit; the states that are not at rest have the declared edge that a Fail takes.
func stepped(name string, one, two doFunc) sqlDef {
	return sqlDef{
		Name:   name,
		Finals: []state{"done"},
		Failed: "failed",
		Transitions: []sqlEdge{
			{To: "queued", Commit: committing("start")},
			{From: "queued", To: "stepped", Do: one, Commit: committing("one")},
			{From: "stepped", To: "done", Do: two, Commit: committing("two")},
			{From: "queued", To: "failed", When: workflow.Never[*entity], Commit: committing("failed")},
			{From: "stepped", To: "failed", When: workflow.Never[*entity], Commit: committing("failed")},
		},
	}
}

// resting is queued, with an idle state (parked) to wait in and a final one (done).
func resting(name string) sqlDef {
	return sqlDef{
		Name:   name,
		Idles:  []state{"parked"},
		Finals: []state{"done"},
		Failed: "failed",
		Transitions: []sqlEdge{
			{To: "queued", Commit: committing("start")},
			{From: "queued", To: "parked"},
			{From: "parked", To: "queued"},
			{From: "queued", To: "done"},
			{From: "queued", To: "failed", When: workflow.Never[*entity]},
		},
	}
}

// leafOf is queued > done, the workflow of a child. Its initial Commit and its step write "leaf-start" and "leaf".
func leafOf(name string, do doFunc) sqlDef {
	return sqlDef{
		Name:   name,
		Finals: []state{"done"},
		Failed: "failed",
		Transitions: []sqlEdge{
			{To: "queued", Commit: committing("leaf-start")},
			{From: "queued", To: "done", Do: do, Commit: committing("leaf")},
			{From: "queued", To: "failed", When: workflow.Never[*entity], Commit: committing("leaf-failed")},
		},
	}
}

// parentOf is ready > waiting > merged. Its first step starts the children that kids makes, in its own Commit and
// through the store of their workflow; it then waits in the idle state waiting, which joins to merged.
func parentOf(name string, leaves *sqlitestore.Store[data], kids func(parent *entity) []*entity) sqlDef {
	return sqlDef{
		Name:   name,
		Idles:  []state{"waiting"},
		Finals: []state{"merged"},
		Failed: "failed",
		Joins:  map[state]state{"waiting": "merged"},
		Transitions: []sqlEdge{
			{To: "ready", Commit: committing("start")},
			{From: "ready", To: "waiting", Commit: func(ctx context.Context, tx *sql.Tx, e *entity) error {
				if err := write(ctx, tx, e.ID, "fan-out"); err != nil {
					return err
				}

				return leaves.StartChildren(ctx, tx, e.ID, kids(e)...)
			}},
			{From: "waiting", To: "merged", Commit: committing("join")},
			{From: "ready", To: "failed", When: workflow.Never[*entity], Commit: committing("failed")},
			{From: "waiting", To: "failed", When: workflow.Never[*entity], Commit: committing("failed")},
		},
	}
}

// childrenOf makes n children, with ids that start with prefix.
func childrenOf(prefix string, n int) []*entity {
	kids := make([]*entity, n)
	for i := range kids {
		kids[i] = &entity{ID: prefix + "/" + strconv.Itoa(i), Payload: data{Title: "child " + strconv.Itoa(i)}}
	}

	return kids
}

func TestNewStore__RejectsWhatIsNoStore(t *testing.T) {
	db := newDB(t)
	t.Run("no database", func(t *testing.T) {
		store, err := sqlitestore.NewStore[data](nil, stepped("wf", nil, nil))

		require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		assert.Nil(t, store)
	})
	t.Run("no name", func(t *testing.T) {
		store, err := sqlitestore.NewStore[data](db, stepped("", nil, nil))

		require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		assert.Nil(t, store)
	})
	t.Run("no initial transition", func(t *testing.T) {
		def := stepped("wf", nil, nil)
		def.Transitions = def.Transitions[1:]

		store, err := sqlitestore.NewStore[data](db, def)

		require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		assert.Nil(t, store)
	})
}

func TestStore__LoadOfAnEntityThatIsNotThereWrapsErrNotFound(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	other := newFlow(t, db, stepped(unique(t, "other"), nil, nil))
	id := unique(t, "id")
	other.start(t, id)

	got, err := f.store.Load(t.Context(), id)

	require.ErrorIs(t, err, sqlitestore.ErrNotFound, "the id is another workflow's entity")
	assert.Nil(t, got)

	_, err = f.store.Load(t.Context(), unique(t, "nothing"))

	require.ErrorIs(t, err, sqlitestore.ErrNotFound)
}

func TestStore__InsertStoresTheEntityInItsInitialStateWithItsPayloadAsJSON(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	payload := data{Title: "ünï", Tags: []string{"a", "b"}, Seen: map[string]int{"x": 1}}

	inserted, err := f.store.Insert(t.Context(), &entity{ID: id, Status: "whatever it says", Payload: payload}, func(tx *sql.Tx) error {
		return write(t.Context(), tx, id, "start")
	})

	require.NoError(t, err)
	assert.True(t, inserted)
	got, err := f.store.Load(t.Context(), id)
	require.NoError(t, err)
	assert.Equal(t, &entity{ID: id, Status: "queued", Payload: payload}, got)
	row := rowOf(t, db, f.def.Name, id)
	assert.JSONEq(t, `{"title":"ünï","tags":["a","b"],"seen":{"x":1}}`, row.Payload)
	assert.True(t, row.NextRunAt.Valid, "an entity that is not at rest is due at once")
	assert.False(t, row.LeaseToken.Valid)
	assert.False(t, row.ParentID.Valid)
	assert.False(t, row.FinishedAt.Valid)
	assert.Equal(t, []string{"start"}, writesOf(t, db, id))
}

func TestStore__InsertOfAnIDThatExistsInsertsNothingAndRunsNoCommit(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	_, err := f.store.Insert(t.Context(), &entity{ID: id, Payload: data{Title: "first"}}, func(tx *sql.Tx) error {
		return write(t.Context(), tx, id, "start")
	})
	require.NoError(t, err)

	committed := false
	inserted, err := f.store.Insert(t.Context(), &entity{ID: id, Payload: data{Title: "second"}}, func(tx *sql.Tx) error {
		committed = true

		return write(t.Context(), tx, id, "start")
	})

	require.NoError(t, err)
	assert.False(t, inserted)
	assert.False(t, committed, "the Commit of an insert that found the entity there has nothing to commit with")
	assert.Equal(t, []string{"start"}, writesOf(t, db, id))
	got, err := f.store.Load(t.Context(), id)
	require.NoError(t, err)
	assert.Equal(t, "first", got.Payload.Title)
}

func TestStart__AnInitialCommitThatFailsStoresNothing(t *testing.T) {
	db := newDB(t)
	def := stepped(unique(t, "wf"), nil, nil)
	def.Transitions[0].Commit = func(ctx context.Context, tx *sql.Tx, e *entity) error {
		if err := write(ctx, tx, e.ID, "start"); err != nil {
			return err
		}

		return errBoom
	}
	f := newFlow(t, db, def)
	id := unique(t, "id")

	_, err := f.o.Start(t.Context(), id, &entity{ID: id})

	require.ErrorIs(t, err, errBoom)
	_, err = f.store.Load(t.Context(), id)
	require.ErrorIs(t, err, sqlitestore.ErrNotFound, "no entity of a Commit that failed")
	assert.Empty(t, writesOf(t, db, id), "and none of its writes")
}

func TestStore__AnEntityIsDueUnlessItRestsInAnIdleOrFinalState(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	f := newFlow(t, db, resting(unique(t, "wf")))
	id := unique(t, "id")
	f.start(t, id)
	assert.True(t, rowOf(t, db, f.def.Name, id).NextRunAt.Valid, "a started entity is due")

	moveTo := func(from, to state) workflowRow {
		t.Helper()

		e, err := f.store.Load(ctx, id)
		require.NoError(t, err)
		moved, err := f.store.Transition(ctx, e, from, to, nil)
		require.NoError(t, err)
		assert.Equal(t, to, moved.Status)

		return rowOf(t, db, f.def.Name, id)
	}

	row := moveTo("queued", "parked")
	assert.False(t, row.NextRunAt.Valid, "an idle entity waits for something to make it due")
	assert.False(t, row.FinishedAt.Valid)

	row = moveTo("parked", "queued")
	assert.True(t, row.NextRunAt.Valid, "an entity that leaves its rest is due")

	row = moveTo("queued", "done")
	assert.False(t, row.NextRunAt.Valid, "a final entity is never due")
	assert.True(t, row.FinishedAt.Valid, "and is finished")

	t.Run("an entity that starts in an idle state waits", func(t *testing.T) {
		def := resting(unique(t, "waiter"))
		def.Transitions[0] = sqlEdge{To: "parked"}
		waiter := newFlow(t, db, def)
		waiterID := unique(t, "id")
		waiter.start(t, waiterID)

		assert.False(t, rowOf(t, db, def.Name, waiterID).NextRunAt.Valid)
	})
}

func TestStore__ATransitionKeepsThePayloadAndResetsAttemptsExceptIntoFailed(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)

	e, err = f.store.Claim(ctx, e)
	require.NoError(t, err)
	e, err = f.store.Claim(ctx, e)
	require.NoError(t, err)
	assert.Equal(t, 2, e.Attempts, "a claim counts an attempt on the stored entity")
	assert.EqualValues(t, 2, rowOf(t, db, f.def.Name, id).Attempts)

	e.Payload = data{Title: "what the Do made", Tags: []string{"x"}}
	moved, err := f.store.Transition(ctx, e, "queued", "stepped", nil)

	require.NoError(t, err)
	assert.Equal(t, &entity{ID: id, Status: "stepped", Payload: data{Title: "what the Do made", Tags: []string{"x"}}}, moved,
		"the new status and the payload come back as stored, and the attempts of the old state are not the new state's")
	assert.EqualValues(t, 0, rowOf(t, db, f.def.Name, id).Attempts)

	e, err = f.store.Claim(ctx, moved)
	require.NoError(t, err)
	failing := f.store.WithCause(e, errBoom)
	assert.Empty(t, e.Cause, "WithCause makes a copy")

	failed, err := f.store.Transition(ctx, failing, "stepped", "failed", nil)

	require.NoError(t, err)
	assert.Equal(t, state("failed"), failed.Status)
	assert.Equal(t, 1, failed.Attempts, "the attempts are kept, with the cause, for the entity that failed")
	assert.Equal(t, "boom", failed.Cause)
	row := rowOf(t, db, f.def.Name, id)
	assert.EqualValues(t, 1, row.Attempts)
	assert.Equal(t, "boom", row.Cause)
	assert.True(t, row.FinishedAt.Valid, "a failed entity is finished")
	assert.False(t, row.NextRunAt.Valid)
}

func TestClaim__RefusesAnEntityThatIsNotInTheStatusItWasSeenIn(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	stale := *e
	stale.Status = "stepped"
	before := rowOf(t, db, f.def.Name, id)

	got, err := f.store.Claim(ctx, &stale)

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, got)
	assert.Equal(t, before, rowOf(t, db, f.def.Name, id), "a refused claim counts nothing")
}

// I1: a step's writes and its status are one transaction.
func TestTransition__ACommitThatFailsLeavesNoWriteAndTheRowUnchanged(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	before := rowOf(t, db, f.def.Name, id)
	e.Payload.Title = "a payload that must not be stored"

	got, err := f.store.Transition(ctx, e, "queued", "stepped", func(tx *sql.Tx) error {
		if err := write(ctx, tx, id, "one"); err != nil {
			return err
		}

		return errBoom
	})

	require.ErrorIs(t, err, errBoom)
	assert.Nil(t, got)
	assert.Equal(t, before, rowOf(t, db, f.def.Name, id), "the status, the payload and the schedule are as they were")
	assert.Equal(t, []string{"start"}, writesOf(t, db, id), "and the write of the Commit was rolled back with them")
}

// I1: a peer that moved the entity first gets ErrConflict and is never overwritten.
func TestTransition__AStaleStatusIsAConflictAndTheRowIsUnchanged(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	winner, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	loser, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	winner.Payload.Title = "the winner's"
	_, err = f.store.Transition(ctx, winner, "queued", "stepped", func(tx *sql.Tx) error { return write(ctx, tx, id, "one") })
	require.NoError(t, err)
	after := rowOf(t, db, f.def.Name, id)

	loser.Payload.Title = "the loser's"
	committed := false
	got, err := f.store.Transition(ctx, loser, "queued", "done", func(tx *sql.Tx) error {
		committed = true

		return write(ctx, tx, id, "two")
	})

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, got)
	assert.False(t, committed, "the Commit of a step that lost the entity is not run")
	assert.Equal(t, after, rowOf(t, db, f.def.Name, id), "the winner's row is not overwritten")
	assert.Equal(t, []string{"start", "one"}, writesOf(t, db, id))
}

// I1, under contention: of the runs that loaded the same status, one moves the entity and the rest get ErrConflict.
func TestTransition__OnlyOneOfManyRunsThatLoadedTheSameStatusMovesTheEntity(t *testing.T) {
	db := newDB(t)
	const runs = 16
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	loaded := make([]*entity, runs)
	for i := range loaded {
		var err error
		loaded[i], err = f.store.Load(t.Context(), id)
		require.NoError(t, err)
	}

	ready := make(chan struct{})
	failures := make(chan error, runs)
	var moved, conflicts atomic.Int32
	var wg sync.WaitGroup
	for i := range runs {
		wg.Go(func() {
			<-ready
			_, err := f.store.Transition(t.Context(), loaded[i], "queued", "stepped", func(tx *sql.Tx) error {
				return write(t.Context(), tx, id, fmt.Sprintf("run %d", i))
			})
			switch {
			case err == nil:
				moved.Add(1)
			case errors.Is(err, workflow.ErrConflict):
				conflicts.Add(1)
			default:
				failures <- err
			}
		})
	}
	close(ready)
	wg.Wait()
	close(failures)

	for err := range failures {
		assert.NoError(t, err)
	}
	assert.EqualValues(t, 1, moved.Load())
	assert.EqualValues(t, runs-1, conflicts.Load())
	assert.Len(t, writesOf(t, db, id), 2, "the start, and the one Commit that went with the move")
}

// I1: while a run holds the entity under a lease, a caller that has none is refused; once it has run out, it is not.
func TestTransition__ACallerWithoutALeaseIsRefusedWhileARunHoldsTheEntity(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	takeLease(t, db, id, time.Minute)
	before := rowOf(t, db, f.def.Name, id)
	commit := func(tx *sql.Tx) error { return write(ctx, tx, id, "one") }

	claimed, err := f.store.Claim(ctx, e)
	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, claimed)
	moved, err := f.store.Transition(ctx, e, "queued", "stepped", commit)
	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, moved)
	assert.Equal(t, before, rowOf(t, db, f.def.Name, id), "the holder's row is untouched")
	assert.Equal(t, []string{"start"}, writesOf(t, db, id))

	expireLease(t, db, id)
	moved, err = f.store.Transition(ctx, e, "queued", "stepped", commit)
	require.NoError(t, err, "a lease that has run out holds nothing")
	assert.Equal(t, state("stepped"), moved.Status)
}

func TestTransition__AnEntityThatIsNotThereIsAConflict(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")

	got, err := f.store.Transition(t.Context(), &entity{ID: id, Status: "queued"}, "queued", "stepped", nil)

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, got)
}

// I2: a key stored by twenty Starts at once is one entity.
func TestStart__TwentyConcurrentStartsOfOneKeyStoreOneEntity(t *testing.T) {
	db := newDB(t)
	const starters = 20
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")

	ready := make(chan struct{})
	outcomes := make(chan workflow.Outcome, starters)
	failures := make(chan error, starters)
	var wg sync.WaitGroup
	for range starters {
		wg.Go(func() {
			<-ready
			res, err := f.o.Start(t.Context(), id, &entity{ID: id})
			if err != nil {
				failures <- err

				return
			}
			outcomes <- res.Outcome
		})
	}
	close(ready)
	wg.Wait()
	close(outcomes)
	close(failures)

	for err := range failures {
		assert.NoError(t, err)
	}
	counts := map[workflow.Outcome]int{}
	for outcome := range outcomes {
		counts[outcome]++
	}
	assert.Equal(t, map[workflow.Outcome]int{workflow.Advanced: 1, workflow.Existing: starters - 1}, counts)
	var rows int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM workflow_entities WHERE id = ?`, id).Scan(&rows))
	assert.Equal(t, 1, rows)
	assert.Equal(t, []string{"start"}, writesOf(t, db, id), "the initial Commit ran once, for the Start that stored the entity")
}

func TestStartChildren__TheChildrenAreStoredWithTheParentsMoveOrNotAtAll(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	parents := newFlow(t, db, stepped(unique(t, "parent"), nil, nil))
	pid := unique(t, "parent")
	parents.start(t, pid)
	parent, err := parents.store.Load(ctx, pid)
	require.NoError(t, err)
	kids := childrenOf(pid, 3)

	t.Run("a Commit that fails after starting them stores none of it", func(t *testing.T) {
		_, err := parents.store.Transition(ctx, parent, "queued", "stepped", func(tx *sql.Tx) error {
			if err := leaves.store.StartChildren(ctx, tx, pid, kids...); err != nil {
				return err
			}

			return errBoom
		})

		require.ErrorIs(t, err, errBoom)
		for _, kid := range kids {
			_, err := leaves.store.Load(ctx, kid.ID)
			require.ErrorIs(t, err, sqlitestore.ErrNotFound)
			assert.Empty(t, writesOf(t, db, kid.ID), "nor the writes of the initial Commit of a child")
		}
		assert.Equal(t, state("queued"), state(rowOf(t, db, parents.def.Name, pid).Status))
	})

	t.Run("a Commit that goes through stores them with the move", func(t *testing.T) {
		_, err := parents.store.Transition(ctx, parent, "queued", "stepped", func(tx *sql.Tx) error {
			return leaves.store.StartChildren(ctx, tx, pid, kids...)
		})

		require.NoError(t, err)
		assert.Equal(t, state("stepped"), state(rowOf(t, db, parents.def.Name, pid).Status))
		for _, kid := range kids {
			got, err := leaves.store.Load(ctx, kid.ID)
			require.NoError(t, err)
			assert.Equal(t, &entity{ID: kid.ID, ParentID: pid, Status: "queued", Payload: kid.Payload}, got)
			assert.True(t, rowOf(t, db, leaves.def.Name, kid.ID).NextRunAt.Valid, "a child that is not at rest is due")
			assert.Equal(t, []string{"leaf-start"}, writesOf(t, db, kid.ID), "the initial Commit of a child ran in the same transaction")
		}
	})
}

func TestStartChildren__AChildThatExistsIsAConflictAndNothingOfTheStepIsKept(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	parents := newFlow(t, db, stepped(unique(t, "parent"), nil, nil))
	pid := unique(t, "parent")
	parents.start(t, pid)
	parent, err := parents.store.Load(ctx, pid)
	require.NoError(t, err)
	kids := childrenOf(pid, 3)
	leaves.start(t, kids[2].ID) // started before, and by nobody's step

	_, err = parents.store.Transition(ctx, parent, "queued", "stepped", func(tx *sql.Tx) error {
		return leaves.store.StartChildren(ctx, tx, pid, kids...)
	})

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Equal(t, state("queued"), state(rowOf(t, db, parents.def.Name, pid).Status), "the parent did not move")
	for _, kid := range kids[:2] {
		_, err := leaves.store.Load(ctx, kid.ID)
		require.ErrorIs(t, err, sqlitestore.ErrNotFound, "the children before the one that exists were rolled back")
	}
	assert.False(t, rowOf(t, db, leaves.def.Name, kids[2].ID).ParentID.Valid, "and the one that exists is as it was")
}

// I5, the notification: a parent is made due when its last child is final, failed ones included, and not before.
func TestTransition__AFinishingChildWakesItsParentOnlyWhenEverySiblingIsFinished(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	pid := unique(t, "parent")
	kids := childrenOf(pid, 3)
	parents := newFlow(t, db, parentOf(unique(t, "parent"), leaves.store, func(*entity) []*entity { return kids }))
	parents.start(t, pid)
	res, err := parents.o.Run(ctx, pid)
	require.NoError(t, err)
	require.Equal(t, workflow.Result{State: "waiting", Outcome: workflow.Idle}, res, "the parent fans out and waits")
	assert.False(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "a parent in its join state waits")

	finish := func(kid *entity, to state) {
		t.Helper()

		e, err := leaves.store.Load(ctx, kid.ID)
		require.NoError(t, err)
		if to == "failed" {
			e = leaves.store.WithCause(e, errBoom)
		}
		_, err = leaves.store.Transition(ctx, e, "queued", to, nil)
		require.NoError(t, err)
	}

	finish(kids[0], "done")
	assert.False(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "two siblings are not finished")
	finish(kids[1], "failed")
	assert.False(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "one sibling is not finished")
	finish(kids[2], "done")

	row := rowOf(t, db, parents.def.Name, pid)
	assert.True(t, row.NextRunAt.Valid, "the last child to finish made the parent due")
	assert.Equal(t, state("waiting"), state(row.Status), "waking the parent does not move it: the driver advances it")
}

// I5, the lock: children that finish together are serialised on their parent, so that the last to commit sees every
// other one finished. SQLite has no trigger that sleeps to widen that window: here every transaction takes the write
// lock at BEGIN, so the children are serialised whole, and the last to commit must still see every other one finished.
func TestTransition__ChildrenThatFinishTogetherWakeTheirParent(t *testing.T) {
	db := newDB(t)
	const kidsCount = 8
	ctx := t.Context()
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	pid := unique(t, "parent")
	kids := childrenOf(pid, kidsCount)
	parents := newFlow(t, db, parentOf(unique(t, "parent"), leaves.store, func(*entity) []*entity { return kids }))
	parents.start(t, pid)
	res, err := parents.o.Run(ctx, pid)
	require.NoError(t, err)
	require.Equal(t, state("waiting"), res.State)
	loaded := make([]*entity, kidsCount)
	for i, kid := range kids {
		loaded[i], err = leaves.store.Load(ctx, kid.ID)
		require.NoError(t, err)
	}

	ready := make(chan struct{})
	failures := make(chan error, kidsCount)
	var wg sync.WaitGroup
	for _, kid := range loaded {
		wg.Go(func() {
			<-ready
			if _, err := leaves.store.Transition(ctx, kid, "queued", "done", nil); err != nil {
				failures <- err
			}
		})
	}
	close(ready)
	wg.Wait()
	close(failures)

	for err := range failures {
		assert.NoError(t, err)
	}
	var unfinished int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM workflow_entities WHERE parent_id = ? AND finished_at IS NULL`, pid).Scan(&unfinished))
	assert.Zero(t, unfinished)
	assert.True(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "no child was the last one to see the others finished, and the parent was never woken")
}
