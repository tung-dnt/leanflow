package pgstore_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/pgstore"
	"github.com/tung-dnt/leanflow/pgstore/internal/db"
	workflow "github.com/tung-dnt/leanflow/workflow"
)

// data is the payload of the entities of the database tests.
// state is a state of the test workflows.
type state = workflow.State

var errBoom = errors.New("boom")

type data struct {
	Title string         `json:"title"`
	Tags  []string       `json:"tags,omitempty"`
	Seen  map[string]int `json:"seen,omitempty"`
}

type (
	entity = pgstore.Instance[data]
	pgDef  = workflow.Definition[*entity, pgx.Tx]
	pgEdge = workflow.Transition[*entity, pgx.Tx]
	doFunc = func(context.Context, *entity, any) error
)

var sequence atomic.Int64

// unique returns a name that no other test has, and no repeat of this one (-count) either: the tests share the table
// workflow_entities, so each has a definition and ids of its own, and the driver of one never leases the entities of
// another.
func unique(t *testing.T, what string) string {
	t.Helper()

	return fmt.Sprintf("%s.%s.%d", strings.ReplaceAll(t.Name(), "/", "."), what, sequence.Add(1))
}

// write is what a Commit of these tests does: it adds a row to the domain table, through the transaction of its step.
func write(ctx context.Context, tx pgx.Tx, id, step string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO workflow_test_writes (entity, step) VALUES ($1, $2)`, id, step); err != nil {
		return fmt.Errorf("write %q of %q: %w", step, id, err)
	}

	return nil
}

// committing is a Commit that writes the step it is given.
func committing(step string) func(context.Context, pgx.Tx, *entity) error {
	return func(ctx context.Context, tx pgx.Tx, e *entity) error { return write(ctx, tx, e.ID, step) }
}

// writesOf are the steps that the Commits wrote for the entity, in the order they were written.
func writesOf(t *testing.T, id string) []string {
	t.Helper()

	rows, err := pool.Query(t.Context(), `SELECT step FROM workflow_test_writes WHERE entity = $1 ORDER BY seq`, id)
	require.NoError(t, err)
	steps, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)

	return steps
}

// rowOf is the row of the entity in workflow_entities, as it is now.
func rowOf(t *testing.T, definition, id string) db.WorkflowEntity {
	t.Helper()

	row, err := q.GetWorkflowEntity(t.Context(), db.GetWorkflowEntityParams{ID: id, Definition: definition})
	require.NoError(t, err)

	return row
}

// dbNow is the time of the database: the clock that leases and next_run_at are kept by.
func dbNow(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)

	return now, err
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
func statusIs(t *testing.T, definition, id string, want state) func() (bool, error) {
	t.Helper()

	return func() (bool, error) {
		row, err := q.GetWorkflowEntity(t.Context(), db.GetWorkflowEntityParams{ID: id, Definition: definition})

		return err == nil && state(row.Status) == want, err
	}
}

// flow is one workflow on the test database: its definition, the store that keeps its entities, and the orchestrator.
type flow struct {
	def   pgDef
	store *pgstore.Store[data]
	o     *workflow.Orchestrator[*entity, pgx.Tx]
}

func newFlow(t *testing.T, def pgDef) *flow {
	t.Helper()

	store, err := pgstore.NewStore[data](pool, def)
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
func stepped(name string, one, two doFunc) pgDef {
	return pgDef{
		Name:   name,
		Finals: []state{"done"},
		Failed: "failed",
		Transitions: []pgEdge{
			{To: "queued", Commit: committing("start")},
			{From: "queued", To: "stepped", Do: one, Commit: committing("one")},
			{From: "stepped", To: "done", Do: two, Commit: committing("two")},
			{From: "queued", To: "failed", When: workflow.Never[*entity], Commit: committing("failed")},
			{From: "stepped", To: "failed", When: workflow.Never[*entity], Commit: committing("failed")},
		},
	}
}

// resting is queued, with an idle state (parked) to wait in and a final one (done).
func resting(name string) pgDef {
	return pgDef{
		Name:   name,
		Idles:  []state{"parked"},
		Finals: []state{"done"},
		Failed: "failed",
		Transitions: []pgEdge{
			{To: "queued", Commit: committing("start")},
			{From: "queued", To: "parked"},
			{From: "parked", To: "queued"},
			{From: "queued", To: "done"},
			{From: "queued", To: "failed", When: workflow.Never[*entity]},
		},
	}
}

// leafOf is queued > done, the workflow of a child. Its initial Commit and its step write "leaf-start" and "leaf".
func leafOf(name string, do doFunc) pgDef {
	return pgDef{
		Name:   name,
		Finals: []state{"done"},
		Failed: "failed",
		Transitions: []pgEdge{
			{To: "queued", Commit: committing("leaf-start")},
			{From: "queued", To: "done", Do: do, Commit: committing("leaf")},
			{From: "queued", To: "failed", When: workflow.Never[*entity], Commit: committing("leaf-failed")},
		},
	}
}

// parentOf is ready > waiting > merged. Its first step starts the children that kids makes, in its own Commit and
// through the store of their workflow; it then waits in the idle state waiting, which joins to merged.
func parentOf(name string, leaves *pgstore.Store[data], kids func(parent *entity) []*entity) pgDef {
	return pgDef{
		Name:   name,
		Idles:  []state{"waiting"},
		Finals: []state{"merged"},
		Failed: "failed",
		Joins:  map[state]state{"waiting": "merged"},
		Transitions: []pgEdge{
			{To: "ready", Commit: committing("start")},
			{From: "ready", To: "waiting", Commit: func(ctx context.Context, tx pgx.Tx, e *entity) error {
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
	t.Run("no pool", func(t *testing.T) {
		store, err := pgstore.NewStore[data](nil, stepped("wf", nil, nil))

		require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		assert.Nil(t, store)
	})
	t.Run("no name", func(t *testing.T) {
		store, err := pgstore.NewStore[data](pool, stepped("", nil, nil))

		require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		assert.Nil(t, store)
	})
	t.Run("no initial transition", func(t *testing.T) {
		def := stepped("wf", nil, nil)
		def.Transitions = def.Transitions[1:]

		store, err := pgstore.NewStore[data](pool, def)

		require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		assert.Nil(t, store)
	})
}

func TestStore__LoadOfAnEntityThatIsNotThereWrapsErrNotFound(t *testing.T) {
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	other := newFlow(t, stepped(unique(t, "other"), nil, nil))
	id := unique(t, "id")
	other.start(t, id)

	got, err := f.store.Load(t.Context(), id)

	require.ErrorIs(t, err, pgstore.ErrNotFound, "the id is another workflow's entity")
	assert.Nil(t, got)

	_, err = f.store.Load(t.Context(), unique(t, "nothing"))

	require.ErrorIs(t, err, pgstore.ErrNotFound)
}

func TestStore__InsertStoresTheEntityInItsInitialStateWithItsPayloadAsJSON(t *testing.T) {
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	payload := data{Title: "ünï", Tags: []string{"a", "b"}, Seen: map[string]int{"x": 1}}

	inserted, err := f.store.Insert(t.Context(), &entity{ID: id, Status: "whatever it says", Payload: payload}, func(tx pgx.Tx) error {
		return write(t.Context(), tx, id, "start")
	})

	require.NoError(t, err)
	assert.True(t, inserted)
	got, err := f.store.Load(t.Context(), id)
	require.NoError(t, err)
	assert.Equal(t, &entity{ID: id, Status: "queued", Payload: payload}, got)
	row := rowOf(t, f.def.Name, id)
	assert.JSONEq(t, `{"title":"ünï","tags":["a","b"],"seen":{"x":1}}`, string(row.Payload))
	assert.True(t, row.NextRunAt.Valid, "an entity that is not at rest is due at once")
	assert.False(t, row.LeaseToken.Valid)
	assert.False(t, row.ParentID.Valid)
	assert.False(t, row.FinishedAt.Valid)
	assert.Equal(t, []string{"start"}, writesOf(t, id))
}

func TestStore__InsertOfAnIDThatExistsInsertsNothingAndRunsNoCommit(t *testing.T) {
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	_, err := f.store.Insert(t.Context(), &entity{ID: id, Payload: data{Title: "first"}}, func(tx pgx.Tx) error {
		return write(t.Context(), tx, id, "start")
	})
	require.NoError(t, err)

	committed := false
	inserted, err := f.store.Insert(t.Context(), &entity{ID: id, Payload: data{Title: "second"}}, func(tx pgx.Tx) error {
		committed = true

		return write(t.Context(), tx, id, "start")
	})

	require.NoError(t, err)
	assert.False(t, inserted)
	assert.False(t, committed, "the Commit of an insert that found the entity there has nothing to commit with")
	assert.Equal(t, []string{"start"}, writesOf(t, id))
	got, err := f.store.Load(t.Context(), id)
	require.NoError(t, err)
	assert.Equal(t, "first", got.Payload.Title)
}

func TestStart__AnInitialCommitThatFailsStoresNothing(t *testing.T) {
	def := stepped(unique(t, "wf"), nil, nil)
	def.Transitions[0].Commit = func(ctx context.Context, tx pgx.Tx, e *entity) error {
		if err := write(ctx, tx, e.ID, "start"); err != nil {
			return err
		}

		return errBoom
	}
	f := newFlow(t, def)
	id := unique(t, "id")

	_, err := f.o.Start(t.Context(), id, &entity{ID: id})

	require.ErrorIs(t, err, errBoom)
	_, err = f.store.Load(t.Context(), id)
	require.ErrorIs(t, err, pgstore.ErrNotFound, "no entity of a Commit that failed")
	assert.Empty(t, writesOf(t, id), "and none of its writes")
}

func TestStore__AnEntityIsDueUnlessItRestsInAnIdleOrFinalState(t *testing.T) {
	ctx := t.Context()
	f := newFlow(t, resting(unique(t, "wf")))
	id := unique(t, "id")
	f.start(t, id)
	assert.True(t, rowOf(t, f.def.Name, id).NextRunAt.Valid, "a started entity is due")

	moveTo := func(from, to state) db.WorkflowEntity {
		t.Helper()

		e, err := f.store.Load(ctx, id)
		require.NoError(t, err)
		moved, err := f.store.Transition(ctx, e, from, to, nil)
		require.NoError(t, err)
		assert.Equal(t, to, moved.Status)

		return rowOf(t, f.def.Name, id)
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
		def.Transitions[0] = pgEdge{To: "parked"}
		waiter := newFlow(t, def)
		waiterID := unique(t, "id")
		waiter.start(t, waiterID)

		assert.False(t, rowOf(t, def.Name, waiterID).NextRunAt.Valid)
	})
}

func TestStore__ATransitionKeepsThePayloadAndResetsAttemptsExceptIntoFailed(t *testing.T) {
	ctx := t.Context()
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)

	e, err = f.store.Claim(ctx, e)
	require.NoError(t, err)
	e, err = f.store.Claim(ctx, e)
	require.NoError(t, err)
	assert.Equal(t, 2, e.Attempts, "a claim counts an attempt on the stored entity")
	assert.EqualValues(t, 2, rowOf(t, f.def.Name, id).Attempts)

	e.Payload = data{Title: "what the Do made", Tags: []string{"x"}}
	moved, err := f.store.Transition(ctx, e, "queued", "stepped", nil)

	require.NoError(t, err)
	assert.Equal(t, &entity{ID: id, Status: "stepped", Payload: data{Title: "what the Do made", Tags: []string{"x"}}}, moved,
		"the new status and the payload come back as stored, and the attempts of the old state are not the new state's")
	assert.EqualValues(t, 0, rowOf(t, f.def.Name, id).Attempts)

	e, err = f.store.Claim(ctx, moved)
	require.NoError(t, err)
	failing := f.store.WithCause(e, errBoom)
	assert.Empty(t, e.Cause, "WithCause makes a copy")

	failed, err := f.store.Transition(ctx, failing, "stepped", "failed", nil)

	require.NoError(t, err)
	assert.Equal(t, state("failed"), failed.Status)
	assert.Equal(t, 1, failed.Attempts, "the attempts are kept, with the cause, for the entity that failed")
	assert.Equal(t, "boom", failed.Cause)
	row := rowOf(t, f.def.Name, id)
	assert.EqualValues(t, 1, row.Attempts)
	assert.Equal(t, "boom", row.Cause)
	assert.True(t, row.FinishedAt.Valid, "a failed entity is finished")
	assert.False(t, row.NextRunAt.Valid)
}

func TestClaim__RefusesAnEntityThatIsNotInTheStatusItWasSeenIn(t *testing.T) {
	ctx := t.Context()
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	stale := *e
	stale.Status = "stepped"
	before := rowOf(t, f.def.Name, id)

	got, err := f.store.Claim(ctx, &stale)

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, got)
	assert.Equal(t, before, rowOf(t, f.def.Name, id), "a refused claim counts nothing")
}

// I1: a step's writes and its status are one transaction.
func TestTransition__ACommitThatFailsLeavesNoWriteAndTheRowUnchanged(t *testing.T) {
	ctx := t.Context()
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	before := rowOf(t, f.def.Name, id)
	e.Payload.Title = "a payload that must not be stored"

	got, err := f.store.Transition(ctx, e, "queued", "stepped", func(tx pgx.Tx) error {
		if err := write(ctx, tx, id, "one"); err != nil {
			return err
		}

		return errBoom
	})

	require.ErrorIs(t, err, errBoom)
	assert.Nil(t, got)
	assert.Equal(t, before, rowOf(t, f.def.Name, id), "the status, the payload and the schedule are as they were")
	assert.Equal(t, []string{"start"}, writesOf(t, id), "and the write of the Commit was rolled back with them")
}

// I1: a peer that moved the entity first gets ErrConflict and is never overwritten.
func TestTransition__AStaleStatusIsAConflictAndTheRowIsUnchanged(t *testing.T) {
	ctx := t.Context()
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	winner, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	loser, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	winner.Payload.Title = "the winner's"
	_, err = f.store.Transition(ctx, winner, "queued", "stepped", func(tx pgx.Tx) error { return write(ctx, tx, id, "one") })
	require.NoError(t, err)
	after := rowOf(t, f.def.Name, id)

	loser.Payload.Title = "the loser's"
	committed := false
	got, err := f.store.Transition(ctx, loser, "queued", "done", func(tx pgx.Tx) error {
		committed = true

		return write(ctx, tx, id, "two")
	})

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, got)
	assert.False(t, committed, "the Commit of a step that lost the entity is not run")
	assert.Equal(t, after, rowOf(t, f.def.Name, id), "the winner's row is not overwritten")
	assert.Equal(t, []string{"start", "one"}, writesOf(t, id))
}

// I1, under contention: of the runs that loaded the same status, one moves the entity and the rest get ErrConflict.
func TestTransition__OnlyOneOfManyRunsThatLoadedTheSameStatusMovesTheEntity(t *testing.T) {
	const runs = 16
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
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
			_, err := f.store.Transition(t.Context(), loaded[i], "queued", "stepped", func(tx pgx.Tx) error {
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
	assert.Len(t, writesOf(t, id), 2, "the start, and the one Commit that went with the move")
}

// I1: while a run holds the entity under a lease, a caller that has none is refused; once it has run out, it is not.
func TestTransition__ACallerWithoutALeaseIsRefusedWhileARunHoldsTheEntity(t *testing.T) {
	ctx := t.Context()
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id)
	e, err := f.store.Load(ctx, id)
	require.NoError(t, err)
	held, err := q.LeaseDueWorkflowEntities(ctx, db.LeaseDueWorkflowEntitiesParams{TtlMs: 60_000, Definitions: []string{f.def.Name}, Batch: 5})
	require.NoError(t, err)
	require.Len(t, held, 1)
	before := rowOf(t, f.def.Name, id)
	commit := func(tx pgx.Tx) error { return write(ctx, tx, id, "one") }

	claimed, err := f.store.Claim(ctx, e)
	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, claimed)
	moved, err := f.store.Transition(ctx, e, "queued", "stepped", commit)
	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, moved)
	assert.Equal(t, before, rowOf(t, f.def.Name, id), "the holder's row is untouched")
	assert.Equal(t, []string{"start"}, writesOf(t, id))

	_, err = pool.Exec(ctx, `UPDATE workflow_entities SET lease_until = NOW() - INTERVAL '1 second' WHERE id = $1`, id)
	require.NoError(t, err)
	moved, err = f.store.Transition(ctx, e, "queued", "stepped", commit)
	require.NoError(t, err, "a lease that has run out holds nothing")
	assert.Equal(t, state("stepped"), moved.Status)
}

func TestTransition__AnEntityThatIsNotThereIsAConflict(t *testing.T) {
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")

	got, err := f.store.Transition(t.Context(), &entity{ID: id, Status: "queued"}, "queued", "stepped", nil)

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Nil(t, got)
}

// I2: a key stored by twenty Starts at once is one entity.
func TestStart__TwentyConcurrentStartsOfOneKeyStoreOneEntity(t *testing.T) {
	const starters = 20
	f := newFlow(t, stepped(unique(t, "wf"), nil, nil))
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
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_entities WHERE id = $1`, id).Scan(&rows))
	assert.Equal(t, 1, rows)
	assert.Equal(t, []string{"start"}, writesOf(t, id), "the initial Commit ran once, for the Start that stored the entity")
}

func TestStartChildren__TheChildrenAreStoredWithTheParentsMoveOrNotAtAll(t *testing.T) {
	ctx := t.Context()
	leaves := newFlow(t, leafOf(unique(t, "leaf"), nil))
	parents := newFlow(t, stepped(unique(t, "parent"), nil, nil))
	pid := unique(t, "parent")
	parents.start(t, pid)
	parent, err := parents.store.Load(ctx, pid)
	require.NoError(t, err)
	kids := childrenOf(pid, 3)

	t.Run("a Commit that fails after starting them stores none of it", func(t *testing.T) {
		_, err := parents.store.Transition(ctx, parent, "queued", "stepped", func(tx pgx.Tx) error {
			if err := leaves.store.StartChildren(ctx, tx, pid, kids...); err != nil {
				return err
			}

			return errBoom
		})

		require.ErrorIs(t, err, errBoom)
		for _, kid := range kids {
			_, err := leaves.store.Load(ctx, kid.ID)
			require.ErrorIs(t, err, pgstore.ErrNotFound)
			assert.Empty(t, writesOf(t, kid.ID), "nor the writes of the initial Commit of a child")
		}
		assert.Equal(t, state("queued"), state(rowOf(t, parents.def.Name, pid).Status))
	})

	t.Run("a Commit that goes through stores them with the move", func(t *testing.T) {
		_, err := parents.store.Transition(ctx, parent, "queued", "stepped", func(tx pgx.Tx) error {
			return leaves.store.StartChildren(ctx, tx, pid, kids...)
		})

		require.NoError(t, err)
		assert.Equal(t, state("stepped"), state(rowOf(t, parents.def.Name, pid).Status))
		for _, kid := range kids {
			got, err := leaves.store.Load(ctx, kid.ID)
			require.NoError(t, err)
			assert.Equal(t, &entity{ID: kid.ID, ParentID: pid, Status: "queued", Payload: kid.Payload}, got)
			assert.True(t, rowOf(t, leaves.def.Name, kid.ID).NextRunAt.Valid, "a child that is not at rest is due")
			assert.Equal(t, []string{"leaf-start"}, writesOf(t, kid.ID), "the initial Commit of a child ran in the same transaction")
		}
	})
}

func TestStartChildren__AChildThatExistsIsAConflictAndNothingOfTheStepIsKept(t *testing.T) {
	ctx := t.Context()
	leaves := newFlow(t, leafOf(unique(t, "leaf"), nil))
	parents := newFlow(t, stepped(unique(t, "parent"), nil, nil))
	pid := unique(t, "parent")
	parents.start(t, pid)
	parent, err := parents.store.Load(ctx, pid)
	require.NoError(t, err)
	kids := childrenOf(pid, 3)
	leaves.start(t, kids[2].ID) // started before, and by nobody's step

	_, err = parents.store.Transition(ctx, parent, "queued", "stepped", func(tx pgx.Tx) error {
		return leaves.store.StartChildren(ctx, tx, pid, kids...)
	})

	require.ErrorIs(t, err, workflow.ErrConflict)
	assert.Equal(t, state("queued"), state(rowOf(t, parents.def.Name, pid).Status), "the parent did not move")
	for _, kid := range kids[:2] {
		_, err := leaves.store.Load(ctx, kid.ID)
		require.ErrorIs(t, err, pgstore.ErrNotFound, "the children before the one that exists were rolled back")
	}
	assert.False(t, rowOf(t, leaves.def.Name, kids[2].ID).ParentID.Valid, "and the one that exists is as it was")
}

// I5, the notification: a parent is made due when its last child is final, failed ones included, and not before.
func TestTransition__AFinishingChildWakesItsParentOnlyWhenEverySiblingIsFinished(t *testing.T) {
	ctx := t.Context()
	leaves := newFlow(t, leafOf(unique(t, "leaf"), nil))
	pid := unique(t, "parent")
	kids := childrenOf(pid, 3)
	parents := newFlow(t, parentOf(unique(t, "parent"), leaves.store, func(*entity) []*entity { return kids }))
	parents.start(t, pid)
	res, err := parents.o.Run(ctx, pid)
	require.NoError(t, err)
	require.Equal(t, workflow.Result{State: "waiting", Outcome: workflow.Idle}, res, "the parent fans out and waits")
	assert.False(t, rowOf(t, parents.def.Name, pid).NextRunAt.Valid, "a parent in its join state waits")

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
	assert.False(t, rowOf(t, parents.def.Name, pid).NextRunAt.Valid, "two siblings are not finished")
	finish(kids[1], "failed")
	assert.False(t, rowOf(t, parents.def.Name, pid).NextRunAt.Valid, "one sibling is not finished")
	finish(kids[2], "done")

	row := rowOf(t, parents.def.Name, pid)
	assert.True(t, row.NextRunAt.Valid, "the last child to finish made the parent due")
	assert.Equal(t, state("waiting"), state(row.Status), "waking the parent does not move it: the driver advances it")
}

// I5, the lock: children that finish together are serialised on their parent, so that the last to commit sees every
// other one finished. The trigger of testSchema keeps every child between its own write and its parent's wake-up for
// 50ms, which is long enough that none of them sees another one finished unless they wait for each other.
func TestTransition__ChildrenThatFinishTogetherWakeTheirParent(t *testing.T) {
	const kidsCount = 8
	ctx := t.Context()
	leaves := newFlow(t, leafOf(unique(t, "leaf"), nil))
	pid := unique(t, "parent")
	kids := childrenOf("slow/"+pid, kidsCount)
	parents := newFlow(t, parentOf(unique(t, "parent"), leaves.store, func(*entity) []*entity { return kids }))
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
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM workflow_entities WHERE parent_id = $1 AND finished_at IS NULL`, pid).Scan(&unfinished))
	assert.Zero(t, unfinished)
	assert.True(t, rowOf(t, parents.def.Name, pid).NextRunAt.Valid, "no child was the last one to see the others finished, and the parent was never woken")
}
