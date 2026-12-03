package sqlitestore_test

import (
	"context"
	"database/sql"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/sqlitestore"
	workflow "github.com/tung-dnt/leanflow/workflow"
)

func TestCancel__ACancelledEntityIsNotRunAndKeepsItsStatus(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	d := newDriver(t, db, testConfig, f)
	id := unique(t, "e")
	f.start(t, id)

	require.NoError(t, f.store.Cancel(t.Context(), id))
	res, err := d.RunNow(t.Context(), id)

	require.ErrorIs(t, err, workflow.ErrCancelled)
	assert.Equal(t, workflow.Result{State: "queued", Outcome: workflow.Cancelled}, res)
	row := rowOf(t, db, f.def.Name, id)
	assert.Equal(t, "queued", row.Status)
	assert.True(t, row.CancelledAt.Valid)
	atRest(t, db, f.def.Name, id)
	assert.Equal(t, []string{"start"}, writesOf(t, db, id))
}

func TestCancel__ACancelThatLandsWhileAStepRunsKeepsTheStepFromBeingWritten(t *testing.T) {
	db := newDB(t)
	entered, release := make(chan struct{}), make(chan struct{})
	f := newFlow(t, db, stepped(unique(t, "wf"), func(ctx context.Context, _ *entity, _ any) error {
		close(entered)
		block(ctx, release)

		return nil
	}, nil))
	d := newDriver(t, db, testConfig, f)
	id := unique(t, "e")
	f.start(t, id)

	type ran struct {
		res workflow.Result
		err error
	}
	done := make(chan ran, 1)
	go func() {
		res, err := d.RunNow(t.Context(), id)
		done <- ran{res, err}
	}()
	await(t, entered, "the step to start")
	require.NoError(t, f.store.Cancel(t.Context(), id))
	close(release)
	got := await(t, done, "the run to end")

	require.ErrorIs(t, got.err, workflow.ErrCancelled)
	assert.Equal(t, workflow.Cancelled, got.res.Outcome)
	assert.Equal(t, "queued", rowOf(t, db, f.def.Name, id).Status)
	assert.Equal(t, []string{"start"}, writesOf(t, db, id), "the Commit of the step was rolled back")
	atRest(t, db, f.def.Name, id)
}

func TestCancel__AnEntityThatIsNotThereIsNotFoundAndAFinishedOneIsLeftAsItIs(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	d := newDriver(t, db, testConfig, f)

	require.ErrorIs(t, f.store.Cancel(t.Context(), unique(t, "missing")), sqlitestore.ErrNotFound)

	id := unique(t, "e")
	f.start(t, id)
	_, err := d.RunNow(t.Context(), id)
	require.NoError(t, err)

	require.NoError(t, f.store.Cancel(t.Context(), id))
	row := rowOf(t, db, f.def.Name, id)
	assert.Equal(t, "done", row.Status)
	assert.False(t, row.CancelledAt.Valid, "a finished entity is not cancelled")
}

func TestCancel__ACancelledChildCountsAsFinishedForItsParentsJoin(t *testing.T) {
	db := newDB(t)
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	pid := unique(t, "parent")
	kids := childrenOf(pid, 2)
	parents := newFlow(t, db, parentOf(unique(t, "batch"), leaves.store, func(*entity) []*entity { return kids }))
	d := newDriver(t, db, testConfig, parents, leaves)
	parents.start(t, pid)
	_, err := d.RunNow(t.Context(), pid)
	require.NoError(t, err)
	_, err = d.RunNow(t.Context(), kids[0].ID)
	require.NoError(t, err)

	require.NoError(t, leaves.store.Cancel(t.Context(), kids[1].ID))
	assert.True(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "the cancel of the last child made the parent due")
	res, err := d.RunNow(t.Context(), pid)

	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "merged", Outcome: workflow.Final}, res)
}

// versioned is parked > done under one name, in two versions whose step records which version ran it.
func versioned(t *testing.T, db *sql.DB, name string, version int, p *probe) *flow {
	t.Helper()

	return newFlow(t, db, sqlDef{
		Name:    name,
		Version: version,
		Idles:   []state{"parked"},
		Finals:  []state{"done"},
		Failed:  "failed",
		Transitions: []sqlEdge{
			{To: "parked"},
			{From: "parked", To: "done", Do: p.do("v" + strconv.Itoa(version))},
			{From: "parked", To: "failed", When: workflow.Never[*entity]},
		},
	})
}

func TestVersion__AnEntityIsRunByTheVersionThatStartedIt(t *testing.T) {
	db := newDB(t)
	name := unique(t, "wf")
	p := newProbe()
	v0, v1 := versioned(t, db, name, 0, p), versioned(t, db, name, 1, p)
	d := newDriver(t, db, testConfig, v0, v1)
	old, young := unique(t, "old"), unique(t, "young")
	v0.start(t, old)
	v1.start(t, young)

	_, err := v1.store.Load(t.Context(), old)
	require.ErrorIs(t, err, sqlitestore.ErrNotFound, "the store of another version does not see it")

	for _, id := range []string{old, young} {
		res, err := d.Advance(t.Context(), id, "done", nil)
		require.NoError(t, err)
		assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Advanced}, res)
	}
	assert.Equal(t, 1, p.called(old, "v0"))
	assert.Zero(t, p.called(old, "v1"))
	assert.Equal(t, 1, p.called(young, "v1"))
	assert.Zero(t, p.called(young, "v0"))
}

func TestVersion__AnEntityOfAVersionThatIsNotRegisteredIsNotRun(t *testing.T) {
	db := newDB(t)
	name := unique(t, "wf")
	p := newProbe()
	v0, v1 := versioned(t, db, name, 0, p), versioned(t, db, name, 1, p)
	d := newDriver(t, db, testConfig, v1)
	id := unique(t, "e")
	v0.start(t, id)

	_, err := d.Advance(t.Context(), id, "done", nil)

	require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
	assert.Zero(t, p.called(id, "v0"))
	assert.Equal(t, "parked", rowOf(t, db, name, id).Status)
	require.ErrorIs(t, sqlitestore.Register(d, v1.o), workflow.ErrInvalidDefinition, "the same version twice")
	require.NoError(t, sqlitestore.Register(d, v0.o), "another version of the same name")
}
