package sqlitestore_test

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/sqlitestore"
	workflow "github.com/tung-dnt/leanflow/workflow"
)

// testConfig leaves the pace to the tests: a lease that none of them comes near, and a short poll and backoff.
var testConfig = sqlitestore.DriverConfig{
	LeaseTTL:     30 * time.Second,
	PollInterval: 20 * time.Millisecond,
	Backoff:      50 * time.Millisecond,
	Batch:        4,
}

// newDriver builds a driver on the test database with the flows registered.
func newDriver(t *testing.T, db *sql.DB, cfg sqlitestore.DriverConfig, flows ...*flow) *sqlitestore.Driver {
	t.Helper()

	d, err := sqlitestore.NewDriver(db, cfg)
	require.NoError(t, err)
	for _, f := range flows {
		require.NoError(t, sqlitestore.Register(d, f.o))
	}

	return d
}

// runDriver runs the driver until stop is called, or the test is over. stop cancels it and joins it, as the owner of a
// process must before it closes the database.
func runDriver(t *testing.T, d *sqlitestore.Driver) (stop func()) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()

	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			assert.NoError(t, <-done)
		})
	}
	t.Cleanup(stop)

	return stop
}

// probe records what the Do callbacks of a test did: how often each step ran for each entity, and whether two runs of
// one entity were ever there at the same time.
type probe struct {
	mu       sync.Mutex
	calls    map[string]int
	inflight map[string]int
	overlaps []string
}

func newProbe() *probe {
	return &probe{calls: map[string]int{}, inflight: map[string]int{}}
}

// do is a Do that counts itself, and keeps the entity for a moment, so that a run that is not meant to be there has
// the time to be.
func (p *probe) do(step string) doFunc {
	return func(_ context.Context, e *entity, _ any) error {
		p.mu.Lock()
		p.calls[e.ID+"/"+step]++
		p.inflight[e.ID]++
		if p.inflight[e.ID] > 1 {
			p.overlaps = append(p.overlaps, e.ID+"/"+step)
		}
		p.mu.Unlock()

		time.Sleep(time.Millisecond)

		p.mu.Lock()
		p.inflight[e.ID]--
		p.mu.Unlock()

		return nil
	}
}

func (p *probe) called(id, step string) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.calls[id+"/"+step]
}

func (p *probe) overlapped() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.Clone(p.overlaps)
}

// atRest holds when the run of the entity is over: it holds no lease, and is not due.
func atRest(t *testing.T, db *sql.DB, definition, id string) {
	t.Helper()

	row := rowOf(t, db, definition, id)
	assert.False(t, row.LeaseToken.Valid, "the lease was released")
	assert.False(t, row.LeaseUntil.Valid)
	assert.False(t, row.NextRunAt.Valid, "and the entity waits for something to make it due")
}

// dueNow holds when the run of the entity is over, and it is due at once.
func dueNow(t *testing.T, db *sql.DB, definition, id string) {
	t.Helper()

	row := rowOf(t, db, definition, id)
	assert.False(t, row.LeaseToken.Valid, "the lease was released")
	assert.False(t, row.LeaseUntil.Valid)
	require.True(t, row.NextRunAt.Valid, "the entity is due")
	assert.LessOrEqual(t, dueInMs(t, db, id), int64(0), "and due now")
}

func TestNewDriver__RejectsWhatIsNoConfiguration(t *testing.T) {
	db := newDB(t)
	good := sqlitestore.DriverConfig{LeaseTTL: time.Second, PollInterval: time.Second, Backoff: time.Second, Batch: 1}

	t.Run("a configuration that every field of is positive", func(t *testing.T) {
		d, err := sqlitestore.NewDriver(db, good)

		require.NoError(t, err)
		assert.NotNil(t, d)
	})
	t.Run("no database", func(t *testing.T) {
		d, err := sqlitestore.NewDriver(nil, good)

		require.Error(t, err)
		assert.Nil(t, d)
	})
	for name, change := range map[string]func(*sqlitestore.DriverConfig){
		"no lease ttl":      func(c *sqlitestore.DriverConfig) { c.LeaseTTL = 0 },
		"negative lease":    func(c *sqlitestore.DriverConfig) { c.LeaseTTL = -time.Second },
		"no poll interval":  func(c *sqlitestore.DriverConfig) { c.PollInterval = 0 },
		"no backoff":        func(c *sqlitestore.DriverConfig) { c.Backoff = 0 },
		"no batch":          func(c *sqlitestore.DriverConfig) { c.Batch = 0 },
		"negative batch":    func(c *sqlitestore.DriverConfig) { c.Batch = -1 },
		"a batch too large": func(c *sqlitestore.DriverConfig) { c.Batch = 1 << 40 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := good
			change(&cfg)

			d, err := sqlitestore.NewDriver(db, cfg)

			require.Error(t, err)
			assert.Nil(t, d)
		})
	}
}

func TestRegister__RejectsADuplicateNameANilOrchestratorAndAnythingAfterRunStarted(t *testing.T) {
	db := newDB(t)
	a := newFlow(t, db, stepped(unique(t, "a"), nil, nil))
	b := newFlow(t, db, stepped(unique(t, "b"), nil, nil))
	d := newDriver(t, db, testConfig, a)

	require.Error(t, sqlitestore.Register(d, a.o), "one name is one workflow")
	require.Error(t, sqlitestore.Register[data](d, nil), "no workflow at all")
	require.Error(t, sqlitestore.Register[data](nil, a.o), "no driver at all")

	// The first pass of a driver that runs finds this entity, so the driver has started once it is final.
	id := unique(t, "id")
	a.start(t, id)
	runDriver(t, d)
	until(t, "the driver has run the entity", statusIs(t, db, a.def.Name, id, "done"))

	require.Error(t, sqlitestore.Register(d, b.o), "a workflow that the driver does not scan from its first pass is never run")
}

func TestRunNow__RunsTheEntityToItsEndInTheRequestAndLeavesItAtRest(t *testing.T) {
	db := newDB(t)
	var ran []string
	record := func(step string) doFunc {
		return func(context.Context, *entity, any) error {
			ran = append(ran, step)

			return nil
		}
	}
	f := newFlow(t, db, stepped(unique(t, "wf"), record("one"), record("two")))
	d := newDriver(t, db, testConfig, f)
	id := unique(t, "id")
	f.start(t, id)

	res, err := d.RunNow(t.Context(), id)

	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Final}, res)
	assert.Equal(t, []string{"one", "two"}, ran)
	assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id))
	atRest(t, db, f.def.Name, id)
	assert.True(t, rowOf(t, db, f.def.Name, id).FinishedAt.Valid)

	again, err := d.RunNow(t.Context(), id)
	require.NoError(t, err, "an entity that is final is run, and nothing happens")
	assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Final}, again)
	assert.Equal(t, []string{"one", "two"}, ran)
}

func TestRunNow__AnIDThatNoEntityHasIsNotFound(t *testing.T) {
	db := newDB(t)
	d := newDriver(t, db, testConfig, newFlow(t, db, stepped(unique(t, "wf"), nil, nil)))

	res, err := d.RunNow(t.Context(), unique(t, "nothing"))

	require.ErrorIs(t, err, sqlitestore.ErrNotFound)
	assert.Equal(t, workflow.Result{}, res)
}

func TestRunNow__AnEntityOfAWorkflowThatIsNotRegisteredIsReleasedDueAndAnError(t *testing.T) {
	db := newDB(t)
	other := newFlow(t, db, stepped(unique(t, "other"), nil, nil))
	d := newDriver(t, db, testConfig, newFlow(t, db, stepped(unique(t, "registered"), nil, nil)))
	id := unique(t, "id")
	other.start(t, id)

	_, err := d.RunNow(t.Context(), id)

	require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
	dueNow(t, db, other.def.Name, id)
	assert.Equal(t, state("queued"), state(rowOf(t, db, other.def.Name, id).Status))
	assert.Equal(t, []string{"start"}, writesOf(t, db, id), "a driver that does not know the workflow runs none of it")
}

func TestRunNow__ARunHasADeadlineInsideItsLease(t *testing.T) {
	db := newDB(t)
	type seen struct {
		deadline    time.Time
		hasDeadline bool
		leaseUntil  time.Time
	}
	got := make(chan seen, 1)
	id := unique(t, "id")
	inspect := func(ctx context.Context, _ *entity, _ any) error {
		var s seen
		s.deadline, s.hasDeadline = ctx.Deadline()
		var leaseUntil int64
		if err := db.QueryRowContext(ctx, `SELECT lease_until FROM workflow_entities WHERE id = ?`, id).Scan(&leaseUntil); err != nil {
			return err
		}
		s.leaseUntil = time.UnixMilli(leaseUntil)
		got <- s

		return nil
	}
	f := newFlow(t, db, stepped(unique(t, "wf"), inspect, nil))
	d := newDriver(t, db, testConfig, f)
	f.start(t, id)

	_, err := d.RunNow(t.Context(), id)

	require.NoError(t, err)
	s := await(t, got, "the step to inspect its lease")
	require.True(t, s.hasDeadline, "a step has a deadline")
	assert.True(t, s.deadline.Before(s.leaseUntil), "that comes before its lease runs out, so that it is stopped while it is still the one that may move the entity")
	assert.Greater(t, s.leaseUntil.Sub(s.deadline), testConfig.LeaseTTL/10, "by a margin of a fifth of the lease")
}

// I3: a run holds the entity, and no other run, of a driver or of a request, takes it meanwhile.
func TestRunNow__AnEntityThatAnotherRunHoldsIsYieldedToItAndLeasedToNoOneElse(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	hold := func(ctx context.Context, _ *entity, _ any) error {
		if calls.Add(1) == 1 {
			close(entered)
			block(ctx, release)
		}

		return nil
	}
	f := newFlow(t, db, stepped(unique(t, "wf"), hold, nil))
	d := newDriver(t, db, testConfig, f)
	runDriver(t, d)
	// The scan that every driver runs must not lease an entity that is due and held: a second driver that did would run
	// the step again, and calls would count it.
	other := newDriver(t, db, testConfig, f)
	runDriver(t, other)
	id := unique(t, "id")
	f.start(t, id)
	d.Wake()
	await(t, entered, "a run to hold the entity")
	other.Wake()

	res, err := d.RunNow(ctx, id)

	require.ErrorIs(t, err, workflow.ErrYield)
	assert.Equal(t, state("queued"), res.State)
	assert.Equal(t, workflow.Waiting, res.Outcome)
	assert.Positive(t, res.RetryAfter, "it says how long the lease that it is refused for still has to run")

	close(release)
	until(t, "the run ends", statusIs(t, db, f.def.Name, id, "done"))
	assert.EqualValues(t, 1, calls.Load(), "the step ran once, in the run that held the entity, and no scan leased it meanwhile")
}

// I3: two drivers and requests race for fifty entities, and every step of every entity runs once, and never twice at once.
func TestDriver__TwoDriversAndRunNowRunEveryStepOfEveryEntityExactlyOnce(t *testing.T) {
	db := newDB(t)
	const entities = 50
	p := newProbe()
	f := newFlow(t, db, stepped(unique(t, "wf"), p.do("one"), p.do("two")))
	cfg := testConfig
	cfg.Batch = 3
	drivers := []*sqlitestore.Driver{newDriver(t, db, cfg, f), newDriver(t, db, cfg, f)}
	ids := make([]string, entities)
	for i := range ids {
		ids[i] = unique(t, "id")
		f.start(t, ids[i])
	}
	for _, d := range drivers {
		runDriver(t, d)
		d.Wake()
	}

	failures := make(chan error, 3*entities)
	var wg sync.WaitGroup
	for offset := range 3 {
		wg.Go(func() {
			for i := range entities {
				// Seven is prime to fifty, so every walk passes every entity once, and the walks start from different ones.
				id := ids[(i*7+offset*17)%entities]
				if _, err := drivers[(i+offset)%2].RunNow(t.Context(), id); err != nil && !errors.Is(err, workflow.ErrYield) {
					failures <- err
				}
			}
		})
	}
	wg.Wait()
	close(failures)

	for err := range failures {
		assert.NoError(t, err, "a request that finds an entity held is told so, and that is all")
	}
	for _, id := range ids {
		until(t, "every entity is done", statusIs(t, db, f.def.Name, id, "done"))
	}
	for _, id := range ids {
		assert.Equal(t, 1, p.called(id, "one"), id)
		assert.Equal(t, 1, p.called(id, "two"), id)
		assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id), id)
	}
	assert.Empty(t, p.overlapped(), "no entity was ever run by two runs at once")
}

// I3: a step that is to be retried after a backoff is not run again before the backoff has passed. The times are Go's,
// the clock that the store keeps the lease and next_run_at by, so that the bound is exact.
func TestDriver__ARetryIsNotRunBeforeItsBackoffHasPassed(t *testing.T) {
	db := newDB(t)
	const backoff = 300 * time.Millisecond
	var attempts atomic.Int32
	times := make(chan time.Time, 2)
	one := func(context.Context, *entity, any) error {
		at := now()
		if attempts.Add(1) == 1 {
			times <- at // when the first attempt ran: its failure is returned after this
			return errBoom
		}
		times <- at // when the second began

		return nil
	}
	def := stepped(unique(t, "wf"), one, nil)
	def.Transitions[1].CountsAttempt = true
	def.Transitions[1].Retry = workflow.RetryPolicy{MaxAttempts: 3, Backoff: backoff}
	f := newFlow(t, db, def)
	cfg := testConfig
	cfg.PollInterval = 10 * time.Millisecond
	d := newDriver(t, db, cfg, f)
	runDriver(t, d)
	id := unique(t, "id")
	f.start(t, id)
	d.Wake()

	until(t, "the retry has run", statusIs(t, db, def.Name, id, "done"))

	failedAt, retriedAt := await(t, times, "the first attempt"), await(t, times, "the retry")
	assert.GreaterOrEqual(t, retriedAt.Sub(failedAt), backoff, "the driver polls every 10ms, and waited for the backoff all the same")
	assert.EqualValues(t, 2, attempts.Load())
}

// I3: a request does not run an entity that is not due either, and says when it will be.
func TestRunNow__AnEntityThatIsNotDueYetIsNotRunAndTheErrorSaysWhenItWillBe(t *testing.T) {
	db := newDB(t)
	var attempts atomic.Int32
	failed := make(chan struct{}, 1)
	one := func(context.Context, *entity, any) error {
		attempts.Add(1)
		failed <- struct{}{}

		return errBoom
	}
	def := stepped(unique(t, "wf"), one, nil)
	def.Transitions[1].CountsAttempt = true
	def.Transitions[1].Retry = workflow.RetryPolicy{MaxAttempts: 3, Backoff: time.Hour}
	f := newFlow(t, db, def)
	d := newDriver(t, db, testConfig, f)
	runDriver(t, d)
	id := unique(t, "id")
	f.start(t, id)
	d.Wake()
	await(t, failed, "the first attempt to fail")
	until(t, "the run has released the entity", func() (bool, error) {
		row, err := loadRow(t.Context(), db, def.Name, id)

		return err == nil && !row.LeaseToken.Valid, err
	})

	res, err := d.RunNow(t.Context(), id)

	require.ErrorIs(t, err, sqlitestore.ErrNotDue)
	assert.Equal(t, state("queued"), res.State)
	assert.Equal(t, workflow.Waiting, res.Outcome)
	assert.Greater(t, res.RetryAfter, 59*time.Minute)
	assert.LessOrEqual(t, res.RetryAfter, time.Hour)
	assert.EqualValues(t, 1, attempts.Load(), "the step was not run")
}

// I3 and the schedule: what a run said decides when the entity runs next.
func TestRunNow__SchedulesTheNextRunFromWhatTheRunSaid(t *testing.T) {
	db := newDB(t)
	cfg := testConfig
	cfg.Backoff = 2 * time.Hour

	// dueIn is how long it is until the entity runs next.
	dueIn := func(t *testing.T, id string) time.Duration {
		t.Helper()

		return time.Duration(dueInMs(t, db, id)) * time.Millisecond
	}

	t.Run("a run that ends in a final state leaves the entity at rest", func(t *testing.T) {
		f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		res, err := d.RunNow(t.Context(), id)

		require.NoError(t, err)
		assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Final}, res)
		atRest(t, db, f.def.Name, id)
	})

	t.Run("a run that ends in an idle state leaves the entity at rest", func(t *testing.T) {
		def := resting(unique(t, "wf"))
		def.Transitions = slices.DeleteFunc(def.Transitions, func(e sqlEdge) bool { return e.To == "done" })
		f := newFlow(t, db, def)
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		res, err := d.RunNow(t.Context(), id)

		require.NoError(t, err)
		assert.Equal(t, workflow.Result{State: "parked", Outcome: workflow.Idle}, res)
		atRest(t, db, def.Name, id)
	})

	t.Run("a retry runs again after the advice of the run, and not after the backoff of the driver", func(t *testing.T) {
		def := stepped(unique(t, "wf"), func(context.Context, *entity, any) error { return errBoom }, nil)
		def.Transitions[1].CountsAttempt = true
		def.Transitions[1].Retry = workflow.RetryPolicy{MaxAttempts: 3, Backoff: time.Hour}
		f := newFlow(t, db, def)
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		res, err := d.RunNow(t.Context(), id)

		require.ErrorIs(t, err, errBoom)
		assert.Equal(t, workflow.Result{State: "queued", Outcome: workflow.Waiting, RetryAfter: time.Hour}, res)
		assert.False(t, rowOf(t, db, def.Name, id).LeaseToken.Valid)
		assert.Greater(t, dueIn(t, id), 59*time.Minute)
		assert.LessOrEqual(t, dueIn(t, id), time.Hour)
	})

	t.Run("an error that gives no advice runs again after the backoff of the driver", func(t *testing.T) {
		def := stepped(unique(t, "wf"), nil, nil)
		def.Transitions = append(def.Transitions, sqlEdge{From: "queued", To: "done"}) // two edges that hold: ambiguous
		f := newFlow(t, db, def)
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		_, err := d.RunNow(t.Context(), id)

		require.ErrorIs(t, err, workflow.ErrAmbiguousTransition)
		assert.False(t, rowOf(t, db, def.Name, id).LeaseToken.Valid)
		assert.Greater(t, dueIn(t, id), time.Hour+59*time.Minute)
		assert.LessOrEqual(t, dueIn(t, id), 2*time.Hour)
	})

	t.Run("a failure that was recorded leaves the entity at rest, with its cause", func(t *testing.T) {
		def := stepped(unique(t, "wf"), func(context.Context, *entity, any) error { return workflow.Unretriable(errBoom) }, nil)
		f := newFlow(t, db, def)
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		res, err := d.RunNow(t.Context(), id)

		require.ErrorIs(t, err, errBoom, "the cause is returned with the outcome")
		assert.Equal(t, workflow.Result{State: "failed", Outcome: workflow.Final}, res)
		atRest(t, db, def.Name, id)
		row := rowOf(t, db, def.Name, id)
		assert.Equal(t, "boom", row.Cause)
		assert.True(t, row.FinishedAt.Valid)
		assert.Equal(t, []string{"start", "failed"}, writesOf(t, db, id))
	})

	t.Run("a state that no transition leaves at present leaves the entity at rest", func(t *testing.T) {
		def := stepped(unique(t, "wf"), nil, nil)
		def.Transitions[1].When = workflow.Never[*entity]
		f := newFlow(t, db, def)
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		res, err := d.RunNow(t.Context(), id)

		require.NoError(t, err)
		assert.Equal(t, workflow.Result{State: "queued", Outcome: workflow.NoTransition}, res)
		atRest(t, db, def.Name, id)
	})

	t.Run("a run that reached the limit of transitions leaves the entity due at once, to be run on", func(t *testing.T) {
		def := sqlDef{Name: unique(t, "wf"), Failed: "failed", Transitions: []sqlEdge{{To: "a"}, {From: "a", To: "b"}, {From: "b", To: "a"}}}
		f := newFlow(t, db, def)
		d := newDriver(t, db, cfg, f)
		id := unique(t, "id")
		f.start(t, id)

		_, err := d.RunNow(t.Context(), id)

		require.ErrorIs(t, err, workflow.ErrTransitionLimit)
		dueNow(t, db, def.Name, id)
	})
}

// I4: a run that is cancelled after its Do, before its Commit, leaves the entity as it was stored, and no more than due.
func TestRunNow__ACancelBetweenDoAndCommitLeavesTheStatusAsStoredAndTheEntityDue(t *testing.T) {
	db := newDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var dos atomic.Int32
	one := func(context.Context, *entity, any) error {
		if dos.Add(1) == 1 {
			cancel() // the request goes away after the work and before the Commit of its step
		}

		return nil
	}
	f := newFlow(t, db, stepped(unique(t, "wf"), one, nil))
	d := newDriver(t, db, testConfig, f)
	id := unique(t, "id")
	f.start(t, id)

	res, err := d.RunNow(ctx, id)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, workflow.Result{State: "queued", Outcome: workflow.Waiting}, res)
	assert.Equal(t, state("queued"), state(rowOf(t, db, f.def.Name, id).Status), "the status is the one that was stored")
	assert.Equal(t, []string{"start"}, writesOf(t, db, id), "and the Commit of the step wrote nothing")
	dueNow(t, db, f.def.Name, id) // the lease was released, with a context of its own, although the request was gone

	res, err = d.RunNow(t.Context(), id)

	require.NoError(t, err, "the next run starts from the stored status")
	assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Final}, res)
	assert.EqualValues(t, 2, dos.Load(), "the Do runs again: it is replay-safe")
	assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id), "and the Commit of its step is written once")
}

// I4: a run that crashed between its Do and its Commit, and holds the entity, blocks the others until its lease runs out,
// and a driver then resumes the entity from its stored status.
func TestDriver__AnEntityHeldByACrashedRunResumesFromItsStoredStatusWhenTheLeaseRunsOut(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	crash, crashed := context.WithCancel(ctx)
	defer crashed()
	var ones atomic.Int32
	starts := make(chan time.Time, 4)
	one := func(context.Context, *entity, any) error {
		ones.Add(1)

		return nil
	}
	two := func(context.Context, *entity, any) error {
		starts <- now()
		crashed() // in the first run, this ends the run between the Do and the Commit; in the driver's it ends nothing

		return nil
	}
	f := newFlow(t, db, stepped(unique(t, "wf"), one, two))
	id := unique(t, "id")
	f.start(t, id)

	res, err := f.o.Run(crash, id)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, workflow.Result{State: "stepped", Outcome: workflow.Waiting}, res)
	assert.Equal(t, []string{"start", "one"}, writesOf(t, db, id), "step two wrote nothing")

	// The run held the entity when it crashed: it leased it, and nothing releases the lease.
	takeLease(t, db, id, 1500*time.Millisecond)
	leaseUntil := rowOf(t, db, f.def.Name, id).LeaseUntil
	require.True(t, leaseUntil.Valid)
	d := newDriver(t, db, testConfig, f)
	runDriver(t, d)

	until(t, "the driver has resumed the entity", statusIs(t, db, f.def.Name, id, "done"))

	await(t, starts, "the run that crashed")
	resumedAt := await(t, starts, "the resumed step")
	assert.GreaterOrEqual(t, resumedAt.UnixMilli(), leaseUntil.Int64, "the driver left the entity alone until the lease ran out")
	assert.EqualValues(t, 1, ones.Load(), "it resumed from the stored status: step one was not run again")
	assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id), "and the Commit of every step is written once")
}

// I1: the run that lost its lease to another run is refused, and the row is as the new holder has it. The new holder
// may still hold the entity, or its lease may have run out as well: then no lease is live, and only the token that the
// slow run carries, and not the clock, tells it from a caller that has none.
func TestRunNow__AStepOfARunThatLostItsLeaseIsRefusedAndTheRowIsAsTheNewHolderHasIt(t *testing.T) {
	db := newDB(t)
	for name, newHolderStillHolds := range map[string]bool{
		"the new holder still holds the entity":       true,
		"the lease of the new holder has run out too": false,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			entered, release := make(chan struct{}), make(chan struct{})
			var entering sync.Once
			slow := func(ctx context.Context, _ *entity, _ any) error {
				entering.Do(func() { close(entered) })
				block(ctx, release)

				return nil
			}
			f := newFlow(t, db, stepped(unique(t, "wf"), slow, nil))
			d := newDriver(t, db, testConfig, f)
			id := unique(t, "id")
			f.start(t, id)
			type outcome struct {
				res workflow.Result
				err error
			}
			done := make(chan outcome, 1)
			go func() {
				res, err := d.RunNow(ctx, id)
				done <- outcome{res, err}
			}()
			await(t, entered, "the slow run to be in its step")

			// Its lease runs out, and another run takes the entity over.
			expireLease(t, db, id)
			takeover := takeLease(t, db, id, time.Minute)
			if !newHolderStillHolds {
				expireLease(t, db, id)
			}
			before := rowOf(t, db, f.def.Name, id)
			require.Equal(t, sql.NullString{String: takeover, Valid: true}, before.LeaseToken)

			close(release)
			out := await(t, done, "the slow run to end")

			require.ErrorIs(t, out.err, workflow.ErrConflict, "the step of the slow run, the status still being the one it saw, is refused for its lease")
			assert.Equal(t, workflow.Waiting, out.res.Outcome)
			assert.Equal(t, before, rowOf(t, db, f.def.Name, id), "the row is as it was: neither the step nor the release of the slow run wrote it")
			assert.Equal(t, []string{"start"}, writesOf(t, db, id))
		})
	}
}

// I1: the entities that one scan leases each hold a token of their own. The run of the first of them, in its step, has
// the other leased beside it and not run yet, and the token that the run carries must not move that one.
func TestDriver__EntitiesLeasedInOneScanGetDistinctTokens(t *testing.T) {
	db := newDB(t)
	ids := []string{unique(t, "a"), unique(t, "b")}
	var f *flow
	var once sync.Once
	var own, sibling workflowRow
	var ownErr, siblingErr, crossed error
	observed := make(chan struct{})
	one := func(ctx context.Context, e *entity, _ any) error {
		once.Do(func() {
			other := ids[0]
			if e.ID == other {
				other = ids[1]
			}
			own, ownErr = loadRow(ctx, db, f.def.Name, e.ID)
			sibling, siblingErr = loadRow(ctx, db, f.def.Name, other)
			_, crossed = f.store.Transition(ctx, &entity{ID: other, Status: "queued"}, "queued", "stepped", nil)
			close(observed)
		})

		return nil
	}
	f = newFlow(t, db, stepped(unique(t, "wf"), one, nil))
	for _, id := range ids {
		f.start(t, id) // both are due before a driver runs, so that its first scan leases them together
	}
	stop := runDriver(t, newDriver(t, db, testConfig, f))

	await(t, observed, "the first run to reach its step")

	require.NoError(t, ownErr)
	require.NoError(t, siblingErr)
	require.True(t, own.LeaseToken.Valid, "the run holds its entity")
	require.True(t, sibling.LeaseToken.Valid, "and its scan has leased the other one too, to run it next")
	assert.NotEqual(t, own.LeaseToken, sibling.LeaseToken, "under a token of its own")
	require.ErrorIs(t, crossed, workflow.ErrConflict, "so the token of the run does not move the entity that its scan leased beside it")
	for _, id := range ids {
		until(t, "the driver has run the entity", statusIs(t, db, f.def.Name, id, "done"))
	}
	stop() // the leases are released when the runs end, a moment after their last steps
	for _, id := range ids {
		assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id), "each entity ran its steps once, fenced by the lease of its own")
		atRest(t, db, f.def.Name, id)
	}
}

// I5: a parent fans its children out, waits for them, and advances once when the last of them is final, however
// many of them finish together. Two drivers and ten requests run the children; SQLite has no trigger that sleeps to
// widen the window between a child's write and its parent's wake-up, so the write lock of every transaction is what
// serialises the children here.
func TestDriver__AParentJoinsOnceAfterAllItsChildrenAreFinishedHoweverTogetherTheyFinish(t *testing.T) {
	db := newDB(t)
	const kidsCount = 10
	ctx := t.Context()
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	parents := newFlow(t, db, parentOf(unique(t, "batch"), leaves.store, func(parent *entity) []*entity {
		return childrenOf(parent.ID, kidsCount)
	}))
	cfg := testConfig
	cfg.Batch = 1 // a driver that holds one entity at a time leaves the others to the requests, which run all at once
	drivers := []*sqlitestore.Driver{newDriver(t, db, cfg, parents, leaves), newDriver(t, db, cfg, parents, leaves)}
	pid := unique(t, "parent")
	parents.start(t, pid)

	// No driver runs yet, so that it is this request that fans the parent out.
	res, err := drivers[0].RunNow(ctx, pid)

	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "waiting", Outcome: workflow.Idle}, res, "the parent has fanned out and waits for its children")
	stops := make([]func(), len(drivers))
	for i, d := range drivers {
		stops[i] = runDriver(t, d)
	}
	kids := childrenOf(pid, kidsCount)
	failures := make(chan error, kidsCount)
	var wg sync.WaitGroup
	for i, kid := range kids {
		wg.Go(func() {
			if _, err := drivers[i%len(drivers)].RunNow(ctx, kid.ID); err != nil && !errors.Is(err, workflow.ErrYield) {
				failures <- err
			}
		})
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		assert.NoError(t, err)
	}

	until(t, "the parent has joined", statusIs(t, db, parents.def.Name, pid, "merged"))
	for _, stop := range stops {
		stop()
	}

	assert.Equal(t, []string{"start", "fan-out", "join"}, writesOf(t, db, pid), "the join step committed once")
	for _, kid := range kids {
		assert.Equal(t, []string{"leaf-start", "leaf"}, writesOf(t, db, kid.ID), "every child ran its step once")
		assert.Equal(t, state("done"), state(rowOf(t, db, leaves.def.Name, kid.ID).Status))
	}
	var lastChildFinished int64
	require.NoError(t, db.QueryRowContext(ctx, `SELECT max(finished_at) FROM workflow_entities WHERE parent_id = ?`, pid).Scan(&lastChildFinished))
	parent := rowOf(t, db, parents.def.Name, pid)
	require.True(t, parent.FinishedAt.Valid)
	assert.GreaterOrEqual(t, parent.FinishedAt.Int64, lastChildFinished, "the parent advanced after its last child was final")
	atRest(t, db, parents.def.Name, pid)
}

// I5: a parent with no children has nothing to wait for.
func TestRunNow__AParentWithNoChildrenJoinsAtOnce(t *testing.T) {
	db := newDB(t)
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	parents := newFlow(t, db, parentOf(unique(t, "batch"), leaves.store, func(*entity) []*entity { return nil }))
	d := newDriver(t, db, testConfig, parents, leaves)
	clear(parents.def.Joins) // the orchestrator has a copy of its own: this changes nothing of it
	pid := unique(t, "parent")
	parents.start(t, pid)

	res, err := d.RunNow(t.Context(), pid)

	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "merged", Outcome: workflow.Final}, res)
	assert.Equal(t, []string{"start", "fan-out", "join"}, writesOf(t, db, pid))
	atRest(t, db, parents.def.Name, pid)
}

// I5: a parent whose children are not all final is left waiting by the request that ran it, and woken by the child.
func TestRunNow__AParentThatWaitsForItsChildrenIsLeftAtRestAndJoinsWhenTheLastOneIsRun(t *testing.T) {
	db := newDB(t)
	leaves := newFlow(t, db, leafOf(unique(t, "leaf"), nil))
	pid := unique(t, "parent")
	kids := childrenOf(pid, 2)
	parents := newFlow(t, db, parentOf(unique(t, "batch"), leaves.store, func(*entity) []*entity { return kids }))
	d := newDriver(t, db, testConfig, parents, leaves)
	parents.start(t, pid)

	res, err := d.RunNow(t.Context(), pid)
	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "waiting", Outcome: workflow.Idle}, res)
	atRest(t, db, parents.def.Name, pid)

	_, err = d.RunNow(t.Context(), kids[0].ID)
	require.NoError(t, err)
	assert.False(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "one child is still not final")
	again, err := d.RunNow(t.Context(), pid)
	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "waiting", Outcome: workflow.Idle}, again, "so a run of the parent leaves it waiting")

	_, err = d.RunNow(t.Context(), kids[1].ID)
	require.NoError(t, err)
	assert.True(t, rowOf(t, db, parents.def.Name, pid).NextRunAt.Valid, "the last child made the parent due")

	res, err = d.RunNow(t.Context(), pid)

	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "merged", Outcome: workflow.Final}, res)
	assert.Equal(t, []string{"start", "fan-out", "join"}, writesOf(t, db, pid))
}

// I6: Run returns once its context is cancelled, however long the step in hand would go on, and every lease it holds is
// released: the one of the run that was stopped, and the ones of the entities it leased and never ran.
func TestDriver__RunReturnsWhenItsContextIsCancelledAndReleasesEveryLeaseItHolds(t *testing.T) {
	db := newDB(t)
	const entities = 3
	entered := make(chan struct{}, entities)
	var calls atomic.Int32
	blocked := func(ctx context.Context, _ *entity, _ any) error {
		calls.Add(1)
		entered <- struct{}{}
		<-ctx.Done()

		return ctx.Err()
	}
	def := stepped(unique(t, "wf"), blocked, nil)
	def.Transitions[1].Retry = workflow.RetryPolicy{MaxAttempts: 5, Backoff: time.Hour}
	f := newFlow(t, db, def)
	cfg := testConfig
	cfg.Batch = entities
	d := newDriver(t, db, cfg, f)
	ids := make([]string, entities)
	for i := range ids {
		ids[i] = unique(t, "id")
		f.start(t, ids[i])
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	await(t, entered, "the driver to run the first entity") // the driver leased the three, and runs the first

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of its context being cancelled")
	}
	assert.EqualValues(t, 1, calls.Load(), "the entities that were leased and not yet run were not run")
	for _, id := range ids {
		assert.Equal(t, state("queued"), state(rowOf(t, db, def.Name, id).Status))
		dueNow(t, db, def.Name, id) // and so, not an hour from now, which is what the retry advice of the step that was stopped says
	}
}

func TestDriver__TheFirstPassRunsTheWorkThatAStoppedProcessLeft(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "id")
	f.start(t, id) // before any driver runs, and nothing wakes one
	cfg := testConfig
	cfg.PollInterval = time.Hour
	d := newDriver(t, db, cfg, f)

	stop := runDriver(t, d)

	until(t, "the first pass has run it", statusIs(t, db, f.def.Name, id, "done"))
	stop() // the lease is released when the run ends, a moment after its last step
	assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id))
	atRest(t, db, f.def.Name, id)
}

func TestDriver__WakeRunsNewWorkWithoutWaitingForThePollInterval(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	cfg := testConfig
	cfg.PollInterval = time.Hour
	d := newDriver(t, db, cfg, f)
	runDriver(t, d)
	first := unique(t, "first")
	f.start(t, first)
	d.Wake()
	until(t, "the first entity is done, so the driver is through its pass", statusIs(t, db, f.def.Name, first, "done"))

	// Nothing makes the driver look again for an hour but a wake.
	second := unique(t, "second")
	f.start(t, second)
	d.Wake()

	until(t, "the wake has run the new entity", statusIs(t, db, f.def.Name, second, "done"))
}

func TestDriver__WorkMadeDueByAnotherProcessIsFoundWithinThePollInterval(t *testing.T) {
	db := newDB(t)
	ran := make(chan string, 1)
	f := newFlow(t, db, stepped(unique(t, "wf"), func(_ context.Context, e *entity, _ any) error {
		ran <- e.ID

		return nil
	}, nil))
	cfg := testConfig
	cfg.PollInterval = 30 * time.Millisecond
	d := newDriver(t, db, cfg, f)
	runDriver(t, d)
	id := unique(t, "id")

	// Another process stores it, and cannot wake this one.
	at := now().UnixMilli()
	_, err := db.ExecContext(t.Context(), `INSERT INTO workflow_entities
		(id, definition, version, status, attempts, next_run_at, cause, payload, created_at, updated_at)
		VALUES (?, ?, 0, 'queued', 0, ?, '', '{}', ?, ?)`, id, f.def.Name, at, at, at)
	require.NoError(t, err)

	select {
	case got := <-ran:
		assert.Equal(t, id, got)
	case <-time.After(30 * time.Second):
		t.Fatal("the driver did not find work that another process made due")
	}
	until(t, "the entity is done", statusIs(t, db, f.def.Name, id, "done"))
}
