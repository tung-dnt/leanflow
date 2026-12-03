package sqlitestore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/tung-dnt/leanflow/log"
	"github.com/tung-dnt/leanflow/sqlitestore/internal/db"
	"github.com/tung-dnt/leanflow/worker"
	"github.com/tung-dnt/leanflow/workflow"
)

// cleanupTimeout bounds what has to outlive the context of a run that was stopped: the release of a lease. It is made
// on a context of its own, as a decision is (decisionTimeout), because a context that was cancelled is the very case
// in which it is needed.
const cleanupTimeout = 5 * time.Second

// ErrNotDue is what RunNow reports for an entity that is not to run yet: it waits out the backoff of a retry, and its
// next_run_at has not come. The Result says how long it still has to wait.
var ErrNotDue = errors.New("the entity is not due yet")

// errLeaseLost is what the settling of a run finds when the lease it holds has passed to another run.
var errLeaseLost = errors.New("the lease passed to another run")

// DriverConfig is what a Driver is built with. Every field is positive.
type DriverConfig struct {
	// LeaseTTL is how long a run holds an entity. A run gets four fifths of it for its steps, and its steps must
	// finish well inside that: a step that is longer is split, with a cursor in the payload.
	LeaseTTL time.Duration
	// PollInterval is the longest wait between two scans, for the work that other processes made due, and that no one
	// woke this one for.
	PollInterval time.Duration
	// Backoff is how long an entity waits before it is run again after a run that failed and gave no advice for when.
	Backoff time.Duration
	// Batch is how many entities a scan leases at most. The driver runs them one after the other, so a batch is also
	// how many an unfinished run keeps waiting.
	Batch int
}

// Driver runs the entities of the workflows registered with it, which Stores keep in workflow_entities: it leases the
// entities that are due, runs them through their workflows, and says when each is to run next, from what its run said.
// A domain writes no store, no loop and no goroutine for that: it registers its workflow, and wakes the driver.
//
// An entity is held by a lease while it runs, so no entity is run by two runs at once, wherever they are on the host of
// the file (two drivers of one process, or of two, or a request that calls RunNow), and none is run before its
// next_run_at. The lease runs out, and the entity is due again, if the process that held it died: it resumes from the
// status that is stored.
//
// A Driver is built with NewDriver and must not be copied. Wake and RunNow are safe to call at any time, from any
// goroutine; Register is to be called before Run.
type Driver struct {
	// now is the clock of every time that the Driver writes and every lease that it checks: the system's, but for the
	// tests of the package.
	now    func() time.Time
	pool   *sql.DB
	q      *db.Queries
	cfg    DriverConfig
	batch  int64
	worker *worker.Worker

	// mu guards what Register changes: the runners, and their keys as the JSON array that the queries take.
	mu      sync.Mutex
	started bool
	runners map[string]runner
	keys    string
}

// runner is what the driver needs of a registered workflow, with the type parameters of its definition gone.
type runner struct {
	run     func(ctx context.Context, id string) (workflow.Result, error)
	advance func(ctx context.Context, id string, to workflow.State, payload any) (workflow.Result, error)
	joins   map[workflow.State]workflow.State
}

// lease is a run's hold on an entity: the token that the writes of the run are fenced on. It is what the queries that
// lease an entity return. The entities that one scan leases each come back with a token of their own, so the run of
// one of them is fenced out of the others.
type lease db.LeaseDueWorkflowEntitiesRow

// NewDriver builds a driver on pool, the *sql.DB that Open returns, on a pkg/worker of its own.
func NewDriver(pool *sql.DB, cfg DriverConfig) (*Driver, error) {
	switch {
	case pool == nil:
		return nil, errors.New("workflow driver: no database")
	case cfg.LeaseTTL <= 0:
		return nil, errors.New("workflow driver: LeaseTTL must be positive")
	case cfg.PollInterval <= 0:
		return nil, errors.New("workflow driver: PollInterval must be positive")
	case cfg.Backoff <= 0:
		return nil, errors.New("workflow driver: Backoff must be positive")
	case cfg.Batch <= 0 || cfg.Batch > math.MaxInt32:
		return nil, fmt.Errorf("workflow driver: Batch must be between 1 and %d", math.MaxInt32)
	}

	d := &Driver{now: time.Now, pool: pool, q: db.New(pool), cfg: cfg, batch: int64(cfg.Batch), runners: map[string]runner{}, keys: "[]"}
	w, err := worker.New(worker.Config{Work: d.work})
	if err != nil {
		return nil, fmt.Errorf("workflow driver: %w", err)
	}
	d.worker = w

	return d, nil
}

// Register adds the workflow of o to the driver: the entities of its definition, of its version, are the ones that the
// driver leases. Every version of a workflow is registered once, before Run: it is an error to register the same name
// and version twice, or to register after Run has started. An entity of a version that is not registered is left as it
// is: register every version that still has entities that are not finished.
func Register[P any](d *Driver, o *workflow.Orchestrator[*Instance[P], *sql.Tx]) error {
	if d == nil {
		return errors.New("workflow driver: register: no driver")
	}
	if o == nil {
		return fmt.Errorf("%w: no workflow to register", workflow.ErrInvalidDefinition)
	}
	if o.Version() > math.MaxInt32 {
		return fmt.Errorf("%w: %s: version %d is out of range", workflow.ErrInvalidDefinition, o.Name(), o.Version())
	}
	key := keyOf(o.Name(), o.Version())

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.started {
		return fmt.Errorf("workflow driver: register %q: the driver has started, and every workflow is registered before that", key)
	}
	if _, ok := d.runners[key]; ok {
		return fmt.Errorf("%w: %q is registered already", workflow.ErrInvalidDefinition, key)
	}
	d.runners[key] = runner{run: o.Run, advance: o.Advance, joins: o.Joins()}
	keys, err := json.Marshal(slices.Sorted(maps.Keys(d.runners)))
	if err != nil {
		delete(d.runners, key)

		return fmt.Errorf("%w: %q: %w", workflow.ErrInvalidDefinition, key, err)
	}
	d.keys = string(keys)

	return nil
}

// keyOf is the key of a version of a definition, as the driver's queries match it: name:version.
func keyOf(name string, version int) string { return name + ":" + strconv.Itoa(version) }

// lookup is the registered workflow of the version of the definition.
func (d *Driver) lookup(name string, version int32) (runner, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	r, ok := d.runners[keyOf(name, int(version))]

	return r, ok
}

// registered are the keys of the registered workflows, as the JSON array that the queries take: an empty one until a
// workflow is registered, which no entity matches.
func (d *Driver) registered() string {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.keys
}

// Run scans for due entities and runs them: at startup, so that what a stopped process left is recovered without a
// wake; on every Wake; and when the next entity is due, or after PollInterval, whichever is first. It returns nil
// once ctx is cancelled and the run in hand has returned, as pkg/worker does, and a second Run is an error.
//
// Cancelling ctx stops the steps in hand (they are given it), and the entity of each is released, due at once, on a
// context of its own that the cancel does not reach, as are the entities that were leased and not yet run: none is
// left behind with a lease to run out. A step that does not honour its context holds Run up as long as it goes on.
func (d *Driver) Run(ctx context.Context) error {
	d.mu.Lock()
	d.started = true
	d.mu.Unlock()

	return d.worker.Run(ctx)
}

// Wake has the driver scan again at once, for work that the caller has made durable: call it after the transaction that
// stored it, and not before. Signals that arrive while a scan runs are one. It does not wait.
func (d *Driver) Wake() { d.worker.Wake() }

// work is one pass of the worker: it leases a batch of due entities, runs each, and returns when the next pass is due.
func (d *Driver) work(ctx context.Context) time.Time {
	// The leases run from this moment, and a run is over by four fifths of them, counting from here: a run that ends by
	// then ends before its lease does.
	start := d.now()
	keys := d.registered()

	leased, err := d.q.LeaseDueWorkflowEntities(ctx, db.LeaseDueWorkflowEntitiesParams{
		Now: start.UnixMilli(), TtlMs: d.cfg.LeaseTTL.Milliseconds(), Keys: keys, Batch: d.batch,
	})
	if err != nil {
		if ctx.Err() == nil {
			log.Ctx(ctx).Error("workflow driver: lease the due entities", "error", err)
		}

		return time.Now().Add(d.cfg.PollInterval)
	}

	for i, row := range leased {
		if ctx.Err() != nil {
			// Stopped before it came to these: they are due as they were, and no lease of ours is left to run out.
			for _, unrun := range leased[i:] {
				d.releaseUnrun(ctx, lease(unrun))
			}

			return time.Time{}
		}

		l := lease(row)
		res, err := d.runLeased(ctx, l, start)
		d.report(ctx, l, res, err)
	}

	return d.nextPass(ctx, keys, len(leased))
}

// nextPass is when the next scan is due: at once if the batch was full, otherwise when the next entity is, but never
// later than PollInterval.
func (d *Driver) nextPass(ctx context.Context, keys string, leased int) time.Time {
	if leased >= d.cfg.Batch {
		return time.Now()
	}

	wait, err := d.q.NextWorkflowDue(ctx, db.NextWorkflowDueParams{Now: d.now().UnixMilli(), Keys: keys})
	now := time.Now()
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return now.Add(d.cfg.PollInterval)
	case err != nil:
		if ctx.Err() == nil {
			log.Ctx(ctx).Error("workflow driver: look for the next due entity", "error", err)
		}

		return now.Add(d.cfg.PollInterval)
	}

	return now.Add(time.Duration(min(max(wait, 0), d.cfg.PollInterval.Milliseconds())) * time.Millisecond)
}

// RunNow runs the entity, inside the caller's request, under the same lease that the driver's runs take, so that it is
// not run by this call and by the driver, or by another process, at once. It runs the entity until it rests, is
// final, or a step fails, as a run of the driver does, and returns what that run reports.
//
// It runs nothing, and says why, for an entity that is not there (ErrNotFound), one that was cancelled (Cancelled, with
// ErrCancelled), one that a run holds (ErrYield, with the time that the lease has left as RetryAfter), and one that is
// not due yet (ErrNotDue, with the time that it has to wait). An entity of a workflow, or a version, that is not
// registered with this driver is released as it was, and is an error.
//
// A request that cannot finish the entity (its context is cancelled, or the lease allows it no more time) leaves it
// due at once, and the driver takes it on. The entities that the run made due, children and the next steps of others,
// are for the driver, which RunNow wakes.
func (d *Driver) RunNow(ctx context.Context, id string) (workflow.Result, error) {
	start := d.now()
	row, err := d.q.LeaseWorkflowEntity(ctx, db.LeaseWorkflowEntityParams{
		Token: newToken(), Now: start.UnixMilli(), TtlMs: d.cfg.LeaseTTL.Milliseconds(), ID: id,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return d.notLeased(ctx, id)
	}
	if err != nil {
		return workflow.Result{}, fmt.Errorf("workflow driver: lease %q: %w", id, err)
	}

	l := lease(row)
	res, err := d.runLeased(ctx, l, start)
	d.report(ctx, l, res, err)
	d.Wake()

	return res, err
}

// Advance takes the entity out of the idle state it waits in, to the state to, as Orchestrator.Advance does, with the
// registered workflow of the entity's own definition and version, so that the caller need not know which version
// started it. An entity that does not exist is ErrNotFound, and one of a version that is not registered an error. It
// wakes the driver for what the move made due.
func (d *Driver) Advance(ctx context.Context, id string, to workflow.State, payload any) (workflow.Result, error) {
	kind, err := d.q.GetWorkflowEntityVersion(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return workflow.Result{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	if err != nil {
		return workflow.Result{}, fmt.Errorf("workflow driver: look up %q: %w", id, err)
	}
	r, ok := d.lookup(kind.Definition, kind.Version)
	if !ok {
		return workflow.Result{}, fmt.Errorf("%w: %q is an entity of %q, which is not registered with this driver", workflow.ErrInvalidDefinition, id, keyOf(kind.Definition, int(kind.Version)))
	}

	res, err := r.advance(ctx, id, to, payload)
	if err == nil {
		d.Wake()
	}

	return res, err
}

// notLeased says why an entity could not be leased to RunNow.
func (d *Driver) notLeased(ctx context.Context, id string) (workflow.Result, error) {
	why, err := d.q.GetWorkflowLease(ctx, db.GetWorkflowLeaseParams{ID: id, Now: d.now().UnixMilli()})
	if errors.Is(err, sql.ErrNoRows) {
		return workflow.Result{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	if err != nil {
		return workflow.Result{}, fmt.Errorf("workflow driver: look up the lease of %q: %w", id, err)
	}

	waiting := workflow.Result{State: workflow.State(why.Status), Outcome: workflow.Waiting}
	switch {
	case why.Cancelled:
		return workflow.Result{State: workflow.State(why.Status), Outcome: workflow.Cancelled}, fmt.Errorf("%w: %q", workflow.ErrCancelled, id)
	case why.LeasedMs > 0:
		waiting.RetryAfter = time.Duration(why.LeasedMs) * time.Millisecond

		return waiting, fmt.Errorf("%w: %q is held by a run for another %s", workflow.ErrYield, id, waiting.RetryAfter)
	case why.DueInMs > 0:
		waiting.RetryAfter = time.Duration(why.DueInMs) * time.Millisecond

		return waiting, fmt.Errorf("%w: %q runs next in %s", ErrNotDue, id, waiting.RetryAfter)
	}

	// The lease ran out, or the entity came due, between the two queries: it was held a moment ago, and the caller may ask again.
	return waiting, fmt.Errorf("%w: %q was held by a run a moment ago", workflow.ErrYield, id)
}

// runLeased runs the entity that l holds, through its workflow, and ends the lease. A run gets until four fifths of the
// lease are gone, counting from start, which the lease is counted from as well.
//
// An entity that waits in a join state is advanced along its join, once its children are all final, and run on from
// there, under the same lease: the check that its children are final and the release of the lease are one step under
// the write lock, so that a child that finishes meanwhile either is seen, or wakes the parent after the release.
func (d *Driver) runLeased(ctx context.Context, l lease, start time.Time) (workflow.Result, error) {
	r, ok := d.lookup(l.Definition, l.Version)
	if !ok {
		d.releaseUnrun(ctx, l)

		return workflow.Result{}, fmt.Errorf("%w: %q is an entity of %q, which is not registered with this driver", workflow.ErrInvalidDefinition, l.ID, keyOf(l.Definition, int(l.Version)))
	}

	ctx = withLease(ctx, l.LeaseToken)
	runCtx, cancel := context.WithTimeout(ctx, d.cfg.LeaseTTL-d.cfg.LeaseTTL/5-d.now().Sub(start))
	defer cancel()

	res, err := r.run(runCtx, l.ID)
	for {
		to, join := d.settle(ctx, l, r, res, err)
		if !join {
			return res, err
		}

		res, err = r.advance(runCtx, l.ID, to, nil)
		if err == nil {
			res, err = r.run(runCtx, l.ID)
		}
	}
}

// settle ends the run that ended with res and runErr: it releases the lease, with the entity to run next after the time
// that the run's outcome asks for, or not until something makes it due. It is made on a context of its own, for a run
// that was cancelled has to release its lease all the same.
//
// An entity that rests in a join state whose children are all final is not released: settle returns the state to
// advance it to, and true, and the lease stays with the run.
func (d *Driver) settle(ctx context.Context, l lease, r runner, res workflow.Result, runErr error) (workflow.State, bool) {
	ctx, cancel := detached(ctx)
	defer cancel()

	after := d.after(res, runErr)
	to, joins := r.joins[res.State]
	if runErr != nil || res.Outcome != workflow.Idle || !joins {
		if err := d.releaseLease(ctx, d.q, l, after); err != nil {
			log.Ctx(ctx).Error("workflow driver: release", "error", err)
		}

		return "", false
	}

	// The children are counted, and the lease released if they are not all final, under the write lock. A child that
	// finishes at this moment waits for that lock to take its own, to wake the entity: it is woken after the release,
	// and not between the count and the release, which would lose the wake-up.
	finished := false
	err := inTx(ctx, d.pool, func(tx *sql.Tx) error {
		q := d.q.WithTx(tx)
		if _, err := q.LockLeasedWorkflowEntity(ctx, db.LockLeasedWorkflowEntityParams{ID: l.ID, LeaseToken: l.LeaseToken}); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return errLeaseLost
			}

			return fmt.Errorf("lock %s %q: %w", l.Definition, l.ID, err)
		}
		done, err := q.WorkflowChildrenFinished(ctx, l.ID)
		if err != nil {
			return fmt.Errorf("count the children of %s %q that are not final: %w", l.Definition, l.ID, err)
		}
		if finished = done; finished {
			return nil
		}

		return d.releaseLease(ctx, q, l, after)
	})
	switch {
	case errors.Is(err, errLeaseLost):
		log.Ctx(ctx).Warn("workflow driver: the lease of the entity passed to another run before it was settled", "workflow", l.Definition, "entity", l.ID)
	case err != nil:
		log.Ctx(ctx).Error("workflow driver: settle", "workflow", l.Definition, "entity", l.ID, "error", err)
	}

	return to, finished && err == nil
}

// after is when the entity is to run next, in milliseconds from the release of the lease, or NULL for not until
// something makes it due, from what the run said:
//
//   - a run with no error leaves the entity at rest;
//   - a cancelled entity rests for good;
//   - a run that was stopped, by its context or its lease running short, or by the limit of transitions, is not over:
//     the entity is due at once, and the work that it is in the middle of goes on;
//   - a run that is to be retried waits as long as the run advised, which is what Retry and Yield say;
//   - a failure that was recorded is the end of the entity, which rests;
//   - any other error gave no advice, and the entity waits the Backoff of the driver.
func (d *Driver) after(res workflow.Result, err error) sql.NullInt64 {
	switch {
	case err == nil, errors.Is(err, workflow.ErrCancelled):
		return sql.NullInt64{}
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, workflow.ErrTransitionLimit):
		return milliseconds(0)
	case res.Outcome == workflow.Waiting:
		return milliseconds(res.RetryAfter)
	case res.Outcome == workflow.Final:
		return sql.NullInt64{}
	default:
		return milliseconds(d.cfg.Backoff)
	}
}

// milliseconds is a wait as the queries take it.
func milliseconds(wait time.Duration) sql.NullInt64 {
	return sql.NullInt64{Int64: max(wait.Milliseconds(), 0), Valid: true}
}

// releaseLease ends the lease that l holds: the entity is to run after the wait, or, with NULL, not until something
// makes it due. A lease that is no longer l's is not an error, for a run that outlived it has nothing to give back.
func (d *Driver) releaseLease(ctx context.Context, q *db.Queries, l lease, after sql.NullInt64) error {
	released, err := q.ReleaseWorkflowEntity(ctx, db.ReleaseWorkflowEntityParams{
		Now: d.now().UnixMilli(), AfterMs: after, ID: l.ID, LeaseToken: l.LeaseToken,
	})
	if err != nil {
		return fmt.Errorf("release the lease of %s %q: %w", l.Definition, l.ID, err)
	}
	if released == 0 {
		log.Ctx(ctx).Warn("workflow driver: the lease of the entity passed to another run before it was released", "workflow", l.Definition, "entity", l.ID)
	}

	return nil
}

// releaseUnrun gives back the lease of an entity that was leased and not run, on a context of its own: the entity is due
// as it was.
func (d *Driver) releaseUnrun(ctx context.Context, l lease) {
	ctx, cancel := detached(ctx)
	defer cancel()

	if err := d.releaseLease(ctx, d.q, l, milliseconds(0)); err != nil {
		log.Ctx(ctx).Error("workflow driver: release", "error", err)
	}
}

// report logs the error of a run, with what the run says of the entity. A cancel is no error of the run.
func (*Driver) report(ctx context.Context, l lease, res workflow.Result, err error) {
	if err == nil || errors.Is(err, workflow.ErrCancelled) {
		return
	}

	log.Ctx(ctx).Warn("workflow driver: a run ended with an error",
		"workflow", l.Definition, "entity", l.ID, "state", res.State, "outcome", res.Outcome, "error", err)
}

// detached returns a context for what has to be done although ctx was cancelled: it has the values of ctx, and runs for
// cleanupTimeout at most.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}

// newToken is the token of the lease that RunNow takes: 16 random bytes in hex, so that the lease of a run is told from
// every other that held its entity. A scan does not use it: the query that it leases with makes a token for every row.
func newToken() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:]) // it never fails: a system with no randomness ends the process

	return hex.EncodeToString(raw[:])
}
