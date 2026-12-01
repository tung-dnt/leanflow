package pgstore

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tung-dnt/leanflow/pgstore/internal/db"
	"github.com/tung-dnt/leanflow/workflow"
)

// cleanupTimeout bounds what has to outlive the context of a run that was stopped: the rollback of a transaction, and
// the release of a lease. They are made on a context of their own, as a decision is (decisionTimeout), because a
// context that was cancelled is the very case in which they are needed.
const cleanupTimeout = 5 * time.Second

// ErrNotFound is what Store.Load reports for an entity that does not exist, and what RunNow reports for an id that no
// entity has.
var ErrNotFound = errors.New("no such entity")

// Instance is an entity of a workflow as the Store keeps it, in a row of workflow_entities. Payload is the data of the
// definition's own type P, kept as JSON and written with every transition: what a Do changes in it is stored by the
// Transition that follows.
//
// ID is the key of the entity, and is unique across every workflow. ParentID is the entity that started this one as
// one of its children, and is "" for an entity that is no one's child; the Store reads it, and Start does not write
// it (StartChildren gives a child its parent). Cause is why the entity failed, and is set only on the way to the
// failed state. Cancelled is set by Store.Cancel, and the Store reads it.
type Instance[P any] struct {
	ID        string
	ParentID  string
	Status    workflow.State
	Attempts  int
	Cause     string
	Cancelled bool
	Payload   P
}

// Store keeps the entities of one version of a definition, as Instances with a payload of type P, in the table
// workflow_entities that every definition shares. It is the definition's Entity, a CauseSetter, so that the cause of a
// Fail is kept with the entity that failed, and a Canceller. An entity is stamped with the definition's version when it
// is started, and only the Store of that version loads and moves it: the Store of another version finds no such
// entity.
//
// A step is one transaction: the lock on the entity's row, the check of its status, the step's Commit and the write of
// the new status. The lease of the run is taken from the context, where the Driver puts it: a step that carries the
// token of a lease may move only an entity that is held by that lease, and one that carries none may move an entity only
// while no live lease holds it. So a run that lost its entity to another, by running past its lease, is refused with
// ErrConflict, as one that lost it to a peer's step is.
//
// The status of an entity decides when it is due to run: an entity that is neither idle nor final is due as it
// enters its state, one at rest waits (its next_run_at is NULL) until something makes it due, and a final one is
// finished. A child that is finished makes its parent due when no sibling is left.
type Store[P any] struct {
	pool          *pgxpool.Pool
	q             *db.Queries
	name          string
	version       int32
	initial       workflow.State
	idles, finals map[workflow.State]struct{}
	failed        workflow.State
	initialCommit func(ctx context.Context, tx pgx.Tx, e *Instance[P]) error
}

var (
	_ workflow.Entity[*Instance[struct{}], pgx.Tx] = (*Store[struct{}])(nil)
	_ workflow.CauseSetter[*Instance[struct{}]]    = (*Store[struct{}])(nil)
	_ workflow.Canceller[*Instance[struct{}]]      = (*Store[struct{}])(nil)
)

// NewStore builds the Store of def on pool. It reads the definition's name and version, the state its initial
// transition goes to and that transition's Commit (for the children that StartChildren starts), its idle and final
// states and its failed one. A pool that is nil, a definition with no name, a negative version and a definition with no
// initial transition are ErrInvalidDefinition.
func NewStore[P any](pool *pgxpool.Pool, def workflow.Definition[*Instance[P], pgx.Tx]) (*Store[P], error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: no connection pool", workflow.ErrInvalidDefinition)
	}
	if def.Name == "" {
		return nil, fmt.Errorf("%w: no name", workflow.ErrInvalidDefinition)
	}
	if def.Version < 0 || def.Version > math.MaxInt32 {
		return nil, fmt.Errorf("%w: %s: version %d is out of range", workflow.ErrInvalidDefinition, def.Name, def.Version)
	}
	i := slices.IndexFunc(def.Transitions, func(t workflow.Transition[*Instance[P], pgx.Tx]) bool { return t.From == "" })
	if i < 0 {
		return nil, fmt.Errorf("%w: %s has no initial transition (one from \"\")", workflow.ErrInvalidDefinition, def.Name)
	}

	s := &Store[P]{
		pool:          pool,
		q:             db.New(pool),
		name:          def.Name,
		version:       int32(def.Version),
		initial:       def.Transitions[i].To,
		idles:         make(map[workflow.State]struct{}, len(def.Idles)),
		finals:        make(map[workflow.State]struct{}, len(def.Finals)+1),
		failed:        def.Failed,
		initialCommit: def.Transitions[i].Commit,
	}
	for _, state := range def.Idles {
		s.idles[state] = struct{}{}
	}
	for _, state := range slices.Concat(def.Finals, []workflow.State{def.Failed}) {
		s.finals[state] = struct{}{}
	}

	return s, nil
}

// leaseKey is the key of the lease of a run in a context.
type leaseKey struct{}

// withLease returns a copy of ctx that carries the token of the lease that a run holds, for the Store to fence its
// writes on.
func withLease(ctx context.Context, token pgtype.UUID) context.Context {
	return context.WithValue(ctx, leaseKey{}, token)
}

// leaseOf is the token of the lease that ctx carries, and is not Valid when there is none.
func leaseOf(ctx context.Context) pgtype.UUID {
	if token, ok := ctx.Value(leaseKey{}).(pgtype.UUID); ok {
		return token
	}

	return pgtype.UUID{}
}

// detached returns a context for what has to be done although ctx was cancelled: it has the values of ctx, and runs for
// cleanupTimeout at most.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}

// inTx runs fn in one transaction of pool: it commits if fn returns nil, and rolls back if it does not. The rollback is
// made on a context of its own, so that the transaction of a run that was cancelled does not wait for the connection to
// be closed to give up its locks.
func inTx(ctx context.Context, pool *pgxpool.Pool, fn func(tx pgx.Tx) error) (err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollback, cancel := detached(ctx)
		defer cancel()

		// A commit that failed has closed the transaction, and leaves nothing to roll back.
		if rerr := tx.Rollback(rollback); rerr != nil && !errors.Is(rerr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("roll back: %w", rerr))
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	committed = true

	return nil
}

// int32Of is n as the integer column holds it.
func int32Of(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < 0 {
		return 0
	}

	return int32(n)
}

// final reports whether an entity in the state is finished: it is in a final state, or the failed one.
func (s *Store[P]) final(state workflow.State) bool {
	_, final := s.finals[state]

	return final
}

// due reports whether an entity that enters the state is to run at once: it does not wait there, and is not finished.
func (s *Store[P]) due(state workflow.State) bool {
	_, idle := s.idles[state]

	return !idle && !s.final(state)
}

// instance is the entity of a row, with its payload decoded.
func (s *Store[P]) instance(row db.WorkflowEntity) (*Instance[P], error) {
	e := &Instance[P]{
		ID:        row.ID,
		ParentID:  row.ParentID.String,
		Status:    workflow.State(row.Status),
		Attempts:  int(row.Attempts),
		Cause:     row.Cause,
		Cancelled: row.CancelledAt.Valid,
	}
	if err := json.Unmarshal(row.Payload, &e.Payload); err != nil {
		return nil, fmt.Errorf("decode the payload of %s %q: %w", s.name, row.ID, err)
	}

	return e, nil
}

// Load reads the entity. An entity that does not exist, or that belongs to another workflow or another version of
// this one, is an error that wraps ErrNotFound.
func (s *Store[P]) Load(ctx context.Context, id string) (*Instance[P], error) {
	row, err := s.q.GetWorkflowEntity(ctx, db.GetWorkflowEntityParams{ID: id, Definition: s.name, Version: s.version})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s %q", ErrNotFound, s.name, id)
	}
	if err != nil {
		return nil, fmt.Errorf("load %s %q: %w", s.name, id, err)
	}

	return s.instance(row)
}

// Insert stores e in the definition's initial state, and runs commit in the same transaction, unless an entity with
// its ID exists: then it stores nothing, runs nothing, and reports false. Two Inserts of one ID that run at the same
// time store it once.
func (s *Store[P]) Insert(ctx context.Context, e *Instance[P], commit func(pgx.Tx) error) (bool, error) {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return false, fmt.Errorf("encode the payload of %s %q: %w", s.name, e.ID, err)
	}

	inserted := false
	err = inTx(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := s.q.WithTx(tx).InsertWorkflowEntity(ctx, db.InsertWorkflowEntityParams{
			ID: e.ID, Definition: s.name, Version: s.version, Status: string(s.initial), Payload: payload, Due: s.due(s.initial),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // it exists: there is nothing to commit with
		}
		if err != nil {
			return fmt.Errorf("insert %s %q: %w", s.name, e.ID, err)
		}
		if commit != nil {
			if err := commit(tx); err != nil {
				return err
			}
		}
		inserted = true

		return nil
	})
	if err != nil {
		return false, err
	}

	return inserted, nil
}

// StartChildren is called by the Commit of a parent's transition, with the transaction it is given, and starts the
// children there: each is stored in the initial state of this Store's definition, as a child of parentID, and the
// definition's initial Commit, if it has one, runs with the same transaction. The children and the parent's move are
// one transaction, so a parent that does not commit has started none of them. A child whose ID exists is an error that
// wraps ErrConflict, and the Commit that returns it rolls the whole step back.
//
// The Store is the one of the children's workflow, and the parent's workflow joins them: see Definition.Joins.
func (s *Store[P]) StartChildren(ctx context.Context, tx pgx.Tx, parentID string, children ...*Instance[P]) error {
	q := s.q.WithTx(tx)
	for _, child := range children {
		payload, err := json.Marshal(child.Payload)
		if err != nil {
			return fmt.Errorf("encode the payload of %s %q, a child of %q: %w", s.name, child.ID, parentID, err)
		}
		_, err = q.InsertWorkflowEntity(ctx, db.InsertWorkflowEntityParams{
			ID: child.ID, Definition: s.name, Version: s.version, Status: string(s.initial), Payload: payload,
			ParentID: pgtype.Text{String: parentID, Valid: true}, Due: s.due(s.initial),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s %q, a child of %q, exists", workflow.ErrConflict, s.name, child.ID, parentID)
		}
		if err != nil {
			return fmt.Errorf("start %s %q, a child of %q: %w", s.name, child.ID, parentID, err)
		}
		if s.initialCommit != nil {
			started := *child
			started.ParentID = parentID
			if err := s.initialCommit(ctx, tx, &started); err != nil {
				return err
			}
		}
	}

	return nil
}

// Transition moves the entity from one state to another, in one transaction: it locks the entity's row, and reports
// ErrConflict if the caller may not move it (it is held by another run's lease, or does not exist) or is no longer in
// from, and ErrCancelled if it was cancelled; it runs commit, and an error of commit rolls everything back; it writes the
// new status, with the payload of e; and, if to is final and the entity is a child, it wakes the parent when no sibling
// is left unfinished.
//
// The attempts are reset by the move, except into the failed state, which keeps those of e, with its cause. The
// entity is due again at once unless to is idle or final. It is returned as stored.
func (s *Store[P]) Transition(ctx context.Context, e *Instance[P], from, to workflow.State, commit func(pgx.Tx) error) (*Instance[P], error) {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return nil, fmt.Errorf("encode the payload of %s %q: %w", s.name, e.ID, err)
	}
	final := s.final(to)
	move := db.MoveWorkflowEntityParams{
		ID: e.ID, Status: string(to), Payload: payload, Due: s.due(to), Final: final,
	}
	if to == s.failed {
		move.Attempts, move.Cause = int32Of(e.Attempts), e.Cause
	}

	var moved db.WorkflowEntity
	err = inTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		row, err := q.LockWorkflowEntity(ctx, db.LockWorkflowEntityParams{ID: e.ID, Definition: s.name, Version: s.version, LeaseToken: leaseOf(ctx)})
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s %q is held by the lease of another run, or does not exist", workflow.ErrConflict, s.name, e.ID)
		}
		if err != nil {
			return fmt.Errorf("lock %s %q: %w", s.name, e.ID, err)
		}
		if row.CancelledAt.Valid {
			return fmt.Errorf("%w: %s %q", workflow.ErrCancelled, s.name, e.ID)
		}
		if workflow.State(row.Status) != from {
			return fmt.Errorf("%w: %s %q is in %q, not in %q", workflow.ErrConflict, s.name, e.ID, row.Status, from)
		}
		if commit != nil {
			if err := commit(tx); err != nil {
				return err
			}
		}
		if moved, err = q.MoveWorkflowEntity(ctx, move); err != nil {
			return fmt.Errorf("move %s %q to %q: %w", s.name, e.ID, to, err)
		}
		if !final || !row.ParentID.Valid {
			return nil
		}

		// The parent is locked before its children are counted. Children that finish together reach this point in
		// turn, so the last of them to commit sees every other one finished, and wakes the parent; without the lock,
		// each could count the others unfinished, and none would.
		if err := q.LockWorkflowParent(ctx, row.ParentID.String); err != nil {
			return fmt.Errorf("lock the parent of %s %q: %w", s.name, e.ID, err)
		}
		if _, err := q.WakeFinishedWorkflowParent(ctx, row.ParentID.String); err != nil {
			return fmt.Errorf("wake the parent of %s %q: %w", s.name, e.ID, err)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return s.instance(moved)
}

// Claim counts an attempt on the entity, if it is still in the status that e has and the caller may move it (see
// Transition), and returns it as stored. An entity that is not as e saw it is ErrConflict, and one that was cancelled
// ErrCancelled.
func (s *Store[P]) Claim(ctx context.Context, e *Instance[P]) (*Instance[P], error) {
	row, err := s.q.ClaimWorkflowEntity(ctx, db.ClaimWorkflowEntityParams{
		ID: e.ID, Definition: s.name, Version: s.version, Status: string(e.Status), LeaseToken: leaseOf(ctx),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s %q is not in %q for this run", workflow.ErrConflict, s.name, e.ID, e.Status)
	}
	if err != nil {
		return nil, fmt.Errorf("claim %s %q: %w", s.name, e.ID, err)
	}
	if row.CancelledAt.Valid {
		return nil, fmt.Errorf("%w: %s %q", workflow.ErrCancelled, s.name, e.ID)
	}

	return s.instance(row)
}

// Cancel cancels the entity of this definition, of whatever version, unless it is finished: it stays in the state it
// is in, the Driver runs it no more, and every later step of it is refused with ErrCancelled. A step that is running
// when it lands is not written. A cancelled child counts as finished, so its parent's join does not wait for it.
//
// Cancelling an entity that is finished, or cancelled already, changes nothing. One that does not exist is ErrNotFound.
func (s *Store[P]) Cancel(ctx context.Context, id string) error {
	return inTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		parent, err := q.CancelWorkflowEntity(ctx, db.CancelWorkflowEntityParams{ID: id, Definition: s.name})
		if errors.Is(err, pgx.ErrNoRows) {
			kind, err := q.GetWorkflowEntityVersion(ctx, id)
			if errors.Is(err, pgx.ErrNoRows) || (err == nil && kind.Definition != s.name) {
				return fmt.Errorf("%w: %s %q", ErrNotFound, s.name, id)
			}

			return err
		}
		if err != nil {
			return fmt.Errorf("cancel %s %q: %w", s.name, id, err)
		}
		if !parent.Valid {
			return nil
		}
		// As in Transition: the parent is locked before its children are counted.
		if err := q.LockWorkflowParent(ctx, parent.String); err != nil {
			return fmt.Errorf("lock the parent of %s %q: %w", s.name, id, err)
		}
		if _, err := q.WakeFinishedWorkflowParent(ctx, parent.String); err != nil {
			return fmt.Errorf("wake the parent of %s %q: %w", s.name, id, err)
		}

		return nil
	})
}

// Cancelled reports whether e was cancelled.
func (*Store[P]) Cancelled(e *Instance[P]) bool { return e.Cancelled }

// WithCause returns a copy of e that carries the cause of a Fail, for the Commit of the transition to the failed state,
// and for the Transition that records it.
func (*Store[P]) WithCause(e *Instance[P], cause error) *Instance[P] {
	failing := *e
	failing.Cause = ""
	if cause != nil {
		failing.Cause = cause.Error()
	}

	return &failing
}

// Status is the state that e is in.
func (*Store[P]) Status(e *Instance[P]) workflow.State { return e.Status }

// ID is the key of e.
func (*Store[P]) ID(e *Instance[P]) string { return e.ID }

// Attempts is how many attempts have been counted on e.
func (*Store[P]) Attempts(e *Instance[P]) int { return e.Attempts }
