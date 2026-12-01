package workflow_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workflow "github.com/tung-dnt/leanflow/workflow"
)

func TestNew__RejectsANegativeTimeoutOrVersion(t *testing.T) {
	timeout := pipeline()
	timeout.Transitions[pipelineStep].Timeout = -time.Second
	version := pipeline()
	version.Version = -1

	for name, def := range map[string]definition{"timeout": timeout, "version": version} {
		t.Run(name, func(t *testing.T) {
			_, err := workflow.New(def, workflow.Entity[*item, *tx](newMemStore()))

			require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
		})
	}
}

func TestRun__ADoThatRunsPastItsTimeoutFailsWithErrHandlerTimeout(t *testing.T) {
	for name, do := range map[string]func(context.Context, *item, any) error{
		"one that honours its context": func(ctx context.Context, _ *item, _ any) error {
			<-ctx.Done()

			return ctx.Err()
		},
		"one that ignores it and returns nil late": func(context.Context, *item, any) error {
			time.Sleep(30 * time.Millisecond)

			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			def := pipeline()
			def.Transitions[pipelineStep].Do = do
			def.Transitions[pipelineStep].Timeout = 5 * time.Millisecond
			store := newMemStore(item{ID: "a", Status: "working"})

			res, err := newOrchestrator(t, def, store).Run(t.Context(), "a")

			require.ErrorIs(t, err, workflow.ErrHandlerTimeout)
			assert.Equal(t, workflow.Result{State: "failed", Outcome: workflow.Final}, res, "no retry is left, so the timeout fails the entity")
			assert.Equal(t, []string{"working"}, store.fails)
		})
	}
}

func TestRun__ADoThatEndsInsideItsTimeoutIsNotTouchedByIt(t *testing.T) {
	def := pipeline()
	def.Transitions[pipelineStep].Timeout = time.Minute
	store := newMemStore(item{ID: "a", Status: "working"})

	res, err := newOrchestrator(t, def, store).Run(t.Context(), "a")

	require.NoError(t, err)
	assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Final}, res)
}

func TestRun__ACancelledEntityIsTakenNoFurtherAndOnErrorIsNotAsked(t *testing.T) {
	def := pipeline()
	asked := 0
	def.OnError = func(context.Context, *item, transition, int, error) workflow.Decision {
		asked++

		return workflow.Decision{Kind: workflow.Fail}
	}
	store := newMemStore(item{ID: "a", Status: "queued", Cancelled: true})

	res, err := newOrchestrator(t, def, store).Run(t.Context(), "a")

	require.ErrorIs(t, err, workflow.ErrCancelled)
	assert.Equal(t, workflow.Result{State: "queued", Outcome: workflow.Cancelled}, res)
	assert.Empty(t, store.updates)
	assert.Zero(t, asked)
}

func TestRun__ACancelThatLandsWhileDoRunsKeepsTheStepFromBeingWritten(t *testing.T) {
	def := pipeline()
	store := newMemStore(item{ID: "a", Status: "working"})
	def.Transitions[pipelineStep].Do = func(context.Context, *item, any) error {
		store.cancel("a")

		return nil
	}
	def.Transitions[pipelineStep].Commit = commits("work")

	res, err := newOrchestrator(t, def, store).Run(t.Context(), "a")

	require.ErrorIs(t, err, workflow.ErrCancelled)
	assert.Equal(t, workflow.Result{State: "working", Outcome: workflow.Cancelled}, res)
	assert.Equal(t, state("working"), store.row("a").Status)
	assert.Empty(t, store.row("a").Commits, "the Commit of the step was not kept")
	assert.Empty(t, store.fails, "a cancel is not a failure")
}

func TestAdvance__ACancelledEntityIsNotAdvanced(t *testing.T) {
	store := newMemStore(item{ID: "a", Status: "parked", Cancelled: true})
	def := pipeline()
	def.Transitions = append(def.Transitions, transition{From: "parked", To: "working"})

	res, err := newOrchestrator(t, def, store).Advance(t.Context(), "a", "working", nil)

	require.ErrorIs(t, err, workflow.ErrCancelled)
	assert.Equal(t, workflow.Cancelled, res.Outcome)
	assert.Equal(t, state("parked"), store.row("a").Status)
}
