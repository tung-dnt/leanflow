package workflow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/log"
	workflow "github.com/tung-dnt/leanflow/workflow"
)

func TestNew__RejectsAJoinThatIsNotFromAnIdleStateToADeclaredTransition(t *testing.T) {
	joinable := func() definition {
		def := pipeline()
		def.Transitions = append(def.Transitions, transition{From: "parked", To: "done"})

		return def
	}

	for _, tc := range []struct {
		name  string
		joins map[state]state
	}{
		{"from a state that is not idle", map[state]state{"working": "done"}},
		{"from a final state", map[state]state{"done": "working"}},
		{"from the failed state", map[state]state{"failed": "working"}},
		{"from a state that is no state of the workflow", map[state]state{"limbo": "done"}},
		{"from an idle state to a state that no transition of it goes to", map[state]state{"parked": "working"}},
		{"to no state", map[state]state{"parked": ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := joinable()
			def.Joins = tc.joins

			o, err := workflow.New(def, workflow.Entity[*item, *tx](newMemStore()))

			require.ErrorIs(t, err, workflow.ErrInvalidDefinition)
			assert.Nil(t, o)
		})
	}

	t.Run("an idle state with a declared transition to the target is a join", func(t *testing.T) {
		def := joinable()
		def.Joins = map[state]state{"parked": "done"}

		_, err := workflow.New(def, workflow.Entity[*item, *tx](newMemStore()))

		require.NoError(t, err)
	})
	t.Run("no joins is no join", func(t *testing.T) {
		_, err := workflow.New(joinable(), workflow.Entity[*item, *tx](newMemStore()))

		require.NoError(t, err)
	})
}

func TestRun__EveryTransitionIsOneSpanThatNamesTheWorkflowTheEntityAndTheEdge(t *testing.T) {
	var out bytes.Buffer
	ctx := log.NewContext(t.Context(), slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	def := pipeline()
	def.Transitions[pipelineStep].Do = func(ctx context.Context, _ *item, _ any) error {
		log.Ctx(ctx).Info("in the step")

		return errBoom
	}
	store := newMemStore(item{ID: "a", Status: "queued"})

	res, err := newOrchestrator(t, def, store).Run(ctx, "a")

	require.ErrorIs(t, err, errBoom, "the failure that was recorded")
	assert.Equal(t, workflow.Result{State: "failed", Outcome: workflow.Final}, res)
	var records []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(out.String()), "\n") {
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec))
		records = append(records, rec)
	}
	var ends []map[string]any
	for _, rec := range records {
		if rec["msg"] == "span" {
			ends = append(ends, rec)
		}
	}
	require.Len(t, ends, 2, "queued to working, and working to done: one span each. The failure of the second, and the "+
		"recording of it, are inside its span")
	for i, edge := range [][2]string{{"queued", "working"}, {"working", "done"}} {
		assert.Equal(t, "workflow.transition", ends[i]["span"])
		assert.Equal(t, "pipeline", ends[i]["workflow"])
		assert.Equal(t, "a", ends[i]["entity"])
		assert.Equal(t, edge[0], ends[i]["from"])
		assert.Equal(t, edge[1], ends[i]["to"])
		assert.NotContains(t, ends[i], "parent_span_id")
	}
	assert.Equal(t, "INFO", ends[0]["level"])
	assert.NotContains(t, ends[0], "error", "a step that went through ends without an error")
	assert.Equal(t, "WARN", ends[1]["level"])
	assert.Equal(t, "boom", ends[1]["error"], "a step that failed ends with its failure")

	var inside map[string]any
	for _, rec := range records {
		if rec["msg"] == "in the step" {
			inside = rec
		}
	}
	require.NotNil(t, inside, "the Do logged")
	assert.Equal(t, "workflow.transition", inside["span"], "what a Do logs is tied to the span of its step")
	assert.Equal(t, ends[1]["span_id"], inside["span_id"])
}
