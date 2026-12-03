package sqlitestore_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/sqlitestore"
	workflow "github.com/tung-dnt/leanflow/workflow"
)

// crashChild is set, to "<database file>\t<definition>\t<id>", in the environment of the process that
// TestDriver__AProcessKilledInAStepIsResumedByAnotherFromItsStoredStatus starts and kills. TestMain runs crashChild
// in that process instead of the tests.
const crashChild = "LEANFLOW_CRASH_CHILD"

// crashLease is the lease of the process that is killed: the entity is free again this long after it took it.
const crashLease = time.Second

// runCrashChild runs the entity with a driver whose second step reports that it has started, on stdout, and then waits
// to be killed. It returns only if it was not.
func runCrashChild(spec string) int {
	err := crashRun(spec)
	fmt.Fprintln(os.Stderr, "crash child: the run ended, and was meant to be killed:", err)

	return 1
}

func crashRun(spec string) error {
	parts := strings.Split(spec, "\t")
	if len(parts) != 3 {
		return fmt.Errorf("%s is not database file, definition and id", crashChild)
	}
	path, name, id := parts[0], parts[1], parts[2]
	ctx := context.Background()

	db, err := sqlitestore.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	def := stepped(name, nil, func(ctx context.Context, _ *entity, _ any) error {
		fmt.Println("entered")
		<-ctx.Done()

		return ctx.Err()
	})
	store, err := sqlitestore.NewStore[data](db, def)
	if err != nil {
		return err
	}
	o, err := workflow.New(def, store)
	if err != nil {
		return err
	}
	d, err := sqlitestore.NewDriver(db, sqlitestore.DriverConfig{LeaseTTL: crashLease, PollInterval: time.Hour, Backoff: time.Second, Batch: 1})
	if err != nil {
		return err
	}
	if err := sqlitestore.Register(d, o); err != nil {
		return err
	}
	_, err = d.RunNow(ctx, id)

	return err
}

// The process that runs an entity is killed with SIGKILL in the middle of its second step, after the first was
// committed: nothing of it is left to clean up. Another driver takes the entity once the lease of the dead one has run
// out, resumes it from its stored status, and finishes it, so that each Commit is written exactly once.
func TestDriver__AProcessKilledInAStepIsResumedByAnotherFromItsStoredStatus(t *testing.T) {
	db := newDB(t)
	f := newFlow(t, db, stepped(unique(t, "wf"), nil, nil))
	id := unique(t, "e")
	f.start(t, id)

	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$") //nolint:gosec // G204: the test binary runs itself
	child.Env = append(os.Environ(), crashChild+"="+dbFile(t, db)+"\t"+f.def.Name+"\t"+id)
	child.Stderr = os.Stderr
	out, err := child.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	entered := make(chan bool, 1)
	go func() {
		s := bufio.NewScanner(out)
		for s.Scan() {
			if s.Text() == "entered" {
				entered <- true

				return
			}
		}
		entered <- false
	}()
	require.True(t, await(t, entered, "the child to enter its second step"))

	require.NoError(t, child.Process.Kill())
	var exit *exec.ExitError
	require.ErrorAs(t, child.Wait(), &exit, "the child was killed")
	assert.Equal(t, "stepped", rowOf(t, db, f.def.Name, id).Status, "the first step was committed before the kill")
	assert.True(t, rowOf(t, db, f.def.Name, id).LeaseToken.Valid, "and the dead process still holds the lease")

	d := newDriver(t, db, testConfig, f)
	var res workflow.Result
	until(t, "the lease of the dead process to run out", func() (bool, error) {
		res, err = d.RunNow(t.Context(), id)
		if errors.Is(err, workflow.ErrYield) {
			return false, nil
		}

		return true, err
	})

	assert.Equal(t, workflow.Result{State: "done", Outcome: workflow.Final}, res)
	assert.Equal(t, []string{"start", "one", "two"}, writesOf(t, db, id))
}
