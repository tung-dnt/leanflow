package pgstore_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tung-dnt/leanflow/pgstore"
	"github.com/tung-dnt/leanflow/pgstore/internal/db"
	"github.com/tung-dnt/leanflow/pgstore/internal/testdb"
)

var (
	pool *pgxpool.Pool
	q    *db.Queries
)

// testSchema is what only these tests have, in the throwaway schema beside the migrations:
//
//   - workflow_test_writes is a domain table: the Commits of the tests write a row to it through the transaction of
//     their step, so that a test can tell what a step kept and what it rolled back.
//   - workflow_test_slow_finish widens one window on purpose, as the faults of servertest do. A row whose id starts
//     with "slow/" takes 50ms to finish: its UPDATE of finished_at ends late, with the transaction of the step still
//     open, so children that finish together are all between their own write and their parent's wake-up at the same
//     moment. A parent that was woken without the lock on its row would then be woken by none of them.
const testSchema = `
CREATE TABLE workflow_test_writes (
    seq    BIGSERIAL PRIMARY KEY,
    entity TEXT NOT NULL,
    step   TEXT NOT NULL
);

CREATE FUNCTION workflow_test_slow_finish() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(0.05);
    RETURN NULL;
END
$$;

CREATE TRIGGER workflow_test_slow_finish
    AFTER UPDATE OF finished_at ON workflow_entities
    FOR EACH ROW
    WHEN (OLD.finished_at IS NULL AND NEW.finished_at IS NOT NULL AND NEW.id LIKE 'slow/%')
    EXECUTE FUNCTION workflow_test_slow_finish();
`

// maxConns is more than a test holds open at once: a transaction that waits for a lock keeps its connection, and a
// pool that is too small would turn that into a wait for a connection that the lock holder does not need.
const maxConns = 32

// TestMain builds a throwaway schema from the embedded migrations, so that the tests of the store and the driver run
// the exact DDL and queries that production runs. The tests of the runner itself, which use an in-memory Entity,
// share the process and do not touch it. In the process that the crash test kills, it runs that process's part instead.
func TestMain(m *testing.M) {
	if spec := os.Getenv(crashChild); spec != "" {
		os.Exit(runCrashChild(spec))
	}
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	ctx := context.Background()

	conn, cleanup, err := testdb.Schema(ctx)
	defer cleanup()
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgstore tests:", err)

		return 1
	}

	cfg, err := pgxpool.ParseConfig(conn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgstore tests: connection string:", err)

		return 1
	}
	cfg.MaxConns = maxConns
	if pool, err = pgxpool.NewWithConfig(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "pgstore tests: connect:", err)

		return 1
	}
	defer pool.Close()

	ups, err := fs.Glob(pgstore.Migrations, "migrations/*.up.sql")
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgstore tests: migrations:", err)

		return 1
	}
	for _, up := range ups {
		sql, err := fs.ReadFile(pgstore.Migrations, up)
		if err == nil {
			_, err = pool.Exec(ctx, string(sql))
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "pgstore tests:", up, err)

			return 1
		}
	}
	if _, err := pool.Exec(ctx, testSchema); err != nil {
		fmt.Fprintln(os.Stderr, "pgstore tests: test schema:", err)

		return 1
	}
	q = db.New(pool)

	return m.Run()
}
