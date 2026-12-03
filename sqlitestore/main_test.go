package sqlitestore_test

import (
	"database/sql"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tung-dnt/leanflow/sqlitestore"
)

// testSchema is what only these tests have, beside the migrations: workflow_test_writes is a domain table. The Commits
// of the tests write a row to it through the transaction of their step, so that a test can tell what a step kept and
// what it rolled back.
const testSchema = `
CREATE TABLE workflow_test_writes (
    seq    INTEGER PRIMARY KEY AUTOINCREMENT,
    entity TEXT NOT NULL,
    step   TEXT NOT NULL
);
`

// TestMain only has the process that the crash test kills run that process's part instead of the tests. Every test
// builds the database it runs on, so that the tests of the store and the driver run the exact DDL and queries that
// production runs, and none of them depends on another's rows.
func TestMain(m *testing.M) {
	if spec := os.Getenv(crashChild); spec != "" {
		os.Exit(runCrashChild(spec))
	}
	os.Exit(m.Run())
}

// newDB opens a database file of the test's own, with every migration applied and the domain table of testSchema, and
// closes it when the test and the drivers that it started are over.
func newDB(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sqlitestore.Open(filepath.Join(t.TempDir(), "leanflow.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })

	ups, err := fs.Glob(sqlitestore.Migrations, "migrations/*.up.sql")
	require.NoError(t, err)
	require.NotEmpty(t, ups, "the migrations are embedded")
	for _, up := range ups {
		ddl, err := fs.ReadFile(sqlitestore.Migrations, up)
		require.NoError(t, err, up)
		_, err = db.ExecContext(t.Context(), string(ddl))
		require.NoError(t, err, up)
	}
	_, err = db.ExecContext(t.Context(), testSchema)
	require.NoError(t, err, "the test schema")

	return db
}

// dbFile is the path of the file that the database is kept in, for a process that opens the same one.
func dbFile(t *testing.T, db *sql.DB) string {
	t.Helper()

	var path string
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path))

	return path
}
