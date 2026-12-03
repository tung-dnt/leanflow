// Package sqlitestore keeps the entities of leanflow workflows in SQLite and runs them: a Store is a definition's
// workflow.Entity over the shared table workflow_entities, and a Driver leases the entities that are due and runs them
// through their workflows, so that no entity runs in two places at once and none is lost when a process dies.
//
// It is pgstore for one host: the same API, with a *sql.DB in place of its connection pool and a *sql.Tx in place of its
// transaction, and the same guarantees. A step is one transaction, the lease of a run fences its writes, a finished
// child wakes its parent, and a run that is stopped leaves its entity due. What SQLite changes, and an application has
// to know, is this:
//
//   - A single writer. SQLite runs one write transaction at a time, on the whole database. Open has every transaction
//     begin by taking the write lock (BEGIN IMMEDIATE), and wait up to five seconds for it. That lock does the work of
//     pgstore's lock on the row of an entity, and of its SKIP LOCKED: no row is skipped because another run holds it.
//     Two drivers, in one process or in several on one host, and the requests that call RunNow take turns, and each
//     leases what is due when its turn comes; children that finish together are serialised, and the last to commit
//     wakes the parent. A step holds the lock from its first statement to its commit, its Commit included, so a Commit
//     is to be short, and is to write through the transaction it is given: a write through the pool waits for the lock
//     that its own step holds, and fails when the wait is over.
//   - The clock is Go's. pgstore keeps the times of leases and schedules by the clock of the database. SQLite has none
//     to keep them by, so every time in the table is written by the process that writes it, from its system clock, in
//     milliseconds since the Unix epoch, rounded down, and compared with the clock of the process that reads it. A lease
//     or a backoff can end up to a millisecond early for that. The processes that share a file share a host, and so a
//     clock. A clock that is set back lets a lease run on, and one that is set forward cuts it short.
//   - A lease is a random 16-byte token in hex. pgstore's is a UUID.
//   - The payload is JSON text, checked by json_valid and kept as the encoder wrote it. pgstore's is JSONB.
//   - The journal is a write-ahead log, with synchronous NORMAL: a commit survives the death of the process, and the
//     last ones can be lost to a power failure or a crash of the system.
//
// The processes that share a file reach it through shared memory, so it is to be on a local file system.
//
// It needs SQLite 3.38 or newer: the queries use RETURNING (3.35), the table is STRICT (3.37), and json_valid and
// json_each are built in from 3.38. The driver that Open uses, modernc.org/sqlite, bundles a newer one, and is Go all
// the way down, so it needs no CGO.
//
// The table is created by the migrations in Migrations, which the application applies with its own migrations.
package sqlitestore

import (
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"net/url"
	"strings"

	_ "modernc.org/sqlite" // registers the driver "sqlite", which Open uses
)

// Migrations holds the up and down migrations of the table workflow_entities, in golang-migrate's file naming.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// uriPath escapes what ends, or changes the meaning of, the path of a "file:" URI.
var uriPath = strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23")

// dsn is the name that opens the database file at path, with what every connection of the pool takes: a busy timeout
// of five seconds, a write-ahead journal, foreign keys, synchronous NORMAL, and a write lock at the begin of every
// transaction.
func dsn(path string) string {
	params := url.Values{
		"_pragma": {"busy_timeout(5000)", "journal_mode(WAL)", "foreign_keys(1)", "synchronous(NORMAL)"},
		"_txlock": {"immediate"},
	}

	return "file:" + uriPath.Replace(path) + "?" + params.Encode()
}

// Open opens the database file at path, and creates it if there is none, as the *sql.DB that NewStore and NewDriver
// take. Every connection of the pool keeps a write-ahead journal and foreign keys, and every transaction takes the
// write lock as it begins, and waits up to five seconds for it: SQLite has a single writer, and that lock does what
// pgstore does with the lock on the row of an entity (see the package). A *sql.DB that is opened any other way is to
// have these settings, or two steps that meet fail with SQLITE_BUSY instead of waiting for each other.
//
// It does not create the table: apply Migrations first.
func Open(path string) (*sql.DB, error) {
	if path == "" {
		return nil, errors.New("sqlitestore: open: no path")
	}

	pool, err := sql.Open("sqlite", dsn(path))
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: open %q: %w", path, err)
	}

	// The pool connects when it is first used: connect now, so that a file that cannot be opened is the error of Open.
	if err := pool.Ping(); err != nil {
		_ = pool.Close()

		return nil, fmt.Errorf("sqlitestore: open %q: %w", path, err)
	}

	return pool, nil
}
