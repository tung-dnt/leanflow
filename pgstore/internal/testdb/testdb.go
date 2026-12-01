// Package testdb gives the tests a PostgreSQL schema of their own: on the server that LEANFLOW_TEST_DATABASE_URL
// names (CI's service), or else in a throwaway postgres:17-alpine container that testcontainers starts for the test
// process and that its Ryuk reaper removes if the process dies first. So `go test ./...` needs Docker and nothing else.
package testdb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// EnvURL is the environment variable that names the server the tests use. When it is set, no container is started.
const EnvURL = "LEANFLOW_TEST_DATABASE_URL"

// Schema returns a connection string whose search_path is a schema that only this call uses, created empty, and a
// function that drops the schema and stops the container, if one was started.
func Schema(ctx context.Context) (string, func(), error) {
	base, stop, err := server(ctx)
	if err != nil {
		return "", stop, err
	}

	u, err := url.Parse(base)
	if err != nil {
		stop()

		return "", func() {}, fmt.Errorf("testdb: parse %s: %w", EnvURL, err)
	}
	schema := "test_" + strings.ToLower(rand.Text())
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	conn := u.String()

	ident := pgx.Identifier{schema}.Sanitize()
	if err := exec(ctx, base, "CREATE SCHEMA "+ident); err != nil {
		stop()

		return "", func() {}, err
	}

	return conn, func() {
		if err := exec(context.Background(), base, "DROP SCHEMA IF EXISTS "+ident+" CASCADE"); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		stop()
	}, nil
}

// server is the base connection string: EnvURL, or a container started for it.
func server(ctx context.Context) (string, func(), error) {
	if u := os.Getenv(EnvURL); u != "" {
		return u, func() {}, nil
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	c, err := postgres.Run(ctx, "postgres:17-alpine",
		postgres.WithDatabase("leanflow_test"),
		postgres.WithUsername("leanflow"),
		postgres.WithPassword("leanflow"),
		postgres.BasicWaitStrategies(),
		// testcontainers narrates every start and stop on the default logger, into every package's output.
		testcontainers.WithLogger(log.New(io.Discard, "", 0)),
	)
	stop := func() {
		if c == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := testcontainers.TerminateContainer(c, testcontainers.StopContext(ctx)); err != nil {
			fmt.Fprintln(os.Stderr, "testdb: terminate the container:", err)
		}
	}
	if err != nil {
		return "", stop, fmt.Errorf("testdb: start postgres (is Docker running, or %s set?): %w", EnvURL, err)
	}

	u, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return "", stop, fmt.Errorf("testdb: connection string: %w", err)
	}

	return u, stop, nil
}

func exec(ctx context.Context, conn, sql string) (err error) {
	c, err := pgx.Connect(ctx, conn)
	if err != nil {
		return fmt.Errorf("testdb: connect: %w", err)
	}
	defer func() { err = errors.Join(err, c.Close(ctx)) }()

	if _, err := c.Exec(ctx, sql); err != nil {
		return fmt.Errorf("testdb: %s: %w", sql, err)
	}

	return nil
}
