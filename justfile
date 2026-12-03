# leanflow is three modules: the root (workflow, worker, log), pgstore and sqlitestore. Every recipe covers all three.

sqlc := "go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1"

# Print the recipes
help:
    @just --list --unsorted

# Every gate CI runs
check: lint sqlc-verify test

# golangci-lint on all three modules
lint:
    golangci-lint run ./...
    cd pgstore && golangci-lint run --config ../.golangci.yml ./...
    cd sqlitestore && golangci-lint run --config ../.golangci.yml ./...

# Regenerate pgstore's and sqlitestore's sqlc code from its queries and migrations
sqlc:
    cd pgstore && {{sqlc}} generate
    cd sqlitestore && {{sqlc}} generate

# Fail if the committed sqlc code is not what the queries generate, untracked files included
sqlc-verify: sqlc
    git diff --exit-code -- pgstore/internal/db
    test -z "$(git status --porcelain -- pgstore/internal/db)"
    git diff --exit-code -- sqlitestore/internal/db
    test -z "$(git status --porcelain -- sqlitestore/internal/db)"

# Tests of all three modules, with the race detector. pgstore needs Docker, or LEANFLOW_TEST_DATABASE_URL; sqlitestore needs none
test:
    go test -race ./...
    cd pgstore && go test -race ./...
    cd sqlitestore && go test -race ./...

# The SIGKILL crash test alone, uncached
recovery:
    cd pgstore && go test -race -count=1 -run 'TestDriver__AProcessKilledInAStep' .
    cd sqlitestore && go test -race -count=1 -run 'TestDriver__AProcessKilledInAStep' .
