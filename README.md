# leanflow

leanflow runs durable workflows in Go. You declare states and transitions as a typed `workflow.Definition`. leanflow moves each entity through it, one transaction per step, and resumes it after a crash from the status it stored.

It started as `pkg/workflow` in [Lean Go](https://github.com/tung-dnt/lean-go) and follows the model of [nestflow-js](https://github.com/tung-dnt/nestflow-js). The [comparison with nestflow-js](docs/comparison-nestflow.md) lists what maps across and what does not.

## Modules

| Module | Packages | Dependencies |
|---|---|---|
| `github.com/tung-dnt/leanflow` | `workflow` (definitions and the orchestrator), `worker` (a serial background loop), `log` (a context logger and spans on `log/slog`) | the standard library |
| `github.com/tung-dnt/leanflow/pgstore` | `pgstore`: `Store`, the PostgreSQL entity store, and `Driver`, which leases due entities and runs them | `pgx/v5` |
| `github.com/tung-dnt/leanflow/sqlitestore` | `sqlitestore`: `Store`, the SQLite entity store, and `Driver`, which leases due entities and runs them | `modernc.org/sqlite` |

All modules are released together at the same version: tag `vX.Y.Z` for the root, `pgstore/vX.Y.Z` for pgstore and `sqlitestore/vX.Y.Z` for sqlitestore.

### Choosing a store

Use `pgstore` when several processes run workflows against one database. Use `sqlitestore` for one process with a single writer: it needs SQLite 3.38 or newer and uses the pure Go driver `modernc.org/sqlite`, so it needs no CGO.

## Install

```sh
go get github.com/tung-dnt/leanflow/pgstore@latest
```

Apply the migrations in `pgstore/migrations` with your own migrations. They create the table `workflow_entities`. `pgstore.Migrations` embeds the same files.

## Use

[`pgstore/example_test.go`](pgstore/example_test.go) is a complete leave-approval workflow that `go vet` compiles on every change. In short:

1. Declare a `workflow.Definition` over `*pgstore.Instance[P]` and `pgx.Tx`, where `P` is your payload type.
2. Build its `pgstore.NewStore` and its `workflow.New` orchestrator.
3. Register the orchestrator with a `pgstore.NewDriver`, and run the driver in the background.
4. Call `Start` to create an entity. Call `Driver.Advance` to move one out of an idle state, and `Driver.RunNow` to run one inside a request.

Each transition has two halves:

- `Do` prepares. It runs outside the transaction and may run again after a failed commit, so it must be safe to repeat.
- `Commit` writes. It runs in the transaction that checks the entity's status and writes the new one, so its writes and the status change land together or not at all.

## Features

- **Static validation.** `workflow.New` rejects a definition with no failed state, overlapping idle and final states, edges out of final states, unknown targets, or a bad join.
- **Retries and failure policy.** `RetryPolicy` per transition, and `OnError` to retry, fail, move, yield, or drop.
- **Leases.** No two processes run one entity at once. A dead process's lease runs out on the database clock, and another driver resumes the entity.
- **Children and joins.** A step starts child entities in its own transaction. The parent waits in a join state until every child is finished.
- **Handler timeouts.** `Transition.Timeout` bounds `Do`. A `Do` that runs past it fails with `ErrHandlerTimeout`.
- **Cancellation.** `Store.Cancel` stops an entity in its current state. A step that is running when the cancel lands is not written.
- **Versioned definitions.** `Definition.Version` is stamped on each entity, and the driver runs the entity with the version that started it.

## Develop

You need Go, [just](https://github.com/casey/just), golangci-lint, and Docker. The pgstore tests start a PostgreSQL container, unless `LEANFLOW_TEST_DATABASE_URL` names a server. The sqlitestore tests need no Docker.

```sh
just check     # lint, generated-code drift, and the tests of all three modules
just recovery  # the SIGKILL crash test alone
just sqlc      # regenerate pgstore/internal/db and sqlitestore/internal/db after a change to their queries
```

CI runs the same recipes. A green CI run on `main` releases the commits since the last tag, by Conventional Commits: `feat` is a minor bump, `fix` and `perf` are a patch. Run the **Release** workflow by hand to choose the bump.

## License

[MIT](LICENSE)
