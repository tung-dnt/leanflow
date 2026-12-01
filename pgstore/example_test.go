package pgstore_test

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tung-dnt/leanflow/pgstore"
	"github.com/tung-dnt/leanflow/workflow"
)

// Leave is the payload of a leave request.
type Leave struct {
	Days int `json:"days"`
}

// A leave request waits in submitted until someone approves it. The approval deducts the days in the same transaction
// that moves the request to approved.
func Example() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		panic(err)
	}

	type request = pgstore.Instance[Leave]
	def := workflow.Definition[*request, pgx.Tx]{
		Name:   "leave",
		Idles:  []workflow.State{"submitted"},
		Finals: []workflow.State{"approved"},
		Failed: "failed",
		Transitions: []workflow.Transition[*request, pgx.Tx]{
			{To: "submitted"},
			{From: "submitted", To: "approved", Commit: func(ctx context.Context, tx pgx.Tx, r *request) error {
				_, err := tx.Exec(ctx, "UPDATE balances SET days = days - $1 WHERE request_id = $2", r.Payload.Days, r.ID)

				return err
			}},
			{From: "submitted", To: "failed", When: workflow.Never[*request]},
		},
	}

	store, err := pgstore.NewStore(pool, def)
	if err != nil {
		panic(err)
	}
	approvals, err := workflow.New(def, store)
	if err != nil {
		panic(err)
	}
	driver, err := pgstore.NewDriver(pool, pgstore.DriverConfig{
		LeaseTTL: 30 * time.Second, PollInterval: time.Second, Backoff: 5 * time.Second, Batch: 10,
	})
	if err != nil {
		panic(err)
	}
	if err := pgstore.Register(driver, approvals); err != nil {
		panic(err)
	}
	go func() { _ = driver.Run(ctx) }()

	if _, err := approvals.Start(ctx, "leave-1", &request{ID: "leave-1", Payload: Leave{Days: 2}}); err != nil {
		panic(err)
	}
	if _, err := driver.Advance(ctx, "leave-1", "approved", nil); err != nil {
		panic(err)
	}
}
