package sqlitestore_test

import (
	"context"
	"database/sql"
	"time"

	"github.com/tung-dnt/leanflow/sqlitestore"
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
	db, err := sqlitestore.Open("app.db")
	if err != nil {
		panic(err)
	}

	type request = sqlitestore.Instance[Leave]
	def := workflow.Definition[*request, *sql.Tx]{
		Name:   "leave",
		Idles:  []workflow.State{"submitted"},
		Finals: []workflow.State{"approved"},
		Failed: "failed",
		Transitions: []workflow.Transition[*request, *sql.Tx]{
			{To: "submitted"},
			{From: "submitted", To: "approved", Commit: func(ctx context.Context, tx *sql.Tx, r *request) error {
				_, err := tx.ExecContext(ctx, "UPDATE balances SET days = days - ? WHERE request_id = ?", r.Payload.Days, r.ID)

				return err
			}},
			{From: "submitted", To: "failed", When: workflow.Never[*request]},
		},
	}

	store, err := sqlitestore.NewStore(db, def)
	if err != nil {
		panic(err)
	}
	approvals, err := workflow.New(def, store)
	if err != nil {
		panic(err)
	}
	driver, err := sqlitestore.NewDriver(db, sqlitestore.DriverConfig{
		LeaseTTL: 30 * time.Second, PollInterval: time.Second, Backoff: 5 * time.Second, Batch: 10,
	})
	if err != nil {
		panic(err)
	}
	if err := sqlitestore.Register(driver, approvals); err != nil {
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
