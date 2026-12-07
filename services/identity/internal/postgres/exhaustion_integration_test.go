//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

func TestExhaustedLeaseCommitsWhenQueueHasNoNextJob(t *testing.T) {
	ctx := context.Background()
	store, _ := fixtureStore(t)
	id := uuid.NewString()
	if _, err := store.Pool.Exec(
		ctx,
		`INSERT INTO app.jobs(id,kind,aggregate_type,aggregate_id,dedupe_key,state,
        attempt_count,max_attempts,lease_token,lease_until)
        VALUES($1::uuid,'FIXTURE_EXHAUSTED','fixture',$1::uuid,$1::text,'RUNNING',1,1,$2,now()-interval '1 second')`,
		id,
		uuid.NewString(),
	); err != nil {
		t.Fatal(err)
	}
	next, err := store.Claim(ctx, []string{"FIXTURE_EXHAUSTED"}, "fixture")
	if err != nil || next != nil {
		t.Fatal("unexpected claim", next, err)
	}
	var state string
	if err = store.Pool.QueryRow(ctx, `SELECT state FROM app.jobs WHERE id=$1`, id).
		Scan(&state); err != nil ||
		state != "FAILED" {
		t.Fatal("exhaustion rolled back on empty queue", state, err)
	}
}
