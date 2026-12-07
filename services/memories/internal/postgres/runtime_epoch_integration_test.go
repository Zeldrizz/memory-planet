//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func TestRuntimeEpochFencesWorkerHeartbeats(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	if err := store.InTx(ctx, func(pgx.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	stale := *store
	stale.Epoch = uuid.NewString()
	job := jobs.Job{ID: uuid.NewString(), LeaseToken: uuid.NewString(), Generation: 1}
	if ok, err := stale.Heartbeat(ctx, job); ok || fault.Code(err) != "dependency_unavailable" {
		t.Fatal("stale worker heartbeat passed runtime fence", ok, err)
	}
	if ok, err := store.Heartbeat(ctx, job); ok || err != nil {
		t.Fatal("current epoch rejected empty heartbeat", ok, err)
	}
}
