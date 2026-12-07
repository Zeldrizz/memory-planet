//go:build integration

package postgres_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/recovery"
)

func TestIdentityRejectsStaleRuntimeForHTTPAndWorkerClaims(t *testing.T) {
	ctx := context.Background()
	store, operator := fixtureStore(t)
	if err := store.InTx(ctx, func(pgx.Tx) error { return nil }); err != nil {
		t.Fatal("initial epoch adoption", err)
	}
	stale := *store
	stale.Epoch = uuid.NewString()
	called := false
	if err := stale.InTx(
		ctx,
		func(pgx.Tx) error { called = true; return nil },
	); fault.Code(err) != "dependency_unavailable" ||
		called {
		t.Fatal("stale transaction entered", err)
	}
	if _, err := stale.ClaimProvisioning(ctx); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("stale provisioning claim", err)
	}
	job := jobs.Job{ID: uuid.NewString(), LeaseToken: uuid.NewString(), Generation: 1}
	if _, err := stale.Heartbeat(ctx, job); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("stale lease heartbeat", err)
	}
	if err := stale.RevokeSession(
		ctx,
		uuid.NewString(),
		uuid.NewString(),
	); fault.Code(
		err,
	) != "dependency_unavailable" {
		t.Fatal("stale session mutation", err)
	}
	serve := func(epoch, path string) int {
		t.Helper()
		handler := recovery.ProtectEpoch(
			store.Pool,
			epoch,
			http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) },
			),
		)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		return response.Code
	}
	if serve(store.Epoch, "/internal/v1/accounts") != 204 ||
		serve(stale.Epoch, "/internal/v1/accounts") != 503 {
		t.Fatal("read boundary ignored configured epoch")
	}
	if serve(stale.Epoch, "/health/live") != 204 {
		t.Fatal("epoch blocked independent liveness")
	}
	if _, err := operator.Exec(ctx, `UPDATE app.runtime_control SET restore_required=true`); err != nil {
		t.Fatal(err)
	}
	if serve(store.Epoch, "/internal/v1/accounts") != 503 {
		t.Fatal("closed restore served reads")
	}
	if _, err := store.ClaimProvisioning(ctx); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("closed restore provisioned account", err)
	}
}
