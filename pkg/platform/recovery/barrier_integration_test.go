//go:build integration

package recovery_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"memoryplanet/platform/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestFenceDrainsWritersPersistsAndRejectsStaleRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db := testkit.OwnedDatabase(t, "identity")
	steps := []migrations.Migration{
		{Name: "000001_recovery.sql", SQL: recovery.Schema},
		{Name: "000002_domain.sql", SQL: `CREATE TABLE app.records(id int PRIMARY KEY);
            CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY, restore_required boolean NOT NULL);
            INSERT INTO app.runtime_control VALUES(true,false);`},
	}
	if err := migrations.Apply(ctx, db.MigrationDSN, "identity", steps); err != nil {
		t.Fatal(err)
	}
	operator, err := pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal("operator connection")
	}
	defer operator.Close(context.Background())
	if _, err = operator.Exec(ctx, "SET ROLE mp_identity_owner"); err != nil {
		t.Fatal(err)
	}
	runtime, err := pgx.Connect(ctx, db.RuntimeDSN)
	if err != nil {
		t.Fatal("runtime connection")
	}
	defer runtime.Close(context.Background())
	tx, err := runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "INSERT INTO app.records VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	fence := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err = recovery.Change(short, operator, fence, true)
	stop()
	if err == nil {
		t.Fatal("freeze acknowledged an uncommitted writer")
	}
	// pgx closes a connection if context cancellation interrupts its protocol.
	operator.Close(context.Background())
	operator, err = pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer operator.Close(context.Background())
	if _, err = operator.Exec(ctx, "SET ROLE mp_identity_owner"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	frozen, err := recovery.Change(ctx, operator, fence, true)
	if err != nil || frozen.Phase != "FROZEN" {
		t.Fatal(frozen, err)
	}
	again, err := recovery.Change(ctx, operator, fence, true)
	if err != nil || again.AcceptedAt == nil || !again.AcceptedAt.Equal(*frozen.AcceptedAt) {
		t.Fatal("lost-ACK retry changed fence", again, err)
	}
	for _, query := range []string{
		"INSERT INTO app.records VALUES(2)", "UPDATE app.records SET id=3 WHERE id=99",
		"DELETE FROM app.records WHERE id=99", "TRUNCATE app.records",
	} {
		_, err = runtime.Exec(ctx, query)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || (pg.Code != "55000" && pg.Code != "42501") {
			t.Fatal("write escaped", query, err)
		}
	}
	if _, err = recovery.Change(ctx, runtime, fence, false); err == nil {
		t.Fatal("runtime opened operator fence")
	}
	if _, err = runtime.Exec(ctx, "SELECT runtime.install_recovery_guards()"); err == nil {
		t.Fatal("runtime can change trigger coverage")
	}
	if _, err = runtime.Exec(
		ctx,
		"ALTER TABLE app.records DISABLE TRIGGER recovery_write_guard",
	); err == nil {
		t.Fatal("runtime disabled guard")
	}
	if err = recovery.Ready(ctx, runtime); !errors.Is(err, recovery.ErrClosed) {
		t.Fatal(err)
	}
	// A fresh process/connection observes the same durable fence, no TTL release.
	fresh, err := pgx.Connect(ctx, db.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := recovery.Read(ctx, fresh)
	fresh.Close(ctx)
	if err != nil || observed.Phase != "FROZEN" || observed.DatabaseID != frozen.DatabaseID {
		t.Fatal(observed, err)
	}
	stale := fence
	stale.SetID = uuid.NewString()
	if _, err = recovery.Change(ctx, operator, stale, false); !errors.Is(err, recovery.ErrFence) {
		t.Fatal(err)
	}
	if _, err = recovery.Change(ctx, operator, fence, false); err != nil {
		t.Fatal(err)
	}
	if _, err = recovery.Change(ctx, operator, fence, false); err != nil {
		t.Fatal("release retry", err)
	}
	if _, err = recovery.Change(ctx, operator, fence, true); !errors.Is(err, recovery.ErrFence) {
		t.Fatal("stale freeze", err)
	}
	if _, err = runtime.Exec(ctx, "INSERT INTO app.records VALUES(2)"); err != nil {
		t.Fatal(err)
	}
	next := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	if _, err = recovery.Change(ctx, operator, next, true); err != nil {
		t.Fatal(err)
	}
	if _, err = recovery.Change(ctx, operator, fence, false); !errors.Is(err, recovery.ErrFence) {
		t.Fatal("old release opened new fence", err)
	}
	if _, err = recovery.Change(ctx, operator, next, false); err != nil {
		t.Fatal(err)
	}
	if _, err = runtime.Exec(ctx, "UPDATE app.runtime_control SET restore_required=true"); err != nil {
		t.Fatal(err)
	}
	handler := recovery.Protect(
		runtime,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }),
	)
	for _, path := range []string{"/internal/v1/auth/session", "/health/ready"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 503 {
			t.Fatal("unverified restore served request", path, w.Code)
		}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/health/live", nil))
	if w.Code != 204 {
		t.Fatal("restore changed liveness")
	}
}
