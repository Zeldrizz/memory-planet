//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/quota"
	"memoryplanet/platform/shards"
)

// A real SQL root occupies the only runtime connection. The operation must
// use its existing root deadline when capacity becomes available, not replay
// an earlier workflow stage or depend on a larger connection pool.
func quotaAdmissionAttempt[T any](t *testing.T, f *quotaPolicyFixture, owner string, hold time.Duration, execute func() (T, error)) (T, error) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	var once sync.Once
	unlock := func() { once.Do(func() { close(release) }) }
	go func() {
		done <- f.router.WithOwner(t.Context(), owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("could not occupy the real owner pool", err)
	case <-time.After(2 * time.Second):
		t.Fatal("owner pool pressure was not established")
	}
	timer := time.AfterFunc(hold, unlock)
	defer func() {
		timer.Stop()
		unlock()
		if heldErr := <-done; heldErr != nil {
			t.Error("owner pool holder failed", heldErr)
		}
	}()
	return execute()
}

func quotaAdmissionPressure[T any](t *testing.T, f *quotaPolicyFixture, owner string, execute func() (T, error)) T {
	t.Helper()
	value, err := quotaAdmissionAttempt(t, f, owner, 80*time.Millisecond, execute)
	if err != nil {
		t.Log("known_pre_sql_admission_rejection", shards.IsAdmissionRejected(err))
		t.Fatal("background root did not use its existing deadline after transient contention", err)
	}
	return value
}

func TestQuotaBackgroundAdmission(t *testing.T) {
	f := policyFixtureDatabase(t, "mp_media_quota_pressure")
	f.router.Close()
	f.catalog, f.router = mediaRouterWithLimit(t, f.sql, 1)
	var err error
	f.repository, err = postgres.NewRoutedRepository(f.router)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, owner := range []string{quotaOwnerA, quotaOwnerB} {
		f.account(t, owner)
	}
	if err := postgres.InitializeQuotaPolicy(ctx, f.catalog, f.dsns); err != nil {
		t.Fatal(err)
	}
	if err := postgres.InitializeQuotaCoordinator(ctx, f.catalog, f.dsns); err != nil {
		t.Fatal(err)
	}
	admission := overrideCommand(quotaOwnerB, quotaOwnerB, 1, 5000, false)
	if _, err := f.repository.SubmitQuota(ctx, admission); err != nil {
		t.Fatal(err)
	}
	work := quotaAdmissionPressure(t, f, quotaOwnerA, func() (*quota.Work, error) {
		return f.repository.ClaimQuota(ctx, uuid.NewString())
	})
	if work == nil || work.State != "QUEUED" {
		t.Fatal("claimed work missing")
	}
	next := func(expected string) *quota.Work {
		t.Helper()
		if err := f.repository.ReleaseQuota(ctx, work.Token); err != nil {
			t.Fatal(err)
		}
		next, err := f.repository.ClaimQuota(ctx, uuid.NewString())
		if err != nil || next == nil || next.State != expected {
			t.Fatal("unexpected quota workflow state", expected, next, err)
		}
		return next
	}
	quotaAdmissionPressure(t, f, quotaOwnerA, func() (struct{}, error) {
		return struct{}{}, f.repository.PrepareQuota(ctx, *work)
	})
	work = next("TARGET")
	retained := quotaAdmissionPressure(t, f, quotaOwnerB, func() (*wire.Receipt, error) {
		return f.repository.QuotaOverrideReceipt(ctx, *work)
	})
	if retained != nil {
		t.Fatal("unapplied override already has a receipt")
	}
	status := mediaStatus(quotaOwnerB)
	receipt := quotaAdmissionPressure(t, f, quotaOwnerB, func() (wire.Receipt, error) {
		return f.repository.ApplyQuotaOverride(ctx, *work, &status)
	})
	if !receipt.Valid() || receipt.ErrorCode != "" || receipt.LimitBytes == nil || *receipt.LimitBytes != 5000 {
		t.Fatal("target effect was not confirmed")
	}
	quotaAdmissionPressure(t, f, quotaOwnerA, func() (struct{}, error) {
		return struct{}{}, f.repository.RememberQuotaEffect(ctx, *work, receipt)
	})
	work = next("ACTOR")
	actor := quotaAdmissionPressure(t, f, quotaOwnerB, func() (wire.Receipt, error) {
		return f.repository.StoreActorQuotaReceipt(ctx, *work)
	})
	quotaAdmissionPressure(t, f, quotaOwnerA, func() (struct{}, error) {
		return struct{}{}, f.repository.CompleteQuota(ctx, *work, actor)
	})
	var version, commands, deliveries, completed int
	if err := f.admins[1].QueryRow(ctx, `SELECT
        (SELECT version FROM app.storage_accounts WHERE owner_id=$1),
        (SELECT count(*) FROM app.quota_commands WHERE id=$2),
        (SELECT count(*) FROM app.jobs WHERE owner_id=$1 AND aggregate_id=$2 AND kind='QUOTA_RECEIPT')`, quotaOwnerB, admission.ID).Scan(&version, &commands, &deliveries); err != nil || version != 2 || commands != 1 || deliveries != 1 {
		t.Fatal("quota effect or receipt was duplicated", version, commands, deliveries, err)
	}
	if err := f.admins[0].QueryRow(ctx, `SELECT count(*) FROM app.quota_workflows WHERE id=$1 AND state='COMPLETE'`, admission.ID).Scan(&completed); err != nil || completed != 1 {
		t.Fatal("control completion missing", completed, err)
	}
	projection := policyCommand(7, 8192, false)
	quotaAdmissionPressure(t, f, quotaOwnerB, func() (wire.Policy, error) {
		return f.repository.ProjectQuotaPolicy(ctx, "shard-b", projection)
	})
	quotaAdmissionPressure(t, f, quotaOwnerA, func() (wire.Policy, error) {
		return f.repository.ProjectQuotaPolicy(ctx, "shard-a", projection)
	})
	f.heads(t, 8, 8192)
	t.Run("persistent pressure preserves the original two-second root budget", func(t *testing.T) {
		parent, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		value, err := quotaAdmissionAttempt(t, f, quotaOwnerA, 2100*time.Millisecond, func() (*quota.Work, error) {
			return f.repository.ClaimQuota(parent, uuid.NewString())
		})
		if value != nil || !errors.Is(err, context.DeadlineExceeded) || parent.Err() != nil {
			t.Fatal("background admission exceeded its root deadline or ignored parent budget", value, err, parent.Err())
		}
		var idle bool
		if err := f.admins[0].QueryRow(ctx, `SELECT active_id IS NULL AND lease_token IS NULL FROM app.quota_coordinator_state WHERE singleton`).Scan(&idle); err != nil || !idle {
			t.Fatal("rejected admission created a workflow lease", idle, err)
		}
	})
	t.Run("SQL failures are not admission retries", func(t *testing.T) {
		queued := overrideCommand(quotaOwnerB, quotaOwnerB, 2, 6000, false)
		if _, err := f.repository.SubmitQuota(ctx, queued); err != nil {
			t.Fatal(err)
		}
		f.exec(t, 0, `CREATE SEQUENCE app.quota_pressure_attempts;
            CREATE FUNCTION app.fail_quota_pressure() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,app AS $$
            BEGIN
                PERFORM nextval('app.quota_pressure_attempts');
                RAISE EXCEPTION 'injected transaction failure' USING ERRCODE='40001';
            END $$;
            CREATE TRIGGER quota_pressure_failure BEFORE UPDATE ON app.quota_coordinator_state FOR EACH ROW EXECUTE FUNCTION app.fail_quota_pressure();`)
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if _, err := f.admins[0].Exec(cleanup, `DROP TRIGGER quota_pressure_failure ON app.quota_coordinator_state; DROP FUNCTION app.fail_quota_pressure(); DROP SEQUENCE app.quota_pressure_attempts`); err != nil {
				t.Error(err)
			}
		})
		value, err := f.repository.ClaimQuota(ctx, uuid.NewString())
		var sqlFailure *pgconn.PgError
		if value != nil || !errors.As(err, &sqlFailure) || sqlFailure.Code != "40001" {
			t.Fatal("SQL failure did not leave the background root", value, err)
		}
		var attempts int
		if err := f.admins[0].QueryRow(ctx, `SELECT last_value FROM app.quota_pressure_attempts`).Scan(&attempts); err != nil || attempts != 1 {
			t.Fatal("SQL transaction was replayed as admission contention", attempts, err)
		}
	})
	t.Log("Control, target, actor and projection SQL roots survived known admission pressure with one connection per primary; effects and delivery retained once")
}
