//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type quotaPolicyFixture struct {
	sql        testkit.SQLShardFixture
	catalog    *shards.Catalog
	router     *shards.Router
	repository *postgres.RoutedRepository
	admins     []*pgx.Conn
	dsns       map[string]string
}

func policyCommand(expected, limit int64, reset bool) wire.Admission {
	in := quotaAdmission("", expected, limit, reset)
	in.Command.ActorID = quotaOwnerA
	raw, _ := json.Marshal(in.Command)
	hash := sha256.Sum256(raw)
	in.BindingHash = hash[:]
	return in
}

func policyFixture(t *testing.T) *quotaPolicyFixture {
	return policyFixtureDatabase(t, "mp_media_policy")
}
func policyFixtureDatabase(t *testing.T, database string) *quotaPolicyFixture {
	t.Helper()
	sql := testkit.SQLShards(t, database)
	catalog, router := mediaRouterWithLimit(t, sql, 4)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	f := &quotaPolicyFixture{sql: sql, catalog: catalog, router: router, repository: repository, dsns: map[string]string{}}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(t.Context(), node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(t.Context(), node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(t.Context(), node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		f.admins = append(f.admins, db)
		f.dsns[node.ID] = node.MigrationDSN
		if _, err := db.Exec(t.Context(), `UPDATE app.storage_policy SET version=7,default_limit_bytes=4096 WHERE singleton`); err != nil {
			t.Fatal(err)
		}
	}
	if err := shards.InitializeControl(t.Context(), catalog, f.dsns, func(ctx context.Context, tx pgx.Tx) error {
		var version int64
		return tx.QueryRow(ctx, `SELECT version FROM app.storage_policy WHERE singleton`).Scan(&version)
	}); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *quotaPolicyFixture) exec(t *testing.T, node int, query string, args ...any) {
	t.Helper()
	if _, err := f.admins[node].Exec(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}
func (f *quotaPolicyFixture) account(t *testing.T, owner string) {
	t.Helper()
	status := mediaStatus(owner)
	if err := f.repository.Provision(t.Context(), provisionMediaFixture(status, f.sql.Epoch), status); err != nil {
		t.Fatal(err)
	}
}
func (f *quotaPolicyFixture) snapshot(t *testing.T) [][]byte {
	t.Helper()
	out := [][]byte{}
	for _, db := range f.admins {
		var raw []byte
		if err := db.QueryRow(t.Context(), `SELECT coalesce(jsonb_agg(to_jsonb(account) ORDER BY owner_id),'[]') FROM app.storage_accounts AS account`).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		out = append(out, raw)
	}
	return out
}
func (f *quotaPolicyFixture) heads(t *testing.T, version, limit int64) {
	t.Helper()
	for _, db := range f.admins {
		var current wire.Policy
		if err := db.QueryRow(t.Context(), `SELECT version,default_limit_bytes FROM app.storage_policy WHERE singleton`).Scan(&current.Version, &current.DefaultLimitBytes); err != nil || current != (wire.Policy{Version: version, DefaultLimitBytes: limit}) {
			t.Fatal(current, err)
		}
	}
}
func (f *quotaPolicyFixture) project(t *testing.T, in wire.Admission) {
	t.Helper()
	for _, id := range []string{"shard-b", "shard-a"} {
		out, err := f.repository.ProjectQuotaPolicy(t.Context(), id, in)
		if err != nil || out != (wire.Policy{Version: in.Command.ExpectedVersion + 1, DefaultLimitBytes: in.Command.Change.LimitBytes}) {
			t.Fatal(out, err)
		}
	}
}
func waitPolicyLock(t *testing.T, db *pgx.Conn, user, fragment string) {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		if err := db.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=$1 AND wait_event_type='Lock' AND query LIKE '%'||$2||'%')`, user, fragment).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("expected actual metadata lock wait was not observed")
		case <-tick.C:
		}
	}
}

func TestRoutedMediaPolicy(t *testing.T) {
	f := policyFixture(t)
	ctx := t.Context()
	override := mediaOwner(t, f.catalog, "shard-b")
	tombstone := mediaOwner(t, f.catalog, "shard-b")
	for _, owner := range []string{quotaOwnerA, quotaOwnerB, override, tombstone} {
		f.account(t, owner)
	}
	legacy := quotaAdmission(override, 1, 8192, false)
	if _, err := (&postgres.Store{Pool: f.admins[1], Epoch: f.sql.Epoch}).ApplyQuota(ctx, legacy, ptrMediaStatus(override)); err != nil {
		t.Fatal(err)
	}
	prepared := preparation(&postgres.Store{Epoch: f.sql.Epoch}, mediaStatus(quotaOwnerB), 128)
	if _, err := f.repository.PrepareUpload(ctx, prepared, mediaStatus(quotaOwnerB)); err != nil {
		t.Fatal(err)
	}
	f.exec(t, 1, `UPDATE app.storage_accounts SET tombstoned=true,generation=2 WHERE owner_id=$1`, tombstone)
	before := f.snapshot(t)

	t.Run("archive_control_ready_does_not_skip_quota_genesis", func(t *testing.T) {
		out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", policyCommand(7, 5000, false))
		if fault.Code(err) != "dependency_unavailable" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		f.heads(t, 7, 4096)
	})
	t.Run("divergent_nonempty_baseline_is_not_reset", func(t *testing.T) {
		f.exec(t, 1, `UPDATE app.storage_policy SET version=8 WHERE singleton`)
		if err := postgres.InitializeQuotaPolicy(ctx, f.catalog, f.dsns); err == nil {
			t.Fatal("divergent baseline accepted")
		}
		for _, db := range f.admins {
			var n int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM app.quota_policy_genesis`).Scan(&n); err != nil || n != 0 {
				t.Fatal(n, err)
			}
		}
		f.exec(t, 1, `UPDATE app.storage_policy SET version=7 WHERE singleton`)
	})
	t.Run("lost_local_genesis_commit_is_resumed_without_account_updates", func(t *testing.T) {
		proxy := testkit.CutCommitACK(t, f.sql.Nodes[0].MigrationDSN, "INSERT INTO app.quota_policy_genesis")
		dsns := map[string]string{"shard-a": proxy.DSN, "shard-b": f.dsns["shard-b"]}
		proxy.Arm()
		if err := postgres.InitializeQuotaPolicy(ctx, f.catalog, dsns); err == nil {
			t.Fatal("unknown genesis COMMIT reported success")
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("backend genesis COMMIT was not observed")
		}
		var ready bool
		if err := f.admins[0].QueryRow(ctx, `SELECT ready FROM app.quota_policy_genesis WHERE singleton`).Scan(&ready); err != nil || ready {
			t.Fatal(ready, err)
		}
		var n int
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.quota_policy_genesis`).Scan(&n); err != nil || n != 0 {
			t.Fatal("uncommitted second genesis escaped", n, err)
		}
		if !equalPolicySnapshots(before, f.snapshot(t)) {
			t.Fatal("bootstrap rewrote existing quota accounts")
		}
	})
	t.Run("activation_waits_for_owner_roots_and_survives_lost_ready_ack", func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		ownerDone := make(chan error, 1)
		go func() {
			ownerDone <- f.router.WithOwner(ctx, quotaOwnerB, func(ctx context.Context, _ pgx.Tx, _ shards.Route) error {
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
		<-entered
		proxy := testkit.CutCommitACK(t, f.sql.Nodes[0].MigrationDSN, "UPDATE app.quota_policy_genesis SET ready=true")
		proxy.Arm()
		dsns := map[string]string{"shard-a": proxy.DSN, "shard-b": f.dsns["shard-b"]}
		done := make(chan error, 1)
		go func() { done <- postgres.InitializeQuotaPolicy(ctx, f.catalog, dsns) }()
		waitPolicyLock(t, f.admins[1], "mp_media_migration", "runtime.shard_identity")
		var ready bool
		if err := f.admins[0].QueryRow(ctx, `SELECT ready FROM app.quota_policy_genesis WHERE singleton`).Scan(&ready); err != nil || ready {
			t.Fatal("READY preceded old owner root", ready, err)
		}
		once.Do(func() { close(release) })
		if err := <-ownerDone; err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil {
			t.Fatal("lost activation acknowledgement returned success")
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("backend READY COMMIT was not observed")
		}
		for range 2 {
			if err := postgres.InitializeQuotaPolicy(ctx, f.catalog, f.dsns); err != nil {
				t.Fatal(err)
			}
		}
		if !equalPolicySnapshots(before, f.snapshot(t)) {
			t.Fatal("genesis reset quota/usage/version")
		}
	})
	var late string
	revisions := []wire.Admission{policyCommand(7, 5000, false), policyCommand(8, 6000, true), policyCommand(9, 7000, false), policyCommand(10, 8000, true)}
	t.Run("sequential_history_never_bulk_updates_accounts", func(t *testing.T) {
		for i := range f.admins {
			f.exec(t, i, `CREATE FUNCTION app.reject_policy_account_update() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'policy projection attempted account UPDATE';END;$$;
            CREATE TRIGGER reject_policy_account_update BEFORE UPDATE ON app.storage_accounts FOR EACH ROW EXECUTE FUNCTION app.reject_policy_account_update()`)
		}
		defer func() {
			for i := range f.admins {
				f.exec(t, i, `DROP TRIGGER reject_policy_account_update ON app.storage_accounts;DROP FUNCTION app.reject_policy_account_update()`)
			}
		}()
		for index, in := range revisions {
			f.project(t, in)
			if index == 0 {
				late = mediaOwner(t, f.catalog, "shard-b")
				f.account(t, late)
			}
		}
		var limit, version int64
		var applied *int64
		if err := f.admins[1].QueryRow(ctx, `SELECT limit_bytes,version,policy_applied_version FROM app.storage_accounts WHERE owner_id=$1`, override).Scan(&limit, &version, &applied); err != nil || limit != 8192 || version != 2 || applied != nil {
			t.Fatal(limit, version, applied, err)
		}
		if err := f.admins[1].QueryRow(ctx, `SELECT limit_bytes,version,policy_applied_version FROM app.storage_accounts WHERE owner_id=$1`, late).Scan(&limit, &version, &applied); err != nil || limit != 5000 || version != 1 || applied == nil || *applied != 8 {
			t.Fatal(limit, version, applied, err)
		}
	})
	freshOverride := mediaOwner(t, f.catalog, "shard-b")
	f.account(t, freshOverride)
	f.exec(t, 1, `UPDATE app.storage_accounts SET limit_bytes=12000,override_bytes=12000,version=version+1 WHERE owner_id=$1`, freshOverride)
	next := policyCommand(11, 9000, false)
	f.project(t, next)
	t.Run("lazy_accounts_preserve_usage_and_count_the_first_reset", func(t *testing.T) {
		out, err := f.repository.Quotas(ctx, []string{quotaOwnerB, override, late, tombstone, freshOverride})
		if err != nil || len(out) != 5 {
			t.Fatal(out, err)
		}
		for _, q := range out {
			switch q.OwnerID {
			case quotaOwnerB:
				if q.LimitBytes != 9000 || q.Version != 7 || q.ReservedBytes != 128 || !q.UsesDefault {
					t.Fatal(q)
				}
			case override:
				if q.LimitBytes != 9000 || q.Version != 6 || !q.UsesDefault {
					t.Fatal("earliest reset was not retained", q)
				}
			case late:
				if q.LimitBytes != 9000 || q.Version != 5 || !q.UsesDefault {
					t.Fatal("pre-creation policies were counted", q)
				}
			case tombstone:
				if q.LimitBytes != 4096 || q.Version != 1 {
					t.Fatal("tombstone changed", q)
				}
			case freshOverride:
				if q.LimitBytes != 12000 || q.Version != 2 || q.UsesDefault {
					t.Fatal("newer override lost", q)
				}
			}
		}
		// Historical receipts survive today's changed policy without reapplying.
		retained, err := (&postgres.Store{Pool: f.admins[1], Epoch: f.sql.Epoch}).ApplyQuota(ctx, legacy, ptrMediaStatus(override))
		if err != nil || retained.LimitBytes == nil || *retained.LimitBytes != 8192 {
			t.Fatal(retained, err)
		}
		if _, err := (&postgres.Store{Pool: f.admins[1], Epoch: f.sql.Epoch}).ApplyQuota(ctx, quotaAdmission(override, 6, 15000, false), ptrMediaStatus(override)); fault.Code(err) != "operation_not_allowed" {
			t.Fatal("legacy write remained active", err)
		}
	})
	t.Run("completed_replay_never_regresses_the_head_or_creates_new_effects", func(t *testing.T) {
		retained := revisions[0]
		retained.State = "SUCCEEDED"
		out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", retained)
		if err != nil || out != (wire.Policy{Version: 8, DefaultLimitBytes: 5000}) {
			t.Fatal(out, err)
		}
		changed := retained
		changed.Command.Change.LimitBytes++
		if out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", changed); fault.Code(err) != "state_conflict" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		terminal := policyCommand(12, 10000, false)
		terminal.State = "SUCCEEDED"
		if out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", terminal); fault.Code(err) != "state_conflict" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		f.heads(t, 12, 9000)
	})
	final := policyCommand(12, 10000, false)
	t.Run("failed_projection_commit_rolls_back_history_and_head", func(t *testing.T) {
		f.exec(t, 1, `CREATE FUNCTION app.reject_policy_commit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'policy commit rejected' USING ERRCODE='40001';END;$$;
            CREATE CONSTRAINT TRIGGER reject_policy_commit AFTER INSERT ON app.quota_policy_revisions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_policy_commit()`)
		out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", final)
		f.exec(t, 1, `DROP TRIGGER reject_policy_commit ON app.quota_policy_revisions;DROP FUNCTION app.reject_policy_commit()`)
		if fault.Code(err) != "dependency_unavailable" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		f.heads(t, 12, 9000)
	})
	t.Run("real_lost_projection_ack_is_resolved_from_immutable_history", func(t *testing.T) {
		proxy := testkit.CutCommitACK(t, f.sql.Nodes[1].RuntimeDSN, "SELECT app.apply_quota_policy_projection")
		source := f.sql
		source.Nodes = slices.Clone(f.sql.Nodes)
		source.Nodes[1].RuntimeDSN = proxy.DSN
		_, router := mediaRouter(t, source)
		candidate, err := postgres.NewRoutedRepository(router)
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		out, err := candidate.ProjectQuotaPolicy(ctx, "shard-b", final)
		if fault.Code(err) != "dependency_unavailable" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("real projection COMMIT was not observed")
		}
		_, freshRouter := mediaRouter(t, f.sql)
		fresh, err := postgres.NewRoutedRepository(freshRouter)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			out, err := fresh.ProjectQuotaPolicy(ctx, "shard-b", final)
			if err != nil || out != (wire.Policy{Version: 13, DefaultLimitBytes: 10000}) {
				t.Fatal(out, err)
			}
		}
		if _, err := f.repository.ProjectQuotaPolicy(ctx, "shard-a", final); err != nil {
			t.Fatal(err)
		}
		f.heads(t, 13, 10000)
	})
	t.Run("new_uploads_use_projected_limits_without_losing_retained_reservations", func(t *testing.T) {
		status := mediaStatus(quotaOwnerB)
		oversized := preparation(&postgres.Store{Epoch: f.sql.Epoch}, status, 10001)
		if out, err := f.repository.PrepareUpload(ctx, oversized, status); fault.Code(err) != "quota_exceeded" || out.Fence.UploadID != "" {
			t.Fatal(out, err)
		}
		small := preparation(&postgres.Store{Epoch: f.sql.Epoch}, status, 64)
		for range 2 {
			if _, err := f.repository.PrepareUpload(ctx, small, status); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := f.repository.Quotas(ctx, []string{quotaOwnerB})
		if err != nil || len(rows) != 1 || rows[0].LimitBytes != 10000 || rows[0].ReservedBytes != 192 || rows[0].Version != 9 {
			t.Fatal(rows, err)
		}
	})
	t.Run("changed_local_placement_and_policy_gaps_fail_closed", func(t *testing.T) {
		digest := f.catalog.ControlCommitment()
		f.exec(t, 1, `UPDATE runtime.control_placement SET catalogue_hash=decode(repeat('00',32),'hex') WHERE singleton`)
		defer f.exec(t, 1, `UPDATE runtime.control_placement SET catalogue_hash=$1 WHERE singleton`, digest[:])
		if out, err := f.repository.Quotas(ctx, []string{quotaOwnerA, quotaOwnerB}); fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("wrong policy placement leaked rows", out, err)
		}
		if out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", policyCommand(13, 11000, false)); fault.Code(err) != "dependency_unavailable" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		f.heads(t, 13, 10000)
	})
	t.Run("missing_revisions_and_changed_bindings_are_not_filled_by_guessing", func(t *testing.T) {
		if out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", policyCommand(14, 12000, false)); fault.Code(err) != "state_conflict" || out != (wire.Policy{}) {
			t.Fatal("policy revision skipped", out, err)
		}
		changed := revisions[0]
		changed.BindingHash = make([]byte, 32)
		if out, err := f.repository.ProjectQuotaPolicy(ctx, "shard-b", changed); fault.Code(err) != "state_conflict" || out != (wire.Policy{}) {
			t.Fatal("changed binding reused history", out, err)
		}
		if out, err := f.repository.ProjectQuotaPolicy(ctx, "unknown-primary", policyCommand(13, 11000, false)); fault.Code(err) != "invalid_request" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
		f.heads(t, 13, 10000)
	})
	exhausted := mediaOwner(t, f.catalog, "shard-b")
	f.account(t, exhausted)
	f.exec(t, 1, `UPDATE app.storage_accounts SET version=9223372036854775807 WHERE owner_id=$1`, exhausted)
	concurrent := policyCommand(13, 11000, false)
	t.Run("competing_shared_pins_cannot_deadlock_projection_upgrade", func(t *testing.T) {
		first, err := pgx.Connect(ctx, f.sql.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer first.Close(context.Background())
		second, err := pgx.Connect(ctx, f.sql.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer second.Close(context.Background())
		begin := func(conn *pgx.Conn) pgx.Tx {
			t.Helper()
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),runtime.require_shard('media','shard-b',$1::uuid)`, f.sql.Epoch); err != nil {
				t.Fatal(err)
			}
			return tx
		}
		one, two := begin(first), begin(second)
		defer one.Rollback(context.Background())
		defer two.Rollback(context.Background())
		statement := `SELECT app.apply_quota_policy_projection($1,$2,$3,$4,$5,$6)`
		args := []any{int64(14), concurrent.ID, concurrent.BindingHash, int64(11000), false, true}
		done := make(chan error, 1)
		go func() { _, err := one.Exec(ctx, statement, args...); done <- err }()
		waitPolicyLock(t, f.admins[1], "mp_media_runtime", "apply_quota_policy_projection")
		bounded, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, err = two.Exec(bounded, statement, args...)
		var databaseError *pgconn.PgError
		if !errors.As(err, &databaseError) || databaseError.Code != "55000" {
			t.Fatal("competing projector waited instead of leaving", err)
		}
		if err := two.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-bounded.Done():
			t.Fatal("winner's upgrade was not released")
		}
		if err := one.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := f.repository.ProjectQuotaPolicy(ctx, "shard-a", concurrent); err != nil {
			t.Fatal(err)
		}
		f.heads(t, 14, 11000)
	})
	t.Run("account_version_overflow_and_future_markers_rollback_the_batch", func(t *testing.T) {
		if out, err := f.repository.Quotas(ctx, []string{quotaOwnerB, exhausted}); fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("overflow exposed a partial batch", out, err)
		}
		var version int64
		var applied *int64
		if err := f.admins[1].QueryRow(ctx, `SELECT version,policy_applied_version FROM app.storage_accounts WHERE owner_id=$1`, exhausted).Scan(&version, &applied); err != nil || version != 9223372036854775807 || applied == nil || *applied != 13 {
			t.Fatal(version, applied, err)
		}
		f.exec(t, 1, `UPDATE app.storage_accounts SET version=1,policy_applied_version=15 WHERE owner_id=$1`, exhausted)
		if out, err := f.repository.Quotas(ctx, []string{exhausted}); fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("future account marker accepted", out, err)
		}
		f.exec(t, 1, `UPDATE app.storage_accounts SET policy_applied_version=13 WHERE owner_id=$1`, exhausted)
		rows, err := f.repository.Quotas(ctx, []string{quotaOwnerB, exhausted})
		if err != nil || len(rows) != 2 {
			t.Fatal(rows, err)
		}
		for _, q := range rows {
			if q.LimitBytes != 11000 {
				t.Fatal(q)
			}
			if q.OwnerID == quotaOwnerB && (q.ReservedBytes != 192 || q.Version != 10) {
				t.Fatal(q)
			}
			if q.OwnerID == exhausted && q.Version != 2 {
				t.Fatal(q)
			}
		}
	})
	t.Run("policy_read_pins_its_control_declaration_until_commit", func(t *testing.T) {
		reader, err := pgx.Connect(ctx, f.sql.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close(context.Background())
		tx, err := reader.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),runtime.require_shard('media','shard-b',$1::uuid)`, f.sql.Epoch); err != nil {
			t.Fatal(err)
		}
		var limit, version, seed int64
		if err := tx.QueryRow(ctx, `SELECT * FROM app.current_quota_policy()`).Scan(&limit, &version, &seed); err != nil || limit != 11000 || version != 14 || seed != 7 {
			t.Fatal(limit, version, seed, err)
		}
		operator, err := pgx.Connect(ctx, f.sql.Nodes[1].AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer operator.Close(context.Background())
		if _, err := operator.Exec(ctx, `SET lock_timeout='100ms'`); err != nil {
			t.Fatal(err)
		}
		statement := `UPDATE runtime.control_placement SET map_version=map_version WHERE singleton`
		_, err = operator.Exec(ctx, statement)
		var databaseError *pgconn.PgError
		if !errors.As(err, &databaseError) || databaseError.Code != "55P03" {
			t.Fatal("control declaration was not pinned by the policy read", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := operator.Exec(ctx, statement); err != nil {
			t.Fatal("declaration remained locked after quota COMMIT", err)
		}
	})
	t.Run("runtime_cannot_rewrite_policy_or_its_history", func(t *testing.T) {
		conn, err := pgx.Connect(ctx, f.sql.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(context.Background())
		for _, query := range []string{`UPDATE app.storage_policy SET default_limit_bytes=99999`, `DELETE FROM app.quota_policy_genesis`, `UPDATE app.quota_policy_revisions SET binding_hash=decode(repeat('00',32),'hex')`, `DELETE FROM app.quota_policy_revisions`} {
			if _, err := conn.Exec(ctx, query); err == nil {
				t.Fatal("runtime rewrote policy lineage")
			}
		}
		for range 2 {
			if err := postgres.InitializeQuotaPolicy(ctx, f.catalog, f.dsns); err != nil {
				t.Fatal("bootstrap reset active history", err)
			}
		}
		f.heads(t, 14, 11000)
	})
	t.Log("Nonempty policy genesis, actual lost COMMIT acknowledgements, metadata quiescence, immutable sequential revisions and lazy quota/usage versions tested on two TLS primaries; global command fanout/receipts and full Media runtime remain separate")
}
func ptrMediaStatus(owner string) *identity.AccountStatus {
	status := mediaStatus(owner)
	return &status
}

func equalPolicySnapshots(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func TestMediaPolicyWithUnavailableControl(t *testing.T) {
	sql := testkit.SQLShards(t, "mp_media_policy")
	_, router := mediaRouter(t, sql)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	out, err := repository.Quotas(t.Context(), []string{quotaOwnerB})
	if err != nil || len(out) != 1 || out[0].LimitBytes != 11000 || out[0].ReservedBytes != 192 {
		t.Fatal("local policy read depended on control", out, err)
	}
	receipt, err := repository.ProjectQuotaPolicy(t.Context(), "shard-b", policyCommand(14, 12000, false))
	if fault.Code(err) != "dependency_unavailable" || receipt != (wire.Policy{}) {
		t.Fatal("projection bypassed control authority", receipt, err)
	}
	out, err = repository.Quotas(t.Context(), []string{quotaOwnerB})
	if err != nil || len(out) != 1 || out[0].LimitBytes != 11000 {
		t.Fatal("failed projection changed owner limit", out, err)
	}
}
