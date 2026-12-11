//go:build integration

package postgres_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	administration "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/quota"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestMediaControlRestore(t *testing.T) {
	ctx := t.Context()
	f := mediaRestoreControlFixture(t)
	actor := mediaStatus(quotaOwnerA)
	archiveOwner := mediaStatus(mediaOwner(t, f.catalog, "shard-b"))
	f.account(t, actor.ID)
	f.account(t, archiveOwner.ID)
	archive := archiveRequest(&postgres.Store{Epoch: f.sql.Epoch}, archiveOwner, 256)
	archive.Kind = "IMPORT"
	previous, err := f.repository.ReserveArchive(ctx, archive, archiveOwner)
	if err != nil {
		t.Fatal("reserve archive", err)
	}

	var version int64
	if err := f.admins[0].QueryRow(ctx, "SELECT version FROM app.storage_policy WHERE singleton").Scan(&version); err != nil {
		t.Fatal(err)
	}
	first, second := policyCommand(version, 8192, false), policyCommand(version+1, 16384, false)
	reader := &quotaWorkflowIdentity{fixture: f, states: map[string]identity.AccountStatus{actor.ID: actor}}
	worker := quota.Coordinator{Repository: f.repository, Identity: reader}
	step := func(n int) {
		t.Helper()
		for range n {
			worked, err := worker.Once(ctx)
			if err != nil || !worked {
				t.Fatal("quota step", worked, err)
			}
		}
	}
	submit := func(input administration.Admission) administration.QuotaSubmission {
		t.Helper()
		out, err := f.repository.SubmitQuota(ctx, input)
		if err != nil {
			t.Fatal("submit quota", err)
		}
		return out
	}
	submit(first)
	step(4) // Prepare, both projections, then actor receipt and completion.
	completed := submit(first)
	if completed.Receipt == nil {
		t.Fatal("first command did not finish")
	}
	submit(second)
	step(2)
	oldLease, err := f.repository.ClaimQuota(ctx, uuid.NewString())
	if err != nil || oldLease == nil || oldLease.Admission.ID != second.ID || oldLease.Next != 1 {
		t.Fatal("pending projection and lease", oldLease, err)
	}

	f.router.Close()
	epoch := uuid.NewString()
	restoreMediaControl(t, f, epoch, archive.ID)
	_, oldRouter := mediaStrictRouter(t, f.sql)
	old, err := postgres.NewRoutedRepository(oldRouter)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.SubmitQuota(ctx, first); err == nil {
		t.Fatal("old routing epoch remained writable")
	}
	f.sql.Epoch = epoch
	f.catalog, f.router = mediaStrictRouter(t, f.sql)
	f.repository, err = postgres.NewRoutedRepository(f.router)
	if err != nil {
		t.Fatal(err)
	}
	worker.Repository = f.repository
	if got := submit(first); !reflect.DeepEqual(got, completed) {
		t.Fatal("replayed quota result changed", got)
	}
	_, receipt, err := f.repository.QuotaDeliveryFor(ctx, actor.ID, first.ID)
	if err != nil || !reflect.DeepEqual(receipt, *completed.Receipt) {
		t.Fatal("actor's stored result no longer readable", receipt, err)
	}
	lease, err := f.repository.ClaimQuota(ctx, uuid.NewString())
	if err != nil || lease == nil || lease.Admission.ID != second.ID || lease.Next != oldLease.Next {
		t.Fatal("restored queue failed to resume at the next projection", lease, err)
	}
	if err = f.repository.ReleaseQuota(ctx, lease.Token); err != nil {
		t.Fatal(err)
	}
	step(2)
	resumed := submit(second)
	if resumed.Receipt == nil {
		t.Fatal("pending command did not finish")
	}
	f.heads(t, version+2, 16384)

	archive.RecoveryEpoch, previous.RecoveryEpoch = epoch, epoch
	reservation, err := f.repository.ReserveArchive(ctx, archive, archiveOwner)
	if err != nil || reservation != previous {
		t.Fatal("archive admission replay changed reservation", reservation, err)
	}
	var total, grants int64
	if err := f.admins[0].QueryRow(ctx, `SELECT reserved_bytes,
    (SELECT count(*) FROM app.archive_global_reservations)
FROM app.archive_global_capacity WHERE singleton`).Scan(&total, &grants); err != nil || total != archive.Bytes || grants != 1 {
		t.Fatal("archive charged more than once", total, grants, err)
	}
}

func mediaRestoreControlFixture(t *testing.T) *quotaPolicyFixture {
	t.Helper()
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media")
	catalog, router := mediaStrictRouter(t, sql)
	repo, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	f := &quotaPolicyFixture{sql: sql, catalog: catalog, router: router, repository: repo, dsns: map[string]string{}}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		f.admins = append(f.admins, db)
		f.dsns[node.ID] = node.MigrationDSN
	}
	if err := postgres.InitializeArchiveCapacity(ctx, catalog, f.dsns, 4096); err != nil {
		t.Fatal(err)
	}
	for _, initialize := range []func(context.Context, *shards.Catalog, map[string]string) error{
		postgres.InitializeQuotaPolicy, postgres.InitializeQuotaCoordinator, postgres.InitializeRuntime,
	} {
		if err := initialize(ctx, catalog, f.dsns); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// Exercise the Media-specific step inside the real closed restore transaction.
// The generic prepare/release/enable receipts are covered by recovery's test.
func restoreMediaControl(t *testing.T, f *quotaPolicyFixture, epoch, archiveID string) {
	t.Helper()
	ctx := t.Context()
	fence := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	restoreID := uuid.NewString()
	journal := testkit.PrivacyManifest(t)
	layout := wire.ActivationLayout{
		SourceEpoch:  f.sql.Epoch,
		MediaControl: wire.MediaControlLayout{Shard: f.catalog.ControlShard(), MapVersion: f.catalog.Version()},
		Primaries:    map[string]wire.ActivationShard{},
	}
	for i, node := range f.sql.Nodes {
		first := i * 2048
		layout.Primaries["media/"+node.ID] = wire.ActivationShard{
			Owner: "media", Shard: node.ID, Buckets: []wire.BucketSpan{{First: first, Last: first + 2047, Generation: 1}},
		}
	}
	for _, node := range f.sql.Nodes {
		op, err := pgx.Connect(ctx, node.MigrationDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = op.Close(context.Background()) })
		if _, err := op.Exec(ctx, "SET ROLE mp_media_owner"); err != nil {
			t.Fatal(err)
		}
		db := pgx.Identifier{op.Config().Database}.Sanitize()
		if _, err := op.Exec(ctx, "REVOKE CONNECT ON DATABASE "+db+" FROM mp_media_runtime"); err != nil {
			t.Fatal(err)
		}
		closed, err := recovery.Change(ctx, op, fence, true)
		if err != nil {
			t.Fatal(err)
		}
		target := recovery.RestoreTarget{
			ID: restoreID, Epoch: epoch, Owner: "media", SourceDatabase: "original_media",
			TargetDatabase: op.Config().Database, DatabaseID: closed.DatabaseID, Snapshot: fence,
		}
		if err := recovery.PrepareRestore(ctx, op, target); err != nil {
			t.Fatal(err)
		}
		if err := recovery.StartReplay(ctx, op, target, journal); err != nil {
			t.Fatal(err)
		}
		if err := recovery.FinishReplay(ctx, op, target, journal); err != nil {
			t.Fatal(err)
		}

		rebind := func(layout *wire.ActivationLayout) error {
			return recovery.InRestoreTx(ctx, op, target, func(tx pgx.Tx) error {
				stamp, err := recovery.CurrentStamp(ctx, tx)
				if err != nil {
					return err
				}
				return postgres.RebindRestoreControl(ctx, tx, wire.ActivationPlan{Stamp: stamp, Layout: layout})
			})
		}
		wrong := layout
		wrong.MediaControl.MapVersion++
		if err := rebind(&wrong); err == nil {
			t.Fatal("accepted a different Media catalogue")
		}
		for range 2 {
			if err := rebind(&layout); err != nil {
				t.Fatalf("rebind %s: %v", node.ID, err)
			}
		}

		if err := recovery.InRestoreTx(ctx, op, target, func(tx pgx.Tx) error {
			// Import graph reconciliation updates the local workflow separately.
			if _, err := tx.Exec(ctx, "UPDATE app.archive_workflows SET recovery_epoch=$1 WHERE id=$2", epoch, archiveID); err != nil {
				return err
			}
			for _, query := range []string{
				"UPDATE runtime.bucket_routes SET recovery_epoch=$1",
				"UPDATE runtime.shard_identity SET recovery_epoch=$1 WHERE singleton",
				"UPDATE app.runtime_control SET recovery_epoch=$1,restore_required=false WHERE singleton",
			} {
				if _, err := tx.Exec(ctx, query, epoch); err != nil {
					return err
				}
			}
			_, err := tx.Exec(ctx, "GRANT CONNECT ON DATABASE "+db+" TO mp_media_runtime; "+
				"UPDATE runtime.recovery_barrier SET phase='RELEASED',released_at=now() WHERE singleton")
			return err
		}); err != nil {
			t.Fatal("enable fixture runtime", err)
		}
	}
}
