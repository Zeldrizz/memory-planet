//go:build integration

package recovery_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type activationDB struct {
	conn   *pgx.Conn
	target recovery.RestoreTarget
	db     testkit.OwnedDatabaseConfig
	shard  wire.ActivationShard
}

func TestActivationRequiresAllPhysicalPrimaries(t *testing.T) {
	ctx := t.Context()
	restoreID, targetEpoch, sourceEpoch := uuid.NewString(), uuid.NewString(), uuid.NewString()
	fence := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	primaries := make([]activationDB, 0, 6)
	var stamp wire.Stamp
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		count := 1
		if owner == "identity" {
			count = 2
		}
		for i := range count {
			primary := wire.ActivationShard{
				Owner: owner, Shard: fmt.Sprintf("%s-%02d", owner, i),
				Buckets: []wire.BucketSpan{{First: i * shards.BucketCount / count,
					Last: (i+1)*shards.BucketCount/count - 1, Generation: 3}},
			}
			db, local := stageActivationPrimary(t, primary, restoreID, sourceEpoch, targetEpoch, fence)
			if stamp.Valid() && local != stamp {
				t.Fatal("fixture shards use different privacy cuts")
			}
			stamp = local
			primaries = append(primaries, db)
		}
	}
	p := activationPlan(t, stamp)
	template := wire.ActivationProofs{Accounts: p.Accounts, Projection: p.Projection, Economy: p.Economy, Archives: p.Archives, Attachments: p.Attachments}
	p.Layout = &wire.ActivationLayout{SourceEpoch: sourceEpoch, ManifestSHA256: strings.Repeat("a", 64),
		Primaries: make(map[string]wire.ActivationShard, len(primaries))}
	p.Storage.ReplicaID = uuid.NewString()
	p.Layout.MediaControl = wire.MediaControlLayout{Shard: "media-00", MapVersion: 1}
	p.Layout.Successor = wire.ReplicationTarget{ID: uuid.NewString(), Epoch: stamp.Epoch,
		SourceBucket: p.Storage.TargetBucket, Bucket: "independent-new-backup"}
	p.Accounts, p.Projection, p.Economy, p.Archives, p.Attachments =
		wire.AccountProof{}, wire.ProjectionProof{}, wire.EconomyProof{}, wire.ArchiveGraph{}, wire.AttachmentGraph{}
	initial := p.Events.Checkpoints
	p.Events.Checkpoints = make(map[string]wire.EventCheckpoint, len(primaries))
	p.Events.Sharded = true
	for i := range primaries {
		db := &primaries[i]
		db.shard.Proofs = template
		db.shard.Proofs.Accounts.Count = int64(i)
		p.Layout.Primaries[db.shard.Key()] = db.shard
		p.Events.Checkpoints[db.shard.Key()] = initial[db.shard.Owner]
	}
	var err error
	if p.Broker.CheckpointsSHA256, err = p.Events.Digest(); err != nil {
		t.Fatal(err)
	}
	call := func(db activationDB, step string, plan wire.ActivationPlan, receipts map[string]wire.ActivationReceipt) (wire.ActivationReceipt, error) {
		return recovery.ActivateRestore(ctx, db.conn, db.target, wire.ActivationCommand{Action: step, Plan: plan, Receipts: receipts},
			func(ctx context.Context, tx pgx.Tx, local wire.ActivationPlan) error {
				if local.Accounts != db.shard.Proofs.Accounts {
					return fmt.Errorf("verified account data differs from this primary's proof")
				}
				current, err := recovery.CurrentStamp(ctx, tx)
				if err != nil || current != stamp {
					return fmt.Errorf("closed stamp changed: %v", err)
				}
				return nil
			})
	}
	first, second := primaries[0], primaries[1]
	if _, err = call(first, "prepare", activationPlan(t, stamp), nil); err == nil {
		t.Fatal("logical-owner plan accepted against sharded database")
	}
	patchRoute := func(generation int64) {
		t.Helper()
		err := recovery.InRestoreTx(ctx, second.conn, second.target, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "UPDATE runtime.bucket_routes SET generation=$2 WHERE bucket=$1",
				second.shard.Buckets[0].First, generation)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	patchRoute(4)
	if _, err = call(second, "prepare", p, nil); err == nil {
		t.Fatal("restored bucket generation drift accepted")
	}
	patchRoute(3)
	prepared := map[string]wire.ActivationReceipt{}
	for _, database := range primaries {
		r, err := call(database, "prepare", p, nil)
		if err != nil {
			t.Fatal(database.shard.Key(), err)
		}
		prepared[database.shard.Key()] = r
	}
	if prepared[first.shard.Key()].DatabaseID == prepared[second.shard.Key()].DatabaseID {
		t.Fatal("same owner yielded indistinguishable destination database IDs")
	}
	missing := prepared[second.shard.Key()]
	delete(prepared, second.shard.Key())
	if _, err = call(first, "release", p, prepared); err == nil {
		t.Fatal("release accepted without the second primary of the same owner")
	}
	prepared[second.shard.Key()] = missing
	released := map[string]wire.ActivationReceipt{}
	for _, database := range primaries {
		r, err := call(database, "release", p, prepared)
		if err != nil {
			t.Fatal(database.shard.Key(), err)
		}
		released[database.shard.Key()] = r
	}
	if conn, err := pgx.Connect(ctx, first.db.RuntimeDSN); err == nil {
		conn.Close(ctx)
		t.Fatal("release admitted application traffic")
	}
	missing = released[second.shard.Key()]
	delete(released, second.shard.Key())
	if _, err = call(first, "enable", p, released); err == nil {
		t.Fatal("enable accepted without all physical releases")
	}
	released[second.shard.Key()] = missing
	mixed := missing
	mixed.DatabaseID = released[first.shard.Key()].DatabaseID
	released[second.shard.Key()] = mixed
	if _, err = call(first, "enable", p, released); err == nil {
		t.Fatal("another primary's destination identity was accepted")
	}
	released[second.shard.Key()] = missing
	enabledReceipts := make(map[string]wire.ActivationReceipt, len(released))
	for key, receipt := range released {
		receipt.Stage = "ENABLED"
		enabledReceipts[key] = receipt
	}
	confirm := func(db activationDB) (wire.ActivationReceipt, error) {
		t.Helper()
		return recovery.ActivateRestore(ctx, db.conn, db.target, wire.ActivationCommand{
			Action: "confirm", Plan: p, Receipts: enabledReceipts,
		}, nil)
	}
	if _, err := confirm(first); err == nil {
		t.Fatal("confirmation accepted a released but disabled primary")
	}
	if conn, err := pgx.Connect(ctx, first.db.RuntimeDSN); err == nil {
		conn.Close(ctx)
		t.Fatal("confirmation changed the runtime grant")
	}
	for _, database := range primaries {
		enabled, err := call(database, "enable", p, released)
		if err != nil || enabled.Stage != "ENABLED" {
			t.Fatal(database.shard.Key(), enabled, err)
		}
		retry, err := call(database, "enable", p, released)
		if err != nil || retry != enabled {
			t.Fatal("lost ACK could not be recovered", database.shard.Key(), err)
		}
		checkActivatedRoute(t, database, sourceEpoch, targetEpoch)
		confirmed := enabled
		confirmed.DatabaseName = database.target.TargetDatabase
		if fresh, err := confirm(database); err != nil || fresh != confirmed {
			t.Fatal("confirmation differs from actual activation", database.shard.Key(), err)
		}
	}
	dbName := pgx.Identifier{first.target.TargetDatabase}.Sanitize()
	if _, err := first.conn.Exec(ctx, "REVOKE CONNECT ON DATABASE "+dbName+" FROM mp_identity_runtime"); err != nil {
		t.Fatal(err)
	}
	if _, err := confirm(first); err == nil {
		t.Fatal("confirmation accepted stale enable receipts after revocation")
	}
	if conn, err := pgx.Connect(ctx, first.db.RuntimeDSN); err == nil {
		conn.Close(ctx)
		t.Fatal("confirmation restored a revoked grant")
	}

}

func stageActivationPrimary(t *testing.T, primary wire.ActivationShard, restoreID, sourceEpoch, targetEpoch string, fence recovery.Fence) (activationDB, wire.Stamp) {
	t.Helper()
	ctx := t.Context()
	db := testkit.OwnedDatabase(t, primary.Owner)
	steps := []migrations.Migration{
		{Name: "000001_barrier.sql", SQL: recovery.Schema},
		{Name: "000002_restore.sql", SQL: recovery.RestoreSchema},
		{Name: "000003_activation.sql", SQL: recovery.ActivationSchema},
		{Name: "000004_shards.sql", SQL: shards.Schema},
		{Name: "000005_domain.sql", SQL: `CREATE TABLE app.runtime_control (
    singleton boolean PRIMARY KEY,restore_required boolean NOT NULL,recovery_epoch uuid,updated_at timestamptz);
CREATE TABLE app.privacy_replays(event_id uuid PRIMARY KEY,envelope_digest text);`},
	}
	if err := migrations.Apply(ctx, db.MigrationDSN, primary.Owner, steps); err != nil {
		t.Fatal(err)
	}
	before, err := pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close(ctx)
	role := func(name string) string { return pgx.Identifier{"mp_" + primary.Owner + "_" + name}.Sanitize() }
	if _, err = before.Exec(ctx, "SET ROLE "+role("owner")); err != nil {
		t.Fatal(err)
	}
	if _, err = before.Exec(ctx, "GRANT EXECUTE ON FUNCTION runtime.require_bucket(integer,text,text,bigint,uuid) TO "+role("runtime")); err != nil {
		t.Fatal(err)
	}
	if _, err = before.Exec(ctx, `INSERT INTO runtime.shard_identity(singleton,service,shard_id,recovery_epoch)
VALUES(true,$1,$2,$3)`, primary.Owner, primary.Shard, sourceEpoch); err != nil {
		t.Fatal(err)
	}
	span := primary.Buckets[0]
	if _, err = before.Exec(ctx, `INSERT INTO runtime.bucket_routes(bucket,shard_id,generation,recovery_epoch,state)
SELECT bucket,$1,$2,$3,'ACTIVE' FROM generate_series($4::integer,$5::integer) bucket`,
		primary.Shard, span.Generation, sourceEpoch, span.First, span.Last); err != nil {
		t.Fatal(err)
	}
	if _, err = before.Exec(ctx, "INSERT INTO app.runtime_control VALUES(true,true,$1,now())", targetEpoch); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestoreWithIdentity(t, db, primary.Owner, restoreID, targetEpoch, fence)
	journal := testkit.PrivacyManifest(t)
	if err = recovery.StartReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	if err = recovery.FinishReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	var stamp wire.Stamp
	if err = recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		var err error
		stamp, err = recovery.CurrentStamp(ctx, tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	primary.SourceDatabaseID = target.DatabaseID
	return activationDB{conn: conn, target: target, db: db, shard: primary}, stamp
}

func checkActivatedRoute(t *testing.T, database activationDB, old, current string) {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, database.db.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	span := database.shard.Buckets[0]
	require := func(epoch string) error {
		_, err := conn.Exec(ctx, `SELECT runtime.require_bucket($1,$2,$3,$4,$5)`,
			span.First, database.shard.Owner, database.shard.Shard, span.Generation, epoch)
		return err
	}
	if err = require(old); err == nil {
		t.Fatal("old routing epoch can write after activation")
	}
	if err = require(current); err != nil {
		t.Fatal("current routing epoch cannot use the restored primary", err)
	}
}
