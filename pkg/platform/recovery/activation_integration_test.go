//go:build integration

package recovery_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	event "memoryplanet/contracts/events"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestActivationRequiresAllOwnersAndKeepsPartialReleaseDisconnected(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "identity")
	steps := []migrations.Migration{
		{Name: "000001_barrier.sql", SQL: recovery.Schema},
		{Name: "000002_restore.sql", SQL: recovery.RestoreSchema},
		{Name: "000003_activation.sql", SQL: recovery.ActivationSchema},
		{
			Name: "000004_domain.sql",
			SQL: `CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY,restore_required boolean NOT NULL,recovery_epoch uuid,updated_at timestamptz);
 INSERT INTO app.runtime_control VALUES(true,true,gen_random_uuid(),now());
 CREATE TABLE app.privacy_replays(event_id uuid PRIMARY KEY,envelope_digest text);`,
		},
	}
	if err := migrations.Apply(ctx, db.MigrationDSN, "identity", steps); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "identity")
	manifest := testkit.PrivacyManifest(t)
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	var stamp wire.Stamp
	if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		var err error
		stamp, err = recovery.CurrentStamp(ctx, tx)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.runtime_control SET recovery_epoch=$1`, stamp.Epoch)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	p := activationPlan(t, stamp)
	valid := true
	checks := 0
	verify := func(ctx context.Context, tx pgx.Tx, p wire.ActivationPlan) error {
		checks++
		if !valid {
			return errors.New("domain state changed")
		}
		current, err := recovery.CurrentStamp(ctx, tx)
		if err != nil {
			return err
		}
		if current != p.Stamp {
			return errors.New("stamp changed")
		}
		var closed bool
		if err = tx.QueryRow(ctx, `SELECT restore_required FROM app.runtime_control WHERE singleton`).
			Scan(&closed); err != nil {
			return err
		}
		if !closed {
			return errors.New("runtime opened too early")
		}
		return nil
	}
	call := func(q wire.ActivationCommand) (wire.ActivationReceipt, error) {
		return recovery.ActivateRestore(ctx, conn, target, q, verify)
	}
	prepare := wire.ActivationCommand{Action: "prepare", Plan: p}
	legacy := prepare
	legacy.Plan.Broker.Consumers = wire.BrokerConsumerSet{}
	if _, err := call(legacy); err == nil || checks != 0 {
		t.Fatal("legacy broker proof reached activation verifier", err, checks)
	}
	if runtime, err := pgx.Connect(ctx, db.RuntimeDSN); err == nil {
		runtime.Close(ctx)
		t.Fatal("incomplete topology admitted runtime")
	}
	first, err := call(prepare)
	if err != nil {
		t.Fatal("prepare", err)
	}
	if again, err := call(prepare); err != nil || again != first {
		t.Fatal("prepare repeat", err)
	}
	valid = false
	if _, err = call(prepare); err == nil {
		t.Fatal("previous success bypassed current verification")
	}
	valid = true
	receipts := map[string]wire.ActivationReceipt{}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		r := first
		r.Owner = owner
		r.DatabaseID = uuid.NewString()
		receipts[owner] = r
	}
	receipts["identity"] = first
	release := wire.ActivationCommand{Action: "release", Plan: p, Receipts: receipts}
	delete(receipts, "archives")
	if _, err = call(release); err == nil {
		t.Fatal("missing owner accepted")
	}
	r := first
	r.Owner = "archives"
	r.DatabaseID = uuid.NewString()
	receipts["archives"] = r
	released, err := call(release)
	if err != nil || released.Stage != "RELEASED" {
		t.Fatal("release", err)
	}
	if again, err := call(release); err != nil || again != released {
		t.Fatal("lost release ACK", err)
	}
	if runtime, err := pgx.Connect(ctx, db.RuntimeDSN); err == nil {
		runtime.Close(ctx)
		t.Fatal("partial release admitted runtime")
	}
	if _, err := call(wire.ActivationCommand{Action: "enable", Plan: p, Receipts: receipts}); err == nil {
		t.Fatal("prepare votes used for enable")
	}
	for owner, r := range receipts {
		r.Stage = "RELEASED"
		receipts[owner] = r
	}
	enable := wire.ActivationCommand{Action: "enable", Plan: p, Receipts: receipts}
	valid = false
	if _, err := call(enable); err == nil {
		t.Fatal("enable ignored late data change")
	}
	valid = true
	enabled, err := call(enable)
	if err != nil || enabled.Stage != "ENABLED" {
		t.Fatal("enable", err)
	}
	before := checks
	if again, err := call(enable); err != nil || again != enabled {
		t.Fatal("lost enable ACK", err)
	}
	if checks != before {
		t.Fatal("post-open repeat reran mutable reconciliation")
	}
	runtime, err := pgx.Connect(ctx, db.RuntimeDSN)
	if err != nil {
		t.Fatal("verified runtime cannot connect", err)
	}
	defer runtime.Close(ctx)
	var closed bool
	if err = runtime.QueryRow(ctx, `SELECT restore_required FROM app.runtime_control`).
		Scan(&closed); err != nil ||
		closed {
		t.Fatal("runtime gate", err)
	}
	changed := enable
	changed.Plan.Broker.StreamCreatedAt = changed.Plan.Broker.StreamCreatedAt.Add(time.Second)
	if _, err = call(changed); err == nil {
		t.Fatal("changed enabled plan accepted")
	}
	// Reproduce a previously ENABLED database with a historical, single-
	// consumer plan. Retrying it reads its retained receipt; it cannot start
	// a new activation or rerun mutable domain verification.
	legacyEnabled := enable
	legacyEnabled.Plan.Broker.Consumers = wire.BrokerConsumerSet{}
	legacyDigest, err := legacyEnabled.Plan.Digest()
	if err != nil {
		t.Fatal(err)
	}
	legacyEnabled.Receipts = map[string]wire.ActivationReceipt{}
	for owner, r := range enable.Receipts {
		r.PlanSHA256 = legacyDigest
		legacyEnabled.Receipts[owner] = r
	}
	legacyPrepared := first
	legacyPrepared.PlanSHA256 = legacyDigest
	if _, err := conn.Exec(ctx, `UPDATE runtime.restore_activation SET plan_sha256=$2,prepared=$3,enable_receipts=$4 WHERE restore_id=$1`, target.ID, legacyDigest, legacyPrepared, legacyEnabled.Receipts); err != nil {
		t.Fatal(err)
	}
	beforeLegacy := checks
	retained, err := call(legacyEnabled)
	if err != nil || retained.Stage != "ENABLED" || retained.PlanSHA256 != legacyDigest || checks != beforeLegacy {
		t.Fatal("finished historical activation was not idempotent", retained, err)
	}
	currentDigest, err := enable.Plan.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE runtime.restore_activation SET plan_sha256=$2,prepared=$3,enable_receipts=$4 WHERE restore_id=$1`, target.ID, currentDigest, first, enable.Receipts); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, `UPDATE runtime.recovery_barrier SET phase='FROZEN'`); err != nil {
		t.Fatal(err)
	}
	if _, err = call(enable); err == nil {
		t.Fatal("stale enable opened a later backup freeze")
	}
}

func activationPlan(t *testing.T, stamp wire.Stamp) wire.ActivationPlan {
	t.Helper()
	a, _ := wire.NewAccountBuilder(stamp)
	b, _ := wire.NewAttachmentGraph(stamp)
	e, _ := wire.NewEconomyBuilder(stamp)
	p, _ := wire.NewProjectionBuilder(stamp)
	out := wire.ActivationPlan{
		Stamp:       stamp,
		Accounts:    a.Seal(),
		Attachments: b.Seal(),
		Economy:     e.Seal(),
		Projection:  p.Seal(),
		Events:      wire.BrokerPlan{Stamp: stamp, Checkpoints: map[string]wire.EventCheckpoint{}},
	}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		out.Events.Checkpoints[owner] = wire.EventCheckpoint{
			Algorithm:    "sha256-lines-v1",
			OutboxSHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			InboxSHA256:  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		}
	}
	digest, err := out.Events.Digest()
	if err != nil {
		t.Fatal(err)
	}
	out.Storage = wire.StorageTarget{
		RestoreID:    stamp.RestoreID,
		SourceBucket: "source",
		TargetBucket: "target",
	}
	out.Archives = wire.ArchiveGraph{Stamp: stamp, SHA256: out.Economy.SHA256}
	out.Broker = wire.BrokerReceipt{
		Stamp:             stamp,
		CheckpointsSHA256: digest,
		Stream:            "MP_DOMAIN_" + strings.ReplaceAll(stamp.Epoch, "-", "_"),
		Consumer:          event.DiscoveryConsumerName,
		StreamCreatedAt:   time.Now().UTC(),
		ConsumerCreatedAt: time.Now().UTC(),
	}
	for _, subscription := range event.ApplicationSubscriptions() {
		c := wire.BrokerConsumer{Name: subscription.Name, Subject: subscription.Subject(stamp.Epoch), CreatedAt: out.Broker.ConsumerCreatedAt}
		switch subscription.Owner {
		case "discovery":
			out.Broker.Consumers.Discovery = c
		case "memories":
			out.Broker.Consumers.Memories = c
		case "media":
			out.Broker.Consumers.Media = c
		}
	}
	return out
}
