//go:build integration

package migrations

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/testkit"
)

func TestUpgradeKeepsPreviousReplicationReceipts(t *testing.T) {
	ctx := t.Context()
	db := testkit.OwnedDatabase(t, "media")
	steps, err := mediaMigrations()
	if err != nil {
		t.Fatal(err)
	}
	previous := slices.DeleteFunc(steps, func(step migration.Migration) bool {
		return step.Name == "900016_replication_lineages.sql" || step.Name == "900017_restore_media_control.sql" ||
			step.Name == "920000_stage_source.sql"
	})
	if err = migration.Apply(ctx, db.MigrationDSN, "media", previous, policyBeforeReplicaLineages()); err != nil {
		t.Fatal(err)
	}

	op, err := pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close(ctx)
	if _, err = op.Exec(ctx, "SET ROLE mp_media_owner"); err != nil {
		t.Fatal(err)
	}
	id, epoch, owner, blob := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := op.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO app.object_replication_target(singleton,replica_id,recovery_epoch,source_bucket,target_bucket,phase)
VALUES(true,$1,$2,'test-source','test-replica','READY')`, id, epoch)
	exec("INSERT INTO app.object_replication_progress(replica_id,complete) VALUES($1,true)", id)
	exec(`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes) VALUES($1,1,1,1024)`, owner)
	exec(`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch)
VALUES($1,$2,'ORIGINAL','objects/original','AVAILABLE',16,16,$3,$4)`, blob, owner, strings.Repeat("3", 64), epoch)
	exec(`UPDATE app.object_replication_jobs SET state='COPIED',version_id='original-version',copied_at=now() WHERE blob_id=$1`, blob)
	if err = Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}

	var preserved bool
	if err = op.QueryRow(ctx, `SELECT j.state='COPIED' AND j.version_id='original-version'
    AND l.recovery_epoch=$3 AND l.source_bucket='test-source' AND l.target_bucket='test-replica' AND p.complete
FROM app.object_replication_jobs j
JOIN app.object_replication_lineages l USING(replica_id)
JOIN app.object_replication_progress p USING(replica_id)
WHERE j.replica_id=$1 AND j.blob_id=$2`, id, blob, epoch).Scan(&preserved); err != nil || !preserved {
		t.Fatal("object receipt lost its source lineage after upgrade", err)
	}
	runtime, err := pgx.Connect(ctx, db.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(ctx)
	for _, statement := range []string{
		"DELETE FROM app.object_replication_jobs WHERE replica_id=$1",
		"DELETE FROM app.object_replication_progress WHERE replica_id=$1",
		"UPDATE app.object_replication_lineages SET target_bucket='wrong' WHERE replica_id=$1",
	} {
		if _, err := runtime.Exec(ctx, statement, id); err == nil {
			t.Fatal("runtime altered retained object replication history")
		}
	}
}
