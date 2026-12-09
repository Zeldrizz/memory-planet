//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	attachments "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

const inventoryPausedBlob = "f180616c-0000-4000-8000-000000000001"

func TestRoutedMediaObjectInventory(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_inventory")
	catalog, router := mediaRouterWithLimit(t, sql, 4)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	fresh := func() *postgres.RoutedInventory {
		t.Helper()
		r, err := postgres.NewRoutedInventory(router)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	admins, stores := []*pgx.Conn{}, []*postgres.Store{}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		admins = append(admins, admin)
		connection, err := pgx.Connect(ctx, node.RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = connection.Close(context.Background()) })
		stores = append(stores, &postgres.Store{Pool: connection, Epoch: sql.Epoch})
	}
	a, b, same := mediaOwner(t, catalog, "shard-a"), mediaOwner(t, catalog, "shard-b"), mediaOwner(t, catalog, "shard-b")
	for _, id := range []string{a, b, same} {
		status := mediaStatus(id)
		if err := repository.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
	}
	seed := func(node int, owner, key, id string) storage.RetiredObject {
		t.Helper()
		if id == "" {
			id = uuid.NewString()
		}
		if key == "" {
			key = "restore/" + uuid.NewString() + "/blobs/" + id
		}
		if _, err := admins[node].Exec(ctx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,recovery_epoch,delete_claim,deleted_at)
            VALUES($1,$2,'ORIGINAL',$3,'DELETED',10,10,$4,$5,now())`, id, owner, key, sql.Epoch, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
		return storage.RetiredObject{OwnerID: owner, BlobID: id, Key: key}
	}
	due := func(node int, id string) {
		t.Helper()
		if _, err := admins[node].Exec(ctx, `UPDATE app.blob_objects SET inventory_due_at='-infinity' WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
	}
	prepared := func() storage.RetiredObject {
		t.Helper()
		status := mediaStatus(b)
		in := preparation(stores[1], status, 128)
		if _, err := repository.PrepareUpload(ctx, in, status); err != nil {
			t.Fatal(err)
		}
		action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: in.Fence}
		if _, err := repository.ApplyAction(ctx, action); err != nil {
			t.Fatal(err)
		}
		var object storage.RetiredObject
		if err := admins[1].QueryRow(ctx, `UPDATE app.blob_objects SET state='RETIRED',actual_bytes=128,retirement_id=$2
            WHERE id=(SELECT original_blob_id FROM app.physical_assets WHERE id=$1)
            RETURNING owner_id::text,id::text,object_key`, in.Fence.AssetID, action.ID).Scan(&object.OwnerID, &object.BlobID, &object.Key); err != nil {
			t.Fatal(err)
		}
		return object
	}
	future := func(node int, id string) bool {
		t.Helper()
		var result bool
		if err := admins[node].QueryRow(ctx, `SELECT inventory_due_at>clock_timestamp() FROM app.blob_objects WHERE id=$1`, id).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}

	t.Run("more_than_a_batch_of_deleted_legacy_keys_progress_across_worker_restarts", func(t *testing.T) {
		wanted := map[string]bool{}
		for range 70 {
			o := seed(1, b, "", "")
			wanted[o.BlobID] = true
		}
		seen := map[string]bool{}
		for pass := range 4 {
			inventory := fresh()
			objects, err := inventory.RetiredCandidates(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(objects) > 32 {
				t.Fatal("batch grew", len(objects))
			}
			for _, object := range objects {
				if !wanted[object.BlobID] || seen[object.BlobID] {
					t.Fatal("fair schedule repeated old prefix", object)
				}
				claim, err := inventory.ClaimRetired(ctx, object)
				if err != nil || claim == nil || claim.OwnerID != b || claim.BlobID != object.BlobID || claim.Key != object.Key {
					t.Fatal("legacy owner claim", claim, err)
				}
				if !future(1, object.BlobID) {
					t.Fatal("retry position not persisted")
				}
				seen[object.BlobID] = true
			}
			if pass == 3 && len(objects) != 0 {
				t.Fatal("completed prefix remained immediately eligible")
			}
		}
		if len(seen) != len(wanted) {
			t.Fatal("legacy negative records starved", len(seen), len(wanted))
		}
	})

	t.Run("canonical_hint_requires_exact_owner_key_and_negative_record", func(t *testing.T) {
		id := uuid.NewString()
		object := seed(1, b, "originals/"+b+"/"+id, id)
		claim, err := repository.RetiredKey(ctx, object.Key)
		if err != nil || claim == nil || claim.OwnerID != b || claim.BlobID != id {
			t.Fatal(claim, err)
		}
		for _, key := range []string{"originals/" + same + "/" + id, "originals/" + a + "/" + id, "originals/" + b + "/" + uuid.NewString(), "restore/" + uuid.NewString() + "/blobs/" + id, "malformed"} {
			if result, err := repository.RetiredKey(ctx, key); err != nil || result != nil {
				t.Fatal("hint granted authority", key, result, err)
			}
		}
		for _, owner := range []string{same, a} {
			changed := object
			changed.OwnerID = owner
			if result, err := repository.ClaimRetired(ctx, changed); err != nil || result != nil {
				t.Fatal("foreign candidate claimed", result, err)
			}
		}
		changed := object
		changed.Key += "/changed"
		if result, err := repository.ClaimRetired(ctx, changed); err != nil || result != nil {
			t.Fatal("changed key claimed", result, err)
		}
		if result, err := repository.ClaimRetired(ctx, object); err != nil || result == nil {
			t.Fatal(result, err)
		}
	})

	t.Run("pinned_objects_defer_without_authorizing_deletion", func(t *testing.T) {
		object := prepared()
		pin := storage.Pin{ID: uuid.NewString(), Caller: "archives", OwnerID: b, RecoveryEpoch: sql.Epoch, BlobIDs: []string{object.BlobID}}
		if err := repository.PinBlobs(ctx, pin); err != nil {
			t.Fatal(err)
		}
		if result, err := repository.ClaimRetired(ctx, object); err != nil || result != nil {
			t.Fatal("pin ignored", result, err)
		}
		if !future(1, object.BlobID) {
			t.Fatal("blocked first object monopolizes next batch")
		}
		if result, err := repository.RetiredKey(ctx, object.Key); err != nil || result != nil {
			t.Fatal("listing bypassed pin", result, err)
		}
		if err := repository.ReleasePin(ctx, pin); err != nil {
			t.Fatal(err)
		}
		if result, err := repository.ClaimRetired(ctx, object); err != nil || result != nil {
			t.Fatal("schedule ignored", result, err)
		}
		// A canonical listing is independent of the proactive retry schedule.
		if result, err := repository.RetiredKey(ctx, object.Key); err != nil || result == nil {
			t.Fatal("released object not reclaimable", result, err)
		}
	})

	t.Run("commit_failure_rolls_back_schedule_and_delete_claim", func(t *testing.T) {
		object := prepared()
		var before, after []byte
		if err := admins[1].QueryRow(ctx, `SELECT to_jsonb(b) FROM app.blob_objects b WHERE id=$1`, object.BlobID).Scan(&before); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[1].Exec(ctx, `CREATE FUNCTION app.reject_inventory_schedule() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture rollback' USING ERRCODE='40001';END $$;
            CREATE CONSTRAINT TRIGGER reject_inventory_schedule AFTER UPDATE ON app.blob_objects DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW WHEN(NEW.inventory_due_at IS DISTINCT FROM OLD.inventory_due_at) EXECUTE FUNCTION app.reject_inventory_schedule()`); err != nil {
			t.Fatal(err)
		}
		remove := func() {
			if _, err := admins[1].Exec(context.Background(), `DROP TRIGGER IF EXISTS reject_inventory_schedule ON app.blob_objects;DROP FUNCTION IF EXISTS app.reject_inventory_schedule()`); err != nil {
				t.Error(err)
			}
		}
		defer remove()
		if result, err := repository.ClaimRetired(ctx, object); fault.Code(err) != "dependency_unavailable" || result != nil {
			t.Fatal("failed commit leaked a claim", result, err)
		}
		if err := admins[1].QueryRow(ctx, `SELECT to_jsonb(b) FROM app.blob_objects b WHERE id=$1`, object.BlobID).Scan(&after); err != nil || !bytes.Equal(before, after) {
			t.Fatal("failed commit left a partial schedule or token", err)
		}
		remove()
		if result, err := repository.ClaimRetired(ctx, object); err != nil || result == nil {
			t.Fatal("retry after confirmed rollback", result, err)
		}
	})

	t.Run("lost_commit_response_returns_no_claim_but_preserves_the_fair_schedule", func(t *testing.T) {
		object := prepared()
		proxy := testkit.CutCommitACK(t, sql.Nodes[1].RuntimeDSN, "UPDATE app.blob_objects SET inventory_due_at")
		changed := sql
		changed.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
		changed.Nodes[1].RuntimeDSN = proxy.DSN
		_, cutRouter := mediaRouterWithLimit(t, changed, 4)
		cut, err := postgres.NewRoutedRepository(cutRouter)
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		if result, err := cut.ClaimRetired(ctx, object); fault.Code(err) != "dependency_unavailable" || result != nil {
			t.Fatal("unknown commit leaked physical authority", result, err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("real COMMIT response not cut")
		}
		if !future(1, object.BlobID) {
			t.Fatal("committed schedule lost")
		}
		if result, err := fresh().ClaimRetired(ctx, object); err != nil || result != nil {
			t.Fatal("restart ignored retained schedule", result, err)
		}
		var token string
		if err := admins[1].QueryRow(ctx, `SELECT delete_claim::text FROM app.blob_objects WHERE id=$1`, object.BlobID).Scan(&token); err != nil {
			t.Fatal(err)
		}
		due(1, object.BlobID)
		if result, err := fresh().ClaimRetired(ctx, object); err != nil || result == nil || result.Token != token {
			t.Fatal("later pass changed permanent claim", result, err)
		}
	})

	t.Run("retained_copy_on_previous_primary_is_not_a_candidate", func(t *testing.T) {
		id := uuid.NewString()
		key := "restore/" + uuid.NewString() + "/blobs/" + id
		object := seed(1, b, key, id)
		status := mediaStatus(b)
		if err := stores[0].Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
		seed(0, b, key, id)
		if result, err := repository.ClaimRetired(ctx, object); err != nil || result == nil {
			t.Fatal(result, err)
		}
		// Every current negative row is deferred; the only due row is a stale
		// physical copy on A, whose bucket belongs to B.
		if candidates, err := fresh().RetiredCandidates(ctx); err != nil || len(candidates) != 0 {
			t.Fatal("stale primary copy selected", candidates, err)
		}
		if future(0, id) {
			t.Fatal("stale copy was mutated")
		}
	})

	// Retained across the fixture's real physical-A-paused phase.
	seed(1, b, "restore/"+uuid.NewString()+"/blobs/"+inventoryPausedBlob, inventoryPausedBlob)
	t.Log("Owner-qualified negative inventory, durable fairness, legacy restore keys, exact key authority, pins, rollback and real COMMIT-response loss checked; no physical S3 storage claim")
}

func TestMediaObjectInventoryWithUnavailablePrimary(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_inventory")
	_, router := mediaRouterWithLimit(t, sql, 4)
	inventory, err := postgres.NewRoutedInventory(router)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := inventory.RetiredCandidates(ctx)
	if err != nil || len(objects) != 1 || objects[0].BlobID != inventoryPausedBlob {
		t.Fatal("healthy owner lead blocked by control outage", objects, err)
	}
	claim, err := inventory.ClaimRetired(ctx, objects[0])
	if err != nil || claim == nil || claim.BlobID != inventoryPausedBlob {
		t.Fatal("healthy owner claim", claim, err)
	}
	if _, err := inventory.RetiredCandidates(ctx); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("incomplete round reported empty", err)
	}
	if err := inventory.ConfirmBlobDeleted(ctx, *claim); err != nil {
		t.Fatal("healthy owner acknowledgement", err)
	}
	var state string
	var accounted int64
	db, err := pgx.Connect(ctx, sql.Nodes[1].RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	if err := db.QueryRow(ctx, `SELECT state,accounted_bytes FROM app.blob_objects WHERE id=$1 AND owner_id=$2`, claim.BlobID, claim.OwnerID).Scan(&state, &accounted); err != nil || state != "DELETED" || accounted != 0 {
		t.Fatal(fmt.Sprint(state, accounted), err)
	}
}
