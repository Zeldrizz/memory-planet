//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	attachments "memoryplanet/contracts/attachments"
	"memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/transport"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func mediaRouter(t *testing.T, fixture testkit.SQLShardFixture) (*shards.Catalog, *shards.Router) {
	t.Helper()
	return mediaRouterWithLimit(t, fixture, 1)
}

func mediaCatalog(t *testing.T, fixture testkit.SQLShardFixture) (*shards.Catalog, string) {
	t.Helper()
	spec := shards.Spec{Format: 1, Service: "media", MapVersion: 1, RecoveryEpoch: fixture.Epoch, ControlShard: "shard-a",
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}},
	}
	directory := t.TempDir()
	for i, node := range fixture.Nodes {
		if err := os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(node.RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	raw, _ := json.Marshal(spec)
	path := filepath.Join(directory, "catalog.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	catalog, directory, err := shards.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return catalog, directory
}

func mediaRouterWithLimit(t *testing.T, fixture testkit.SQLShardFixture, limit int32) (*shards.Catalog, *shards.Router) {
	t.Helper()
	options := shards.DefaultOptions()
	options.MaxConnsPerShard = limit
	return mediaRouterWithOptions(t, fixture, func(*shards.Catalog) shards.Options { return options })
}

func mediaRouterWithOptions(t *testing.T, fixture testkit.SQLShardFixture, options func(*shards.Catalog) shards.Options) (*shards.Catalog, *shards.Router) {
	t.Helper()
	catalog, directory := mediaCatalog(t, fixture)
	router, err := shards.Open(t.Context(), catalog, directory, options(catalog))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return catalog, router
}

func mediaOwner(t *testing.T, catalog *shards.Catalog, node string) string {
	t.Helper()
	for range 10000 {
		id := uuid.NewString()
		route, err := catalog.Owner(id)
		if err != nil {
			t.Fatal(err)
		}
		if route.ShardID == node {
			return id
		}
	}
	t.Fatal("could not select media fixture owner")
	return ""
}

func mediaStatus(owner string) identity.AccountStatus {
	return identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}
}

func TestRoutedMediaUploads(t *testing.T) {
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_media")
	catalog, router := mediaRouter(t, fixture)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := []*pgx.Conn{}
	for _, node := range fixture.Nodes {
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
		admins = append(admins, db)
	}
	a, b := mediaOwner(t, catalog, "shard-a"), "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	owners := []string{a, b, mediaOwner(t, catalog, "shard-b")}
	for _, id := range owners {
		command := identity.ProvisionCommand{OwnerID: id, Generation: 1, WorkflowID: uuid.NewString(), RecoveryEpoch: fixture.Epoch}
		for range 2 {
			if err := repository.Provision(ctx, command, mediaStatus(id)); err != nil {
				t.Fatal(err)
			}
		}
	}
	input := preparation(&postgres.Store{Epoch: fixture.Epoch}, mediaStatus(b), 128)
	t.Run("preparation_replays_once_on_its_owner_primary", func(t *testing.T) {
		const replays = 100
		for i := range replays + 1 {
			out, err := repository.PrepareUpload(ctx, input, mediaStatus(b))
			if err != nil || out.Fence != input.Fence || !bytes.Equal(out.RequestHash, input.RequestHash) {
				t.Fatalf("preparation attempt %d changed the receipt: %+v, %v", i+1, out, err)
			}
		}
		for i, db := range admins {
			var reserved, sessions, blobs, jobs int64
			err := db.QueryRow(ctx, `SELECT
				coalesce((SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1),0),
				(SELECT count(*) FROM app.upload_sessions WHERE id=$2),
				(SELECT count(*) FROM app.blob_objects WHERE asset_id=$3),
				(SELECT count(*) FROM app.jobs WHERE aggregate_id=$2 AND kind='UPLOAD_INIT')`,
				b, input.Fence.UploadID, input.Fence.AssetID).Scan(&reserved, &sessions, &blobs, &jobs)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 && (reserved != 0 || sessions != 0 || blobs != 0 || jobs != 0) ||
				i == 1 && (reserved != 128 || sessions != 1 || blobs != 1 || jobs != 1) {
				t.Fatal("preparation did not stay unique on the owner primary", i, reserved, sessions, blobs, jobs)
			}
		}
		changed := input
		changed.Input.Bytes++
		if out, err := repository.PrepareUpload(ctx, changed, mediaStatus(b)); fault.Code(err) != "idempotency_conflict" || out.Fence.OwnerID != "" {
			t.Fatal("conflicting preparation returned a receipt", out, err)
		}
	})
	t.Run("co_located_and_remote_owners_cannot_read_or_relocate_an_upload", func(t *testing.T) {
		for _, id := range []string{a, owners[2]} {
			if out, err := repository.PreparedUpload(ctx, input.Fence.UploadID, id, mediaStatus(id)); fault.Code(err) != "resource_not_found" || out.ID != "" {
				t.Fatal("wrong owner read upload", out, err)
			}
			proof := wire.Access{Fence: input.Fence}
			proof.Fence.OwnerID = id
			if out, err := repository.ReadUpload(ctx, mediaStatus(id), proof); fault.Code(err) != "resource_not_found" || out.ID != "" {
				t.Fatal("wrong owner read transfer", out, err)
			}
		}
		got, err := repository.ReadUpload(ctx, mediaStatus(b), wire.Access{Fence: input.Fence})
		if err != nil || got.OwnerID != b || got.ID != input.Fence.UploadID || got.State != "INITIALIZING" {
			t.Fatal(got, err)
		}
	})
	t.Run("outer_commit_failure_exposes_no_preparation_and_rolls_back_quota", func(t *testing.T) {
		next := preparation(&postgres.Store{Epoch: fixture.Epoch}, mediaStatus(b), 64)
		if _, err := admins[1].Exec(ctx, `CREATE FUNCTION app.reject_media_fixture_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture commit rejected' USING ERRCODE='40001'; END; $$;
          CREATE CONSTRAINT TRIGGER media_fixture_commit AFTER INSERT ON app.upload_sessions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_media_fixture_commit()`); err != nil {
			t.Fatal(err)
		}
		out, err := repository.PrepareUpload(ctx, next, mediaStatus(b))
		if fault.Code(err) != "dependency_unavailable" || out.Fence.OwnerID != "" {
			t.Fatal("uncommitted physical preparation escaped", out, err)
		}
		if _, err := admins[1].Exec(ctx, `DROP TRIGGER media_fixture_commit ON app.upload_sessions; DROP FUNCTION app.reject_media_fixture_commit()`); err != nil {
			t.Fatal(err)
		}
		var reserved, count int64
		if err := admins[1].QueryRow(ctx, `SELECT reserved_bytes,(SELECT count(*) FROM app.upload_sessions WHERE id=$2) FROM app.storage_accounts WHERE owner_id=$1`, b, next.Fence.UploadID).Scan(&reserved, &count); err != nil || reserved != 128 || count != 0 {
			t.Fatal("failed commit consumed quota or ID", reserved, count, err)
		}
		if out, err := repository.PrepareUpload(ctx, next, mediaStatus(b)); err != nil || out.Fence != next.Fence {
			t.Fatal("same-ID recovery failed", out, err)
		}
	})
	t.Run("inspection_and_original_content_use_the_complete_owner_fence", func(t *testing.T) {
		if _, err := admins[1].Exec(ctx, `UPDATE app.blob_objects SET state='AVAILABLE',actual_bytes=expected_bytes,sha256=$2 WHERE asset_id=$1`, input.Fence.AssetID, strings.Repeat("a", 64)); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.physical_assets SET state='READY',original_available=true WHERE id=$1`, input.Fence.AssetID); err != nil {
			t.Fatal(err)
		}
		permission := attachments.Permission{Fence: input.Fence, Owner: true, Filename: input.Input.Filename}
		content, err := repository.Content(ctx, permission)
		if err != nil || content.Bytes != 128 || !strings.HasPrefix(content.Key, "originals/"+b+"/") {
			t.Fatal(content, err)
		}
		inspection, err := repository.InspectAsset(ctx, mediaStatus(b), input.Fence)
		if err != nil || !inspection.OriginalAvailable {
			t.Fatal(inspection, err)
		}
		permission.Fence.OwnerID = owners[2]
		if out, err := repository.Content(ctx, permission); fault.Code(err) != "resource_not_found" || out.Key != "" {
			t.Fatal("co-located owner substitution disclosed an object", out, err)
		}
		permission.Fence = input.Fence
		permission.Fence.AssetGeneration++
		if out, err := repository.Content(ctx, permission); fault.Code(err) != "resource_not_found" || out.Key != "" {
			t.Fatal("stale physical generation disclosed an object", out, err)
		}
	})
	t.Run("an_object_reference_cannot_cross_the_storage_owner", func(t *testing.T) {
		other := preparation(&postgres.Store{Epoch: fixture.Epoch}, mediaStatus(owners[2]), 16)
		if _, err := repository.PrepareUpload(ctx, other, mediaStatus(owners[2])); err != nil {
			t.Fatal(err)
		}
		var original, foreign string
		if err := admins[1].QueryRow(ctx, `SELECT original_blob_id::text FROM app.physical_assets WHERE id=$1`, input.Fence.AssetID).Scan(&original); err != nil {
			t.Fatal(err)
		}
		if err := admins[1].QueryRow(ctx, `SELECT original_blob_id::text FROM app.physical_assets WHERE id=$1`, other.Fence.AssetID).Scan(&foreign); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.blob_objects SET state='AVAILABLE',actual_bytes=expected_bytes,sha256=$2 WHERE id=$1`, foreign, strings.Repeat("b", 64)); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.physical_assets SET original_blob_id=$2 WHERE id=$1`, input.Fence.AssetID, foreign); err != nil {
			t.Fatal(err)
		}
		permission := attachments.Permission{Fence: input.Fence, Owner: true, Filename: input.Input.Filename}
		if out, err := repository.Content(ctx, permission); fault.Code(err) != "resource_not_found" || out.Key != "" {
			t.Fatal("foreign blob reference disclosed content", out, err)
		}
		if out, err := repository.InspectAsset(ctx, mediaStatus(b), input.Fence); fault.Code(err) != "resource_not_found" || out.OriginalAvailable {
			t.Fatal("foreign blob passed inspection", out, err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.physical_assets SET original_blob_id=$2 WHERE id=$1`, input.Fence.AssetID, original); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("economy_receipt_is_owner_bound_even_without_physical_asset_work", func(t *testing.T) {
		admission := economy.Admission{ID: uuid.NewString(), Fence: input.Fence, Version: 1, VariantID: uuid.NewString(), ManifestID: uuid.NewString()}
		// Missing retained variant is a definitive physical refusal, not an RPC
		// failure or a deletion. Its exact receipt survives the adapter restart.
		expected, err := repository.ApplyEconomyCommand(ctx, admission, mediaStatus(b))
		if err != nil || expected.ErrorCode != "state_conflict" {
			t.Fatal(expected, err)
		}
		for range 2 {
			got, err := repository.EconomyCommandReceipt(ctx, b, admission.ID)
			if err != nil || got != expected {
				t.Fatal(got, err)
			}
		}
		if got, err := repository.EconomyCommandReceipt(ctx, owners[2], admission.ID); fault.Code(err) != "resource_not_found" || got.ID != "" {
			t.Fatal("co-located owner read receipt", got, err)
		}
		if got, err := repository.EconomyCommandReceipt(ctx, a, admission.ID); fault.Code(err) != "resource_not_found" || got.ID != "" {
			t.Fatal("another primary read receipt", got, err)
		}
	})
	raw, _ := json.Marshal(input)
	if _, err := admins[1].Exec(ctx, `CREATE TABLE app.media_routing_fixture(input jsonb NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `INSERT INTO app.media_routing_fixture VALUES($1)`, raw); err != nil {
		t.Fatal(err)
	}
}

func TestMediaUploadsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_media")
	_, router := mediaRouter(t, fixture)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var input wire.Preparation
	if err := db.QueryRow(t.Context(), `SELECT input FROM app.media_routing_fixture`).Scan(&input); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	status := mediaStatus(input.Fence.OwnerID)
	if out, err := repository.PrepareUpload(t.Context(), input, status); err != nil || out.Fence != input.Fence {
		t.Fatal(out, err)
	}
	if out, err := repository.PreparedUpload(t.Context(), input.Fence.UploadID, status.ID, status); err != nil || out.ID != input.Fence.UploadID {
		t.Fatal(out, err)
	}
	if out, err := repository.Content(t.Context(), attachments.Permission{Fence: input.Fence, Owner: true, Filename: input.Input.Filename}); err != nil || out.Bytes != 128 {
		t.Fatal(out, err)
	}
	t.Logf("Healthy Media B replayed, read upload and authorized original metadata with A physically paused in %s", time.Since(started))
}

var _ transport.Transfers = (*postgres.RoutedRepository)(nil)
var _ transport.AssetInspector = (*postgres.RoutedRepository)(nil)
var _ transport.Contents = (*postgres.RoutedRepository)(nil)
var _ transport.EconomyQueries = (*postgres.RoutedRepository)(nil)
