//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/librarystage"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestLegacyCardReadParityAfterSharding(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	catalog, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 1, Service: "memories", RecoveryEpoch: fixture.Epoch,
		Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	var targets []*pgx.Conn
	for i, endpoint := range catalog.Endpoints() {
		dsn, db := newLibraryStageDatabase(t, ctx, fixture.Nodes[i])
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, endpoint.DSNFile), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
		address, err := url.Parse(fixture.Nodes[i].RuntimeDSN)
		if err != nil {
			t.Fatal("could not read fixture runtime endpoint")
		}
		address.Path = "/" + db.Config().Database
		fixture.Nodes[i].RuntimeDSN = address.String()
		targets = append(targets, db)
		stageExec(t, ctx, db, "REVOKE CONNECT ON DATABASE "+pgx.Identifier{db.Config().Database}.Sanitize()+" FROM mp_memories_runtime")
	}

	sourceDSN, source := newLibraryStageDatabase(t, ctx, fixture.Nodes[0])
	owner := readOwner(t, catalog, "shard-a")
	editor := readOwner(t, catalog, "shard-b")
	viewer := readOwner(t, catalog, "shard-b")
	blocked := readOwner(t, catalog, "shard-b")
	stranger := readOwner(t, catalog, "shard-b")
	entry := seedLegacyLibrary(t, ctx, source, owner, editor)
	// With blanket collaboration disabled, the explicit editor and viewer
	// have distinct rights in both the original and the routed repository.
	stageExec(t, ctx, source, `UPDATE app.collections SET collaborative=false WHERE id=$1`, entry.album)
	stageExec(t, ctx, source, `INSERT INTO app.subjects(id,state,generation,version,provisioned)
		SELECT id,'ACTIVE',1,1,true FROM unnest($1::uuid[]) AS id`, []string{viewer, blocked, stranger})
	stageExec(t, ctx, source, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
		SELECT least($1::uuid,id),greatest($1::uuid,id),$1,'ACCEPTED',now() FROM unnest($2::uuid[]) AS id`, owner, []string{viewer, blocked})
	stageExec(t, ctx, source, `INSERT INTO app.collection_members(collection_id,user_id,role)
		SELECT $1,id,'viewer' FROM unnest($2::uuid[]) AS id`, entry.album, []string{viewer, blocked})
	stageExec(t, ctx, source, `INSERT INTO app.user_blocks(blocker_id,blocked_id) VALUES($1,$2)`, owner, blocked)
	set := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err != nil {
		t.Fatal(err)
	}
	samples := []librarystage.CardSample{
		{OwnerID: owner, MemoryID: entry.memory, ViewerID: owner, Expect: "edit"},
		{OwnerID: owner, MemoryID: entry.memory, ViewerID: editor, Expect: "edit"},
		{OwnerID: owner, MemoryID: entry.memory, ViewerID: viewer, Expect: "read"},
		{OwnerID: owner, MemoryID: entry.memory, ViewerID: blocked, Expect: "hidden"},
		{OwnerID: owner, MemoryID: entry.memory, ViewerID: stranger, Expect: "hidden"},
	}
	if counts, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory, samples...); err != nil || counts["card_samples"] != uint64(len(samples)) {
		t.Fatal("read-only card checks did not verify all samples", counts, err)
	}
	var mismatch *librarystage.CardMismatch
	wrong := samples[2]
	wrong.Expect = "edit"
	if _, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory, wrong); !errors.As(err, &mismatch) || mismatch.Error() != "memory card sample 1: expected edit access, source returned read" {
		t.Fatal("read-only verification accepted an incorrect expected role", err)
	}
	stageExec(t, ctx, targets[0], `UPDATE app.collection_members SET role='editor' WHERE collection_id=$1 AND user_id=$2`, entry.album, viewer)
	if _, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory, samples[2]); !errors.As(err, &mismatch) || mismatch.Error() != "memory card sample 1: target card or permissions differ from source" {
		t.Fatal("read-only verification accepted an expanded target role", err)
	}
	stageExec(t, ctx, targets[0], `UPDATE app.collection_members SET role='viewer' WHERE collection_id=$1 AND user_id=$2`, entry.album, viewer)

	// The temporary fixture alone opens its runtime login so reads go through
	// the same router and permission preparation as a real service request.
	for _, db := range targets {
		stageExec(t, ctx, db, "GRANT CONNECT ON DATABASE "+pgx.Identifier{db.Config().Database}.Sanitize()+" TO mp_memories_runtime")
	}
	_, router := memoryReadRouter(t, fixture, 1)
	reads, err := postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	for _, probe := range []struct {
		name, actor string
		mayRead     bool
		mayEdit     bool
	}{
		{name: "owner", actor: owner, mayRead: true, mayEdit: true},
		{name: "editor from another shard", actor: editor, mayRead: true, mayEdit: true},
		{name: "read-only participant", actor: viewer, mayRead: true},
		{name: "blocked participant", actor: blocked},
		{name: "unrelated viewer", actor: stranger},
	} {
		t.Run(probe.name, func(t *testing.T) {
			tx, err := source.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			stageExec(t, ctx, tx, `SELECT set_config('app.readable_owners',jsonb_build_array($1::uuid,$2::uuid)::text,true)`, owner, probe.actor)
			old, oldErr := (&postgres.Store{Pool: tx}).Memory(ctx, probe.actor, entry.memory)
			facts := []identity.AccountStatus{{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}}
			if probe.actor != owner {
				facts = append(facts, identity.AccountStatus{ID: probe.actor, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
			}
			current, currentErr := reads.Memory(ctx, access.Snapshot{Actor: probe.actor, CheckedAt: time.Now(), Statuses: facts}, owner, entry.memory)
			if !probe.mayRead {
				if fault.Code(oldErr) != "resource_not_found" || fault.Code(currentErr) != "resource_not_found" {
					t.Fatal("unauthorized viewer gained access or read failed for an unexpected reason", oldErr, currentErr)
				}
				return
			}
			if oldErr != nil || currentErr != nil || current.CanEdit != probe.mayEdit || !reflect.DeepEqual(old, current) {
				t.Fatalf("card or role changed: source error=%v, target error=%v, source edit=%t, target edit=%t", oldErr, currentErr, old.CanEdit, current.CanEdit)
			}
		})
	}
}
