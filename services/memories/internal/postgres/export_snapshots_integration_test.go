//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	archive "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func exportWorkflow(s *postgres.Store, owner string) archive.Workflow {
	return archive.Workflow{
		ID:              uuid.NewString(),
		OwnerID:         owner,
		Kind:            "EXPORT",
		Generation:      1,
		OwnerGeneration: 1,
		RecoveryEpoch:   s.Epoch,
	}
}
func TestExportSnapshotImmutablePaginationAndTerminalClose(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	if _, err := s.Pool.Exec(ctx, `INSERT INTO app.memories(owner_id,access_category_id,title)
  SELECT $1,c.id,'Original title '||i::text FROM generate_series(1,27) i CROSS JOIN app.access_categories c WHERE c.owner_id=$1 AND c.is_private_system`, owner); err != nil {
		t.Fatal(err)
	}
	workflow := exportWorkflow(s, owner)
	snapshot, err := s.CreateExportSnapshot(ctx, workflow, dir.statuses[owner])
	if err != nil || snapshot.Count != 27 || snapshot.At.IsZero() {
		t.Fatal(snapshot, err)
	}
	first, err := s.ExportSnapshotPage(ctx, archive.SnapshotQuery{Workflow: workflow}, dir.statuses[owner])
	if err != nil || len(first.Items) != 25 || first.Next != 25 {
		t.Fatal(len(first.Items), first.Next, err)
	}
	var saved map[string]any
	if err = json.Unmarshal(first.Items[0].Item, &saved); err != nil {
		t.Fatal(err)
	}
	id := first.Items[0].MemoryID
	title := "Edited after snapshot"
	if err = scoped(t, s, dir, owner, func(r *postgres.Store) error {
		_, err := r.PatchMemory(
			ctx,
			command(owner, "PATCH /api/v1/memories/"+id),
			id,
			1,
			memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}},
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	repeated, err := s.CreateExportSnapshot(ctx, workflow, dir.statuses[owner])
	if err != nil || !snapshot.At.Equal(repeated.At) || snapshot.Revision != repeated.Revision {
		t.Fatal("snapshot changed on retry", repeated, err)
	}
	again, err := s.ExportSnapshotPage(ctx, archive.SnapshotQuery{Workflow: workflow}, dir.statuses[owner])
	if err != nil || string(again.Items[0].Item) != string(first.Items[0].Item) {
		t.Fatal("live edit rewrote sealed snapshot", err)
	}
	second, err := s.ExportSnapshotPage(
		ctx,
		archive.SnapshotQuery{Workflow: workflow, After: first.Next},
		dir.statuses[owner],
	)
	if err != nil || len(second.Items) != 2 || second.Next != 0 || second.Items[0].Ordinal != 26 {
		t.Fatal(second, err)
	}
	inclusion := archive.InclusionQuery{Workflow: workflow, MemoryID: id}
	allowed, err := s.ExportInclusion(ctx, inclusion, dir.statuses[owner])
	if err != nil || !allowed.Allowed {
		t.Fatal(allowed, err)
	}
	if err = scoped(t, s, dir, owner, func(r *postgres.Store) error {
		_, err := r.TransitionMemory(
			ctx,
			command(owner, "DELETE /api/v1/memories/"+id),
			id,
			2,
			"trash",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	allowed, err = s.ExportInclusion(ctx, inclusion, dir.statuses[owner])
	if err != nil || allowed.Allowed {
		t.Fatal("trashed record still included", allowed, err)
	}
	closed := workflow
	closed.Generation++
	for range 2 {
		receipt, err := s.CloseExportSnapshot(ctx, closed, dir.statuses[owner])
		if err != nil || !receipt.Closed || !receipt.Complete {
			t.Fatal(receipt, err)
		}
	}
	if _, err = s.CreateExportSnapshot(
		ctx,
		workflow,
		dir.statuses[owner],
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("old generation recreated closed snapshot", err)
	}
	if _, err = s.ExportSnapshotPage(
		ctx,
		archive.SnapshotQuery{Workflow: workflow},
		dir.statuses[owner],
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("closed snapshot readable", err)
	}
	var remaining int
	if err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.export_snapshot_items WHERE snapshot_id=$1`, workflow.ID).
		Scan(&remaining); err != nil ||
		remaining != 0 {
		t.Fatal("snapshot PII retained", remaining, err)
	}
}
func TestExportCloseBeforeCreateAndAccountGeneration(t *testing.T) {
	s := fixtureStore(t)
	ctx := context.Background()
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	workflow := exportWorkflow(s, owner)
	closed := workflow
	closed.Generation = 2
	if out, err := s.CloseExportSnapshot(ctx, closed, dir.statuses[owner]); err != nil || !out.Complete {
		t.Fatal(out, err)
	}
	for _, request := range []archive.Workflow{workflow, closed} {
		if _, err := s.CreateExportSnapshot(
			ctx,
			request,
			dir.statuses[owner],
		); fault.Code(
			err,
		) != "state_conflict" {
			t.Fatal("close-before-create bypassed", err)
		}
	}
	active := exportWorkflow(s, owner)
	if _, err := s.CreateExportSnapshot(ctx, active, dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	dead := dir.statuses[owner]
	dead.Generation = 2
	dead.Version = 2
	dead.State = "DELETING"
	if _, err := s.ExportSnapshotPage(
		ctx,
		archive.SnapshotQuery{Workflow: active},
		dead,
	); fault.Code(
		err,
	) != "resource_not_found" {
		t.Fatal("deleting owner read", err)
	}
	if _, err := s.CloseExportSnapshot(ctx, active, dead); err != nil {
		t.Fatal("cleanup after deletion denied", err)
	}
	if _, err := s.CreateExportSnapshot(
		ctx,
		active,
		dir.statuses[owner],
	); fault.Code(
		err,
	) != "resource_not_found" {
		t.Fatal("late owner status revived snapshot", err)
	}
}
