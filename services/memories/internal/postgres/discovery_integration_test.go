//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"

	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestProjectionSnapshotPagesAndMapRevisionFallback(t *testing.T) {
	s := fixtureStore(t)
	ctx := context.Background()
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	// Seed exactly one page plus one row to test keyset completeness, with one
	// separate private owner. All mutations after this seed use the domain API.
	if _, err := s.Pool.Exec(
		ctx,
		`INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source)
 SELECT ('00000000-0000-4000-8000-'||lpad(i::text,12,'0'))::uuid,$1,c.id,'PUBLISHED','Snapshot fixture',ST_SetSRID(ST_MakePoint(179,40),4326),'MANUAL'
 FROM generate_series(1,513) i CROSS JOIN app.access_categories c WHERE c.owner_id=$1 AND c.is_private_system`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	q := wire.SnapshotQuery{RecoveryEpoch: s.Epoch}
	first, err := s.ProjectionSnapshot(ctx, dir.statuses[owner], q)
	if err != nil || len(first.Items) != 512 || first.Next == "" {
		t.Fatal(len(first.Items), err)
	}
	q.Revision = first.Revision.Revision
	q.After = first.Next
	second, err := s.ProjectionSnapshot(ctx, dir.statuses[owner], q)
	if err != nil || len(second.Items) != 1 || second.Next != "" || second.Items[0].ID <= q.After {
		t.Fatal(second, err)
	}
	proof := wire.Candidates{Revision: first.Revision, Complete: true, IDs: []string{}}
	for _, page := range []wire.SnapshotPage{first, second} {
		for _, p := range page.Items {
			proof.IDs = append(proof.IDs, p.ID)
		}
	}
	check := func(candidate *wire.Candidates, want int) {
		t.Helper()
		if err := scoped(t, s, dir, owner, func(r *postgres.Store) error {
			items, err := r.MapCandidates(
				ctx,
				owner,
				memory.Filter{Owner: "me"},
				memory.Bounds{West: 170, East: -170, South: -90, North: 90},
				-0.18,
				keyring(),
				candidate,
			)
			if err != nil {
				return err
			}
			count := 0
			for _, item := range items {
				count += item.Count
			}
			if count != want {
				return fmt.Errorf("visible count=%d want=%d", count, want)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check(&proof, 513)
	// The old index does not contain the new point. A changed authoritative
	// revision forces a full primary read rather than intersecting obsolete IDs.
	if err = scoped(t, s, dir, owner, func(r *postgres.Store) error {
		out, err := r.CreateMemory(
			ctx,
			command(owner, "POST /api/v1/memories"),
			memory.Input{
				Title:    "New visible point",
				Location: &memory.Location{Lon: -179, Lat: 40, Source: "MANUAL"},
			},
		)
		if err != nil {
			return err
		}
		_, err = r.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+out.ID+"/publish"),
			out.ID,
			1,
			"publish",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ProjectionSnapshot(ctx, dir.statuses[owner], q); fault.Code(err) != "version_conflict" {
		t.Fatal("mixed revisions across pages", err)
	}
	check(&proof, 514)
	check(nil, 514)
	dead := dir.statuses[owner]
	dead.State = "DELETING"
	dead.Generation++
	dead.Version++
	removed, err := s.ProjectionSnapshot(ctx, dead, wire.SnapshotQuery{RecoveryEpoch: s.Epoch})
	if err != nil || !removed.Tombstoned || len(removed.Items) != 0 {
		t.Fatal("deleting owner disclosed", removed, err)
	}
	if _, err = s.ProjectionSnapshot(
		ctx,
		dir.statuses[owner],
		wire.SnapshotQuery{RecoveryEpoch: s.Epoch},
	); fault.Code(
		err,
	) != "version_conflict" {
		t.Fatal("late status resurrected projection", err)
	}
}

func TestProjectionDeltaContiguousHistoryCurrentGeometryAndGaps(t *testing.T) {
	s := fixtureStore(t)
	ctx := context.Background()
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	initial, err := s.ProjectionSnapshot(ctx, dir.statuses[owner], wire.SnapshotQuery{RecoveryEpoch: s.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	id := emptyMemory(t, s, dir, owner)
	title := "Visible"
	if err = scoped(t, s, dir, owner, func(r *postgres.Store) error {
		_, err := r.PatchMemory(
			ctx,
			command(owner, "PATCH /api/v1/memories/"+id),
			id,
			1,
			memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}},
			keyring(),
		)
		if err != nil {
			return err
		}
		_, err = r.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+id+"/publish"),
			id,
			2,
			"publish",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	q := wire.DeltaQuery{Generation: 1, AfterRevision: initial.Revision.Revision, RecoveryEpoch: s.Epoch}
	delta, err := s.ProjectionDelta(ctx, dir.statuses[owner], q)
	if err != nil || !delta.Complete || len(delta.ChangedIDs) != 1 || delta.ChangedIDs[0] != id ||
		len(delta.Items) != 1 ||
		delta.Items[0].ID != id {
		t.Fatal(delta, err)
	}
	q.AfterRevision = delta.Revision.Revision
	if err = scoped(t, s, dir, owner, func(r *postgres.Store) error {
		_, err := r.TransitionMemory(
			ctx,
			command(owner, "DELETE /api/v1/memories/"+id),
			id,
			3,
			"trash",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	delta, err = s.ProjectionDelta(ctx, dir.statuses[owner], q)
	if err != nil || !delta.Complete || len(delta.ChangedIDs) != 1 || len(delta.Items) != 0 {
		t.Fatal("trash did not remove candidate", delta, err)
	}
	if _, err = s.Pool.Exec(
		ctx,
		`DELETE FROM app.projection_changes WHERE owner_id=$1 AND revision=$2`,
		owner,
		delta.Revision.Revision,
	); err != nil {
		t.Fatal(err)
	}
	delta, err = s.ProjectionDelta(ctx, dir.statuses[owner], q)
	if err != nil || delta.Complete || len(delta.ChangedIDs) != 0 {
		t.Fatal("history gap accepted as delta", delta, err)
	}
}
