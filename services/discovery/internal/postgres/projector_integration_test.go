//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/discovery"
	envelope "memoryplanet/contracts/events"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/internal/projector"
	"memoryplanet/platform/fault"
)

func schedule(t *testing.T, s *postgres.Store, owner string, generation, revision int64) {
	t.Helper()
	e := envelope.Envelope{
		ID:               uuid.NewString(),
		Type:             "memories.owner.changed.v1",
		Producer:         "memories",
		AggregateType:    "owner",
		AggregateID:      owner,
		OwnerID:          owner,
		Generation:       generation,
		AggregateVersion: revision,
		RecoveryEpoch:    s.Epoch,
	}
	if err := s.InTx(
		context.Background(),
		func(tx pgx.Tx) error { return s.ProjectionEvent(context.Background(), tx, e) },
	); err != nil {
		t.Fatal(err)
	}
}
func candidateQuery(s *postgres.Store, owner string, revision int64) wire.CandidateQuery {
	return wire.CandidateQuery{
		Revision: wire.Revision{OwnerID: owner, Generation: 1, Revision: revision, RecoveryEpoch: s.Epoch},
		Bounds:   wire.Bounds{West: -180, East: 180, South: -90, North: 90},
	}
}
func TestProjectionAtomicPagesGapRetryAndDeletionFence(t *testing.T) {
	_, s := catalogFixture(t)
	ctx := context.Background()
	owner := uuid.NewString()
	schedule(t, s, owner, 1, 4)
	b, err := s.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	point := wire.Point{ID: uuid.NewString(), Longitude: 179, Latitude: 40}
	revision := wire.Revision{OwnerID: owner, Generation: 1, Revision: 4, RecoveryEpoch: s.Epoch}
	if err = s.ApplyPage(
		ctx,
		b,
		wire.SnapshotPage{Revision: revision, Items: []wire.Point{point}, Next: point.ID},
	); err != nil {
		t.Fatal(err)
	}
	out, err := s.Candidates(ctx, candidateQuery(s, owner, 4))
	if err != nil || out.Complete || len(out.IDs) != 0 {
		t.Fatal("partial build visible", out, err)
	}
	next, err := s.ClaimBuild(ctx)
	if err != nil || next.ID != b.ID || next.After != point.ID || next.Revision != 4 {
		t.Fatal("page checkpoint lost", next, err)
	}
	if err = s.ApplyPage(
		ctx,
		b,
		wire.SnapshotPage{Revision: revision},
	); fault.Code(
		err,
	) != "version_conflict" {
		t.Fatal("stale lease accepted", err)
	}
	if err = s.ApplyPage(ctx, next, wire.SnapshotPage{Revision: revision}); err != nil {
		t.Fatal(err)
	}
	out, err = s.Candidates(ctx, candidateQuery(s, owner, 4))
	if err != nil || !out.Complete || len(out.IDs) != 1 || out.IDs[0] != point.ID {
		t.Fatal(out, err)
	}
	crossing := candidateQuery(s, owner, 4)
	crossing.Bounds.West = 170
	crossing.Bounds.East = -170
	out, err = s.Candidates(ctx, crossing)
	if err != nil || len(out.IDs) != 1 {
		t.Fatal("antimeridian", out, err)
	}
	// Reordered event does not rebuild or downgrade a complete revision.
	schedule(t, s, owner, 1, 2)
	if _, err = s.ClaimBuild(ctx); !errors.Is(err, projector.ErrIdle) {
		t.Fatal("stale event scheduled work", err)
	}
	schedule(t, s, owner, 1, 7)
	out, err = s.Candidates(ctx, candidateQuery(s, owner, 4))
	if err != nil || out.Complete {
		t.Fatal("gap trusted old index", out, err)
	}
	b, err = s.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyPage(
		ctx,
		b,
		wire.SnapshotPage{Revision: revision},
	); fault.Code(
		err,
	) != "version_conflict" {
		t.Fatal("snapshot below target accepted", err)
	}
	deletion := identity.DeleteCommand{
		OwnerID:       owner,
		WorkflowID:    uuid.NewString(),
		Generation:    2,
		RecoveryEpoch: s.Epoch,
	}
	receipt, err := s.DeleteAccount(ctx, deletion)
	if err != nil || !receipt.Fenced || !receipt.Complete {
		t.Fatal(receipt, err)
	}
	if err = s.ApplyPage(
		ctx,
		b,
		wire.SnapshotPage{Revision: revision},
	); fault.Code(
		err,
	) != "version_conflict" {
		t.Fatal("late page revived deletion", err)
	}
	schedule(t, s, owner, 1, 99)
	receipt, err = s.DeleteAccount(ctx, deletion)
	if err != nil || !receipt.Complete {
		t.Fatal("delete retry", receipt, err)
	}
	var count int
	if err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.candidate_points WHERE owner_id=$1`, owner).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("deleted points retained", count, err)
	}
	deletion.WorkflowID = uuid.NewString()
	if _, err = s.DeleteAccount(ctx, deletion); fault.Code(err) != "state_conflict" {
		t.Fatal("conflicting deletion workflow accepted", err)
	}
}
func TestProjectionCandidateBudgetAndRestartedLease(t *testing.T) {
	_, s := catalogFixture(t)
	ctx := context.Background()
	owner := uuid.NewString()
	schedule(t, s, owner, 1, 5)
	b, err := s.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// A bounded 4097-point dataset exercises one candidate-limit boundary. This
	// is a functional completeness test, not a traffic or performance benchmark.
	for offset := 0; offset < wire.CandidateLimit+1; offset += wire.PageSize {
		page := wire.SnapshotPage{
			Revision: wire.Revision{OwnerID: owner, Generation: 1, Revision: 5, RecoveryEpoch: s.Epoch},
		}
		for i := offset; i < min(offset+wire.PageSize, wire.CandidateLimit+1); i++ {
			page.Items = append(
				page.Items,
				wire.Point{
					ID:        fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1),
					Longitude: 37,
					Latitude:  55,
				},
			)
		}
		if offset+wire.PageSize < wire.CandidateLimit+1 {
			page.Next = page.Items[len(page.Items)-1].ID
		}
		if err = s.ApplyPage(ctx, b, page); err != nil {
			t.Fatal(err)
		}
		if page.Next != "" {
			b, err = s.ClaimBuild(ctx)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	out, err := s.Candidates(ctx, candidateQuery(s, owner, 5))
	if err != nil || out.Complete || len(out.IDs) != 0 {
		t.Fatal("truncated candidates marked complete", out.Complete, len(out.IDs), err)
	}
	schedule(t, s, owner, 1, 6)
	b, err = s.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.owner_segments SET lease_until=now()-interval '1 second' WHERE owner_id=$1`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	resumed, err := s.ClaimBuild(ctx)
	if err != nil || resumed.ID != b.ID || resumed.LeaseID == b.LeaseID {
		t.Fatal("lease resume", resumed, err)
	}
	if err = s.RetryBuild(ctx, b, true); err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyPage(
		ctx,
		resumed,
		wire.SnapshotPage{
			Revision: wire.Revision{OwnerID: owner, Generation: 1, Revision: 6, RecoveryEpoch: s.Epoch},
		},
	); err != nil {
		t.Fatal("stale reset changed live build", err)
	}
	for range 3 {
		if err = s.CollectOldPoints(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.candidate_points`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("old snapshot cleanup", count, err)
	}
	// A recovery epoch mismatch never returns a trusted segment.
	s.Epoch = uuid.NewString()
	if _, err = s.Candidates(ctx, candidateQuery(s, owner, 6)); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("old restore epoch accepted", err)
	}
}

func TestProjectionDeltaCommitsPointMovesAndRemovalsAtomically(t *testing.T) {
	_, s := catalogFixture(t)
	ctx := context.Background()
	owner := uuid.NewString()
	schedule(t, s, owner, 1, 2)
	b, err := s.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	point := wire.Point{ID: uuid.NewString(), Longitude: 179, Latitude: 40}
	revision := wire.Revision{OwnerID: owner, Generation: 1, Revision: 2, RecoveryEpoch: s.Epoch}
	if err = s.ApplyPage(
		ctx,
		b,
		wire.SnapshotPage{Revision: revision, Items: []wire.Point{point}},
	); err != nil {
		t.Fatal(err)
	}
	baseID := b.ID
	schedule(t, s, owner, 1, 3)
	b, err = s.ClaimBuild(ctx)
	if err != nil || b.BaseID != baseID || b.BaseRevision != 2 {
		t.Fatal("delta base", b, err)
	}
	revision.Revision = 3
	point.Longitude = 37
	delta := wire.DeltaPage{
		Revision:     revision,
		FromRevision: 2,
		Complete:     true,
		ChangedIDs:   []string{point.ID},
		Items:        []wire.Point{point},
	}
	if err = s.ApplyDelta(ctx, b, delta); err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyDelta(ctx, b, delta); fault.Code(err) != "version_conflict" {
		t.Fatal("reused delta lease", err)
	}
	crossing := candidateQuery(s, owner, 3)
	crossing.Bounds.West = 170
	crossing.Bounds.East = -170
	out, err := s.Candidates(ctx, crossing)
	if err != nil || !out.Complete || len(out.IDs) != 0 {
		t.Fatal("old point after move", out, err)
	}
	out, err = s.Candidates(ctx, candidateQuery(s, owner, 3))
	if err != nil || !out.Complete || len(out.IDs) != 1 {
		t.Fatal("moved point missing", out, err)
	}
	schedule(t, s, owner, 1, 4)
	b, err = s.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	delta.Revision.Revision = 4
	delta.FromRevision = 3
	delta.Items = []wire.Point{}
	if err = s.ApplyDelta(ctx, b, delta); err != nil {
		t.Fatal(err)
	}
	out, err = s.Candidates(ctx, candidateQuery(s, owner, 4))
	if err != nil || !out.Complete || len(out.IDs) != 0 {
		t.Fatal("removed point retained", out, err)
	}
	var finalBuild string
	if err = s.Pool.QueryRow(ctx, `SELECT current_build::text FROM app.owner_segments WHERE owner_id=$1`, owner).
		Scan(&finalBuild); err != nil ||
		finalBuild != baseID {
		t.Fatal("delta replaced whole snapshot", finalBuild, err)
	}
}
