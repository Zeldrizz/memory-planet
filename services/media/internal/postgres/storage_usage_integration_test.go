//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
)

func TestUsageSnapshotFencesClassificationWithoutEarlyQuotaRelease(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status, a, asset, _ := economyFixture(t, s)
	before, err := s.UsageSnapshot(ctx, status)
	if err != nil || before.Usage.CommittedBytes != 136 || before.Usage.OriginalBytes != 128 ||
		before.Usage.DerivativeBytes != 8 ||
		before.Usage.PendingCleanupBytes != 0 {
		t.Fatal("usage", before, err)
	}
	total, err := s.UsageForMemories(ctx, status, before.Revision, []string{a.Fence.MemoryID})
	if err != nil || total != 136 {
		t.Fatal("incorrect memory bytes", total, err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: a.Fence}
	if _, err = s.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	job, err := s.Claim(ctx, []string{"ATTACHMENT_CLEANUP"}, "usage-test")
	if err != nil || job == nil {
		t.Fatal(err)
	}
	if _, err = s.PlanCleanup(ctx, *job); err != nil {
		t.Fatal(err)
	}
	if _, err = s.UsageForMemories(ctx, status, before.Revision, nil); fault.Code(err) != "version_conflict" {
		t.Fatal("classification did not advance usage revision", err)
	}
	pending, err := s.UsageSnapshot(ctx, status)
	if err != nil || pending.Usage.PendingCleanupBytes != 136 || pending.Usage.CommittedBytes != 136 {
		t.Fatal("logical delete released bytes", pending, err)
	}
	claim, err := s.ClaimBlobDelete(ctx, status.ID, asset.BlobID)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	after, err := s.UsageSnapshot(ctx, status)
	if err != nil || after.Usage.PendingCleanupBytes != 8 || after.Usage.OriginalBytes != 0 ||
		after.Usage.CommittedBytes != 8 {
		t.Fatal("physical receipt not reflected", after, err)
	}
	foreign := owner(t, s)
	isolated, err := s.UsageSnapshot(ctx, foreign)
	if err != nil {
		t.Fatal(err)
	}
	total, err = s.UsageForMemories(ctx, foreign, isolated.Revision, []string{a.Fence.MemoryID})
	if err != nil || total != 0 {
		t.Fatal("foreign memory bytes leaked", total, err)
	}
	pendingUpload := preparation(s, status, 64)
	if _, err = s.PrepareUpload(ctx, pendingUpload, status); err != nil {
		t.Fatal(err)
	}
	if _, err = s.UsageForMemories(ctx, status, after.Revision, nil); fault.Code(err) != "version_conflict" {
		t.Fatal("reservation not fenced", err)
	}
}
