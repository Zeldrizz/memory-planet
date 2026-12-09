//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/securetoken"
)

func economyFixture(
	t *testing.T,
	store *postgres.Store,
) (identity.AccountStatus, wire.Admission, processing.Asset, processing.Variant) {
	t.Helper()
	ctx := context.Background()
	status := owner(t, store)
	in, job := processingJob(t, store, status, "IMAGE")
	metadata := map[string]any{"economy_safe": true}
	if err := store.MediaVerified(ctx, job, "image/png", metadata); err != nil {
		t.Fatal(err)
	}
	asset, err := store.MediaWork(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("retained"))
	v := processing.Variant{
		ID:        uuid.NewString(),
		BlobID:    uuid.NewString(),
		Key:       "variants/" + uuid.NewString(),
		Bytes:     8,
		SHA256:    hex.EncodeToString(hash[:]),
		Role:      "DISPLAY",
		Mime:      "image/webp",
		Sanitized: true,
	}
	if err = store.ReserveVariants(ctx, job, []processing.Variant{v}); err != nil {
		t.Fatal(err)
	}
	if err = store.PublishMedia(ctx, job, "economy-fixture", []processing.Variant{v}, metadata); err != nil {
		t.Fatal(err)
	}
	if err = store.Finish(ctx, job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	result, err := store.PhysicalResult(ctx, status.ID, asset.ID)
	if err != nil {
		t.Fatal(err)
	}
	a := wire.Admission{
		ID:         uuid.NewString(),
		Fence:      in.Fence,
		ManifestID: result.Descriptor.ManifestID,
		VariantID:  v.ID,
		Version:    3,
	}
	return status, a, asset, v
}
func admitEconomy(t *testing.T, s *postgres.Store, status identity.AccountStatus, a wire.Admission) {
	t.Helper()
	for range 2 {
		receipt, err := s.ApplyEconomyCommand(context.Background(), a, status)
		_, hash := economy.Hash(a)
		if err != nil || receipt.ErrorCode != "" || receipt.ID != a.ID || receipt.AdmissionHash != hash {
			t.Fatal("economy admission", receipt, err)
		}
	}
}
func dueEconomy(t *testing.T, s *postgres.Store, a wire.Admission) jobs.Job {
	t.Helper()
	ctx := context.Background()
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.economy_requests SET apply_after=now()-interval '1 second' WHERE id=$1`,
		a.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.jobs SET available_at=now()-interval '1 second' WHERE aggregate_id=$1 AND kind='MEDIA_ECONOMY'`,
		a.ID,
	); err != nil {
		t.Fatal(err)
	}
	job, err := s.Claim(ctx, []string{"MEDIA_ECONOMY"}, "economy-test")
	if err != nil || job == nil || job.AggregateID != a.ID {
		t.Fatal("missing exact due job", job, err)
	}
	return *job
}
func TestEconomyDelayCancellationAndReceiptBinding(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status, a, _, v := economyFixture(t, s)
	query := wire.Query{
		Logical: attachments.LogicalStatus{Fence: a.Fence, State: "READY", Version: a.Version},
	}
	p, err := s.EconomyPreview(ctx, status, query)
	if err != nil || !p.Eligible || p.OriginalBytes != 128 || p.RetainedBytes != 8 || p.VariantID != v.ID {
		t.Fatal("preview", p, err)
	}
	admitEconomy(t, s, status, a)
	var delayed bool
	if err = s.Pool.QueryRow(ctx, `SELECT apply_after-created_at=interval '24 hours' FROM app.economy_requests WHERE id=$1`, a.ID).
		Scan(&delayed); err != nil ||
		!delayed {
		t.Fatal("24-hour cancellation period lost", err)
	}
	job, err := s.Claim(ctx, []string{"MEDIA_ECONOMY"}, "too-early")
	if err != nil || job != nil {
		t.Fatal("early destructive job", job, err)
	}
	changed := a
	changed.VariantID = uuid.NewString()
	if _, err = s.ApplyEconomyCommand(ctx, changed, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("mutable command", err)
	}
	cancel := a
	cancel.ID = uuid.NewString()
	cancel.Cancel = true
	cancel.VariantID = ""
	cancel.Version++
	admitEconomy(t, s, status, cancel)
	p, err = s.EconomyPreview(ctx, status, query)
	if err != nil || p.State != "CANCELLED" || !p.Eligible {
		t.Fatal("cancelled request blocks retry", p, err)
	}
	// A completed cancel receipt cannot cancel a subsequent request on retry.
	a.ID = uuid.NewString()
	admitEconomy(t, s, status, a)
	admitEconomy(t, s, status, cancel)
	p, err = s.EconomyPreview(ctx, status, query)
	if err != nil || p.State != "PENDING" {
		t.Fatal("old cancel changed new request", p, err)
	}
	other := owner(t, s)
	if _, err = s.EconomyPreview(ctx, other, query); fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign preview", err)
	}
}
func TestEconomyRequiresExactJournalPinsAndIntactRetainedManifest(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status, a, asset, v := economyFixture(t, s)
	admitEconomy(t, s, status, a)
	job := dueEconomy(t, s, a)
	work, err := s.EconomyWork(ctx, job)
	if err != nil || work == nil || len(work.Copies) != 1 {
		t.Fatal("work", work, err)
	}
	if err = s.BeginEconomyApply(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ApplyAction(
		ctx,
		attachments.Action{ID: uuid.NewString(), Kind: "REPROCESS", Fence: a.Fence, NextGeneration: 2},
	); fault.Code(
		err,
	) != "dependency_unavailable" {
		t.Fatal("reprocess crossed input fence", err)
	}
	_, hash := economy.Hash(a)
	approval := wire.Approval{ID: a.ID, AdmissionHash: hash, Accepted: true}
	keys := securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}}
	for range 2 {
		if err = s.FinishEconomyApply(ctx, job, approval, keys); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
		t.Fatal("original deleted before journal", err)
	}
	pin := storage.Pin{
		ID:            uuid.NewString(),
		Caller:        "archives",
		OwnerID:       status.ID,
		RecoveryEpoch: s.Epoch,
		BlobIDs:       []string{asset.BlobID},
	}
	if err = s.PinBlobs(ctx, pin); err != nil {
		t.Fatal(err)
	}
	journal, err := s.Claim(ctx, []string{"PRIVACY_JOURNAL"}, "test-journal")
	if err != nil || journal == nil {
		t.Fatal("journal job missing", err)
	}
	raw, err := s.JournalEnvelope(ctx, *journal)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.AcknowledgePrivacy(
		ctx,
		*journal,
		privacy.Receipt{ID: journal.AggregateID, Reference: strings.Repeat("a", 64)},
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("unrelated journal accepted", err)
	}
	if err = s.AcknowledgePrivacy(
		ctx,
		*journal,
		privacy.Receipt{ID: journal.AggregateID, Reference: privacy.HexHash(raw)},
	); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
		t.Fatal("active pin ignored", err)
	}
	if err = s.ReleasePin(ctx, pin); err != nil {
		t.Fatal(err)
	}
	claim, err := s.ClaimBlobDelete(ctx, status.ID, asset.BlobID)
	if err != nil {
		t.Fatal(err)
	}
	copies, required, err := s.RetainedForDeletion(ctx, claim)
	if err != nil || !required || len(copies) != 1 || copies[0].SHA256 != v.SHA256 {
		t.Fatal("missing fresh verification plan", copies, required, err)
	}
	// Corruption in any retained copy must not silently shrink the manifest.
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.blob_objects SET sha256=NULL WHERE id=$1`,
		v.BlobID,
	); err != nil {
		t.Fatal(err)
	}
	copies, required, err = s.RetainedForDeletion(ctx, claim)
	if err != nil || !required || len(copies) != 0 {
		t.Fatal("invalid retained manifest accepted", copies, required, err)
	}
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.blob_objects SET sha256=$2 WHERE id=$1`,
		v.BlobID,
		v.SHA256,
	); err != nil {
		t.Fatal(err)
	}
	// Permanent DELETE_CLAIMED does not bypass the independent receipt on replay.
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.privacy_intents SET state='PENDING',journal_reference=NULL,acknowledged_at=NULL WHERE id=$1`,
		journal.AggregateID,
	); err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.RetainedForDeletion(ctx, claim); fault.Code(err) != "state_conflict" {
		t.Fatal("missing journal allowed retry DELETE", err)
	}
	if err = s.AcknowledgePrivacy(
		ctx,
		*journal,
		privacy.Receipt{ID: journal.AggregateID, Reference: privacy.HexHash(raw)},
	); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = s.ConfirmBlobDeleted(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	if q := readQuota(t, s, status); q.CommittedBytes != 8 {
		t.Fatal("incorrect retained byte accounting", q)
	}
	result, err := s.PhysicalResult(ctx, status.ID, asset.ID)
	if err != nil || result.Descriptor.OriginalAvailable || result.Descriptor.SourceQuality != "OPTIMIZED" {
		t.Fatal("optimized masquerades as original", result, err)
	}
}
func TestEconomyReprocessRetiresPendingAdmission(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status, a, _, _ := economyFixture(t, s)
	admitEconomy(t, s, status, a)
	if _, err := s.ApplyAction(
		ctx,
		attachments.Action{ID: uuid.NewString(), Kind: "REPROCESS", Fence: a.Fence, NextGeneration: 2},
	); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := s.Pool.QueryRow(ctx, `SELECT state FROM app.economy_requests WHERE id=$1`, a.ID).
		Scan(&state); err != nil ||
		state != "FAILED" {
		t.Fatal("stale economy still active", state, err)
	}
}

func TestEconomyReceiptReadDoesNotApplyAnUndeliveredCommand(t *testing.T) {
	ctx := t.Context()
	s := fixtureStore(t)
	status, a, _, _ := economyFixture(t, s)
	if out, err := s.EconomyCommandReceipt(ctx, status.ID, a.ID); fault.Code(err) != "resource_not_found" || out.ID != "" {
		t.Fatal(out, err)
	}
	var count int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.economy_commands WHERE id=$1`, a.ID).Scan(&count); err != nil || count != 0 {
		t.Fatal("receipt lookup created a command", count, err)
	}
	expected, err := s.ApplyEconomyCommand(ctx, a, status)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		out, err := s.EconomyCommandReceipt(ctx, status.ID, a.ID)
		if err != nil || out != expected {
			t.Fatal(out, err)
		}
	}
	if out, err := s.EconomyCommandReceipt(ctx, uuid.NewString(), a.ID); fault.Code(err) != "resource_not_found" || out.ID != "" {
		t.Fatal("wrong owner read physical receipt", out, err)
	}
	changed := *s
	changed.Epoch = uuid.NewString()
	if out, err := changed.EconomyCommandReceipt(ctx, status.ID, a.ID); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
		t.Fatal("wrong epoch read physical receipt", out, err)
	}
}
