//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/fault"
)

func quotaAdmission(target string, version, limit int64, all bool) wire.Admission {
	action := "quota.override"
	if target == "" {
		action = "quota.default"
	}
	c := wire.Command{
		ActorID:         uuid.NewString(),
		Action:          action,
		TargetID:        target,
		ExpectedVersion: version,
		Change:          wire.Change{LimitBytes: limit, ApplyToAll: all, Reason: "Synthetic quota test"},
	}
	raw, _ := json.Marshal(c)
	hash := sha256.Sum256(raw)
	return wire.Admission{ID: uuid.NewString(), BindingHash: hash[:], State: "ACCEPTED", Command: c}
}
func readQuota(t *testing.T, s *postgres.Store, owner identity.AccountStatus) wire.Quota {
	t.Helper()
	quotas, err := s.Quotas(context.Background(), []string{owner.ID})
	if err != nil || len(quotas) != 1 {
		t.Fatal("missing owned quota", err)
	}
	return quotas[0]
}
func TestQuotaAdmissionReceiptAndPolicyInheritance(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	a, b := owner(t, store), owner(t, store)
	command := quotaAdmission(a.ID, 1, 2<<30, false)
	for range 2 {
		receipt, err := store.ApplyQuota(ctx, command, &a)
		if err != nil || receipt.ErrorCode != "" || receipt.LimitBytes == nil ||
			*receipt.LimitBytes != 2<<30 {
			t.Fatal("quota receipt", receipt, err)
		}
	}
	reference, receipt, err := store.QuotaDelivery(ctx, command.ID)
	if err != nil || reference.ActorID != command.Command.ActorID || reference.ID != command.ID || receipt.CommandID != command.ID {
		t.Fatal("result lost its Identity placement", err)
	}
	forged := command
	forged.Command.ActorID = uuid.NewString()
	if out, err := store.ApplyQuota(ctx, forged, &a); fault.Code(err) != "idempotency_conflict" || out.CommandID != "" {
		t.Fatal("replay reassigned admission author", err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.quota_commands SET actor_id=$2 WHERE id=$1`, command.ID, uuid.NewString()); err == nil {
		t.Fatal("runtime reassigned immutable command author")
	}
	changed := command
	changed.BindingHash = make([]byte, 32)
	if _, err := store.ApplyQuota(ctx, changed, &a); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("conflicting command reused admission", err)
	}
	if q := readQuota(t, store, a); q.Version != 2 || q.UsesDefault {
		t.Fatal("retry mutated quota twice", q)
	}
	policy := quotaAdmission("", 1, 3<<30, false)
	if _, err := store.ApplyQuota(ctx, policy, nil); err != nil {
		t.Fatal(err)
	}
	if q := readQuota(t, store, a); q.LimitBytes != 2<<30 || q.UsesDefault {
		t.Fatal("default overwrote override", q)
	}
	if q := readQuota(t, store, b); q.LimitBytes != 3<<30 || !q.UsesDefault {
		t.Fatal("inherited quota not updated", q)
	}
	newcomer := owner(t, store)
	if q := readQuota(t, store, newcomer); q.LimitBytes != 3<<30 {
		t.Fatal("new owner ignored policy", q)
	}
	bulk := quotaAdmission("", 2, 4<<30, true)
	if _, err := store.ApplyQuota(ctx, bulk, nil); err != nil {
		t.Fatal(err)
	}
	if q := readQuota(t, store, a); q.LimitBytes != 4<<30 || !q.UsesDefault {
		t.Fatal("bulk reset did not remove override", q)
	}
	stale := quotaAdmission(a.ID, 1, 128, false)
	first, err := store.ApplyQuota(ctx, stale, &a)
	if err != nil || first.ErrorCode != "version_conflict" {
		t.Fatal("stale version changed quota", first, err)
	}
	stale.State = "FAILED" // Identity has already accepted this failure receipt.
	retry, err := store.ApplyQuota(ctx, stale, &a)
	if err != nil || retry.ErrorCode != first.ErrorCode {
		t.Fatal("failure outcome not stable", retry, err)
	}
	var jobs int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE kind='QUOTA_RECEIPT'`).
		Scan(&jobs); err != nil ||
		jobs != 4 {
		t.Fatal("receipt work missing/duplicated", jobs, err)
	}
}
func TestLowerQuotaDoesNotInvalidateExistingReservation(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	current := readQuota(t, store, status)
	command := quotaAdmission(status.ID, current.Version, 64, false)
	receipt, err := store.ApplyQuota(ctx, command, &status)
	if err != nil || receipt.ErrorCode != "" {
		t.Fatal(receipt, err)
	}
	quota := readQuota(t, store, status)
	if quota.ReservedBytes != 128 || quota.LimitBytes != 64 {
		t.Fatal("existing reservation was discarded", quota)
	}
	if _, err = store.PrepareUpload(
		ctx,
		preparation(store, status, 1),
		status,
	); fault.Code(
		err,
	) != "quota_exceeded" {
		t.Fatal("new reservation exceeded reduced limit", err)
	}
	if _, err = store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal("stable retry rejected after limit reduction", err)
	}
}

func TestQuotaMissingTargetHasOneStableFailureReceipt(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	command := quotaAdmission(uuid.NewString(), 1, 2<<30, false)
	for range 2 {
		receipt, err := store.ApplyQuota(ctx, command, nil)
		if err != nil || receipt.ErrorCode != "resource_not_found" {
			t.Fatal("missing target did not complete as a stable command outcome", err)
		}
	}
	ref, receipt, err := store.QuotaDelivery(ctx, command.ID)
	if err != nil || ref.ActorID != command.Command.ActorID || receipt.ErrorCode != "resource_not_found" {
		t.Fatal("negative receipt lost its Identity placement", err)
	}
	var accounts, jobs int
	if err := store.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.storage_accounts),(SELECT count(*) FROM app.jobs WHERE kind='QUOTA_RECEIPT')`).Scan(&accounts, &jobs); err != nil || accounts != 0 || jobs != 1 {
		t.Fatal("missing account invented storage or duplicate work", accounts, jobs, err)
	}
}
