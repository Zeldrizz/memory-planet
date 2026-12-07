//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"

	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func logicalEconomyFixture(t *testing.T, s *postgres.Store) (directory, attachments.Result, int64) {
	t.Helper()
	ctx := context.Background()
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	id := emptyMemory(t, s, dir, owner)
	slot := reservation(t, s, dir, owner, id)
	bind(t, s, dir, slot)
	result := readyResult(slot.Fence)
	receipt, err := s.ApplyAttachment(ctx, result, dir.statuses[owner])
	if err != nil {
		t.Fatal(err)
	}
	return dir, result, receipt.Version
}

func logicalEconomyAdmission(
	t *testing.T,
	s *postgres.Store,
	dir directory,
	result attachments.Result,
	version int64,
) wire.Admission {
	t.Helper()
	ctx := context.Background()
	owner := result.Fence.OwnerID
	cmd := command(owner, "POST /api/v1/media/"+result.Fence.AssetID+"/economy")
	var out memory.Mutation
	for range 2 {
		if err := scoped(t, s, dir, owner, func(request *postgres.Store) error {
			value, err := request.AdmitEconomyCommand(
				ctx,
				cmd,
				result.Fence.AssetID,
				version,
				result.Descriptor.Variants[0].ID,
				false,
			)
			if out.ID != "" && out.ID != value.ID {
				t.Fatal("retry changed admission")
			}
			out = value
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	admission, err := s.EconomyCommand(ctx, out.ID)
	if err != nil {
		t.Fatal(err)
	}
	return admission
}
func acknowledgeEconomy(t *testing.T, s *postgres.Store, a wire.Admission, code string) {
	t.Helper()
	raw, _ := json.Marshal(a)
	for range 2 {
		if err := s.AcknowledgeEconomyCommand(
			context.Background(),
			wire.Receipt{ID: a.ID, AdmissionHash: privacy.HexHash(raw), ErrorCode: code},
		); err != nil {
			t.Fatal(err)
		}
	}
}
func slotVersion(t *testing.T, s *postgres.Store, id string) int64 {
	t.Helper()
	var v int64
	if err := s.Pool.QueryRow(context.Background(), `SELECT version FROM app.attachment_slots WHERE id=$1`, id).
		Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}
func TestEconomyNegativeReceiptReleasesLogicalCASWithoutVersionChange(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	dir, result, version := logicalEconomyFixture(t, s)
	owner, id := result.Fence.OwnerID, result.Fence.AssetID
	a := logicalEconomyAdmission(t, s, dir, result, version)
	caption := "edit while receipt is pending"
	if err := scoped(t, s, dir, owner, func(request *postgres.Store) error {
		_, err := request.UpdateMedia(
			ctx,
			command(owner, "PATCH /api/v1/media/"+id),
			id,
			version,
			&caption,
			nil,
		)
		return err
	}); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("pending admission lost logical CAS", err)
	}
	acknowledgeEconomy(t, s, a, "state_conflict")
	if v := slotVersion(t, s, id); v != version {
		t.Fatal("rejected physical command changed version", v, version)
	}
	if err := scoped(t, s, dir, owner, func(request *postgres.Store) error {
		_, err := request.UpdateMedia(
			ctx,
			command(owner, "PATCH /api/v1/media/"+id),
			id,
			version,
			&caption,
			nil,
		)
		return err
	}); err != nil {
		t.Fatal("negative receipt did not release CAS", err)
	}
}
func TestEconomyApprovalSerializesAgainstReprocessAndCannotRestoreOriginal(t *testing.T) {
	for _, reprocessFirst := range []bool{false, true} {
		name := "economy-first"
		if reprocessFirst {
			name = "reprocess-first"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := fixtureStore(t)
			dir, result, version := logicalEconomyFixture(t, s)
			owner, id := result.Fence.OwnerID, result.Fence.AssetID
			a := logicalEconomyAdmission(t, s, dir, result, version)
			acknowledgeEconomy(t, s, a, "")
			if v := slotVersion(t, s, id); v != version+1 {
				t.Fatal("command applied twice", v)
			}
			reprocess := func() error {
				return scoped(t, s, dir, owner, func(request *postgres.Store) error {
					_, err := request.ReprocessMedia(
						ctx,
						command(owner, "POST /api/v1/media/"+id+"/reprocess"),
						id,
						slotVersion(t, s, id),
					)
					return err
				})
			}
			if reprocessFirst {
				if err := reprocess(); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				approval, err := s.ApproveEconomy(
					ctx,
					wire.Application{Admission: a, State: "APPLYING"},
					dir.statuses[owner],
				)
				if err != nil || approval.Accepted == reprocessFirst {
					t.Fatal("wrong serialized approval", approval, err)
				}
			}
			if !reprocessFirst {
				if err := reprocess(); fault.Code(err) != "state_conflict" {
					t.Fatal("original reprocess after approval", err)
				}
				// Lost response retries and old result delivery cannot reopen original.
				if _, err := s.ApplyAttachment(ctx, result, dir.statuses[owner]); err != nil {
					t.Fatal(err)
				}
				late := result
				late.Revision++
				if _, err := s.ApplyAttachment(
					ctx,
					late,
					dir.statuses[owner],
				); fault.Code(
					err,
				) != "state_conflict" {
					t.Fatal("later stale original descriptor restored", err)
				}
				var original bool
				if err := s.Pool.QueryRow(ctx, `SELECT (descriptor->>'original_available')::boolean FROM app.attachment_slots WHERE id=$1`, id).
					Scan(&original); err != nil ||
					original {
					t.Fatal("original revived", err)
				}
			}
		})
	}
}
func TestEconomyPendingAdmissionCannotBlockPrivacyDeletion(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	dir, result, version := logicalEconomyFixture(t, s)
	owner, id := result.Fence.OwnerID, result.Fence.AssetID
	a := logicalEconomyAdmission(t, s, dir, result, version)
	if err := scoped(t, s, dir, owner, func(request *postgres.Store) error {
		_, err := request.DeleteMedia(ctx, command(owner, "DELETE /api/v1/media/"+id), id, version, keyring())
		return err
	}); err != nil {
		t.Fatal("pending admission prevented restrictive deletion", err)
	}
	acknowledgeEconomy(t, s, a, "")
	receipt, err := s.EconomyCommandReceipt(ctx, owner, a.ID)
	if err != nil || receipt.ErrorCode != "state_conflict" {
		t.Fatal("late success crossed deletion", receipt, err)
	}
	approval, err := s.ApproveEconomy(
		ctx,
		wire.Application{Admission: a, State: "APPLYING"},
		dir.statuses[owner],
	)
	if err != nil || approval.Accepted {
		t.Fatal("deleted attachment approved economy", approval, err)
	}
}
