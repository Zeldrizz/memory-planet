package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
)

// ApproveEconomy fences reprocessing at its logical owner. Media first enters
// APPLYING and fetches this exact decision; approval cannot race a successful
// reprocess into destroying its input. No physical DELETE occurs here.
func (s *Store) ApproveEconomy(
	ctx context.Context,
	application wire.Application,
	status identity.AccountStatus,
) (wire.Approval, error) {
	a := application.Admission
	raw, _ := json.Marshal(a)
	out := wire.Approval{ID: a.ID, AdmissionHash: privacy.HexHash(raw)}
	if application.State != "APPLYING" || a.Cancel || a.Fence.RecoveryEpoch != s.Epoch ||
		status.ID != a.Fence.OwnerID {
		return out, fault.New("state_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		current, active, err := lockAttachment(ctx, tx, a.Fence, s.Epoch)
		if err != nil {
			return err
		}
		var hash, state string
		if err = tx.QueryRow(ctx, `SELECT admission_hash,state FROM app.economy_commands WHERE id=$1 AND owner_id=$2 FOR UPDATE`, a.ID, a.Fence.OwnerID).
			Scan(&hash, &state); err != nil {
			return err
		}
		if hash != out.AdmissionHash {
			return fault.New("state_conflict")
		}
		err = tx.QueryRow(ctx, `SELECT accepted FROM app.economy_approvals WHERE id=$1 AND admission_hash=$2`, a.ID, hash).
			Scan(&out.Accepted)
		if err == nil {
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if state == "PENDING" {
			return fault.New("dependency_unavailable")
		}
		out.Accepted = state == "SUCCEEDED" && active && status.State == "ACTIVE" &&
			status.Generation == a.Fence.OwnerGeneration &&
			current.State == "READY" &&
			current.Descriptor.OriginalAvailable &&
			current.Descriptor.ManifestID == a.ManifestID
		if out.Accepted {
			current.Descriptor.OriginalAvailable = false
			current.Descriptor.Retryable = false
			current.Descriptor.SourceQuality = "OPTIMIZED"
			data, err := json.Marshal(current.Descriptor)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET descriptor=$2,version=version+1,updated_at=now() WHERE id=$1`,
				a.Fence.AssetID,
				data,
			); err != nil {
				return err
			}
			if err = audit(
				ctx,
				tx,
				a.Fence.OwnerID,
				"media.original_retirement_approved",
				"media",
				a.Fence.AssetID,
				current.Version+1,
			); err != nil {
				return err
			}
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.economy_approvals(id,admission_hash,accepted) VALUES($1,$2,$3)`,
			a.ID,
			hash,
			out.Accepted,
		)
		return err
	})
	return out, err
}
