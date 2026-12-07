package postgres

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/economy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreeconomy"
)

// RestoreEconomyOutcome never resends the old physical command. The closed
// owner proves whether it committed a receipt before the consistent backup cut.
func RestoreEconomyOutcome(
	ctx context.Context,
	tx pgx.Tx,
	in wire.EconomyAdmission,
) (wire.EconomyResolution, error) {
	out := wire.EconomyResolution{
		EconomyAdmission: in,
		Receipt: economy.Receipt{
			ID:            in.Admission.ID,
			AdmissionHash: in.Hash(),
			ErrorCode:     "state_conflict",
		},
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !in.Valid() || in.Stamp != stamp {
		return out, errors.New("invalid economy restore admission")
	}
	var owner, epoch string
	var hash []byte
	var receipt economy.Receipt
	err = tx.QueryRow(ctx, `SELECT owner_id::text,recovery_epoch::text,admission_hash,receipt FROM app.economy_commands WHERE id=$1`, in.Admission.ID).
		Scan(&owner, &epoch, &hash, &receipt)
	if err == nil {
		if owner != in.Admission.Fence.OwnerID || epoch != in.Admission.Fence.RecoveryEpoch ||
			hex.EncodeToString(hash) != in.Hash() {
			return out, errors.New("historical economy admission mismatch")
		}
		out.Delivered = true
		out.Receipt = receipt
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	} else {
		var orphan bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.economy_requests WHERE id=$1)`, in.Admission.ID).
			Scan(&orphan); err != nil {
			return out, err
		}
		if orphan {
			return out, errors.New("physical economy work lacks command receipt")
		}
	}
	if err = restoreeconomy.Save(ctx, tx, out); err != nil {
		return out, err
	}
	return out, nil
}
func VerifyRestoreEconomy(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_economy_commands r
 LEFT JOIN app.economy_commands c ON c.id=r.command_id WHERE r.restore_id=$1 AND
 (CASE WHEN (r.response->>'delivered')::boolean THEN c.id IS NULL
 OR c.owner_id::text IS DISTINCT FROM r.response->'admission'->'fence'->>'owner_id'
 OR c.recovery_epoch::text IS DISTINCT FROM r.response->'admission'->'fence'->>'recovery_epoch'
 OR encode(c.admission_hash,'hex') IS DISTINCT FROM r.response->'receipt'->>'admission_hash'
 OR c.receipt IS DISTINCT FROM r.response->'receipt' ELSE c.id IS NOT NULL OR EXISTS(SELECT 1 FROM app.economy_requests e WHERE e.id=r.command_id) END))`, stamp.RestoreID).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("historical Media economy receipt changed")
	}
	return nil
}
