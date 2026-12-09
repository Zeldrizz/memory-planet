package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/economy"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/platform/fault"
)

type economyReceiptRecord struct {
	state, source, hash string
	logical, physical   []byte
}

func readEconomyReceipt(ctx context.Context, tx Database, owner, id string, lock bool) (economyReceiptRecord, error) {
	query := `SELECT state,receipt_source,receipt,physical_receipt,admission_hash FROM app.economy_commands
        WHERE id=$1 AND owner_id=$2`
	if lock {
		query += " FOR UPDATE"
	}
	var out economyReceiptRecord
	err := tx.QueryRow(ctx, query, id, owner).Scan(&out.state, &out.source, &out.logical, &out.physical, &out.hash)
	return out, err
}

func decodeEconomyReceipt(raw []byte, id, hash string) (wire.Receipt, error) {
	var out wire.Receipt
	if decodeOwnerJSON(raw, &out) != nil || !validEconomyReceipt(out) || out.ID != id || out.AdmissionHash != hash {
		return wire.Receipt{}, fault.New("dependency_unavailable")
	}
	return out, nil
}

func (r economyReceiptRecord) result(id, hash string) (wire.Receipt, error) {
	if r.state == "PENDING" {
		if r.source != "PENDING" || len(r.logical) != 0 || len(r.physical) != 0 {
			return wire.Receipt{}, fault.New("dependency_unavailable")
		}
		return wire.Receipt{}, fault.New("resource_not_found")
	}
	logical, err := decodeEconomyReceipt(r.logical, id, hash)
	if err != nil {
		return wire.Receipt{}, err
	}
	if (r.state != "SUCCEEDED" && r.state != "FAILED") || (r.state == "SUCCEEDED") != (logical.ErrorCode == "") {
		return wire.Receipt{}, fault.New("dependency_unavailable")
	}
	switch r.source {
	case "LEGACY":
		if len(r.physical) != 0 {
			return wire.Receipt{}, fault.New("dependency_unavailable")
		}
		return wire.Receipt{}, fault.Wrap("dependency_unavailable", economy.ErrReceiptRecoveryRequired)
	case "PHYSICAL":
		physical, err := decodeEconomyReceipt(r.physical, id, hash)
		if err != nil {
			return wire.Receipt{}, err
		}
		if logical != physical && logical.ErrorCode != "state_conflict" {
			return wire.Receipt{}, fault.New("dependency_unavailable")
		}
	case "RECOVERY_UNDELIVERED":
		if len(r.physical) != 0 || logical.ErrorCode != "state_conflict" {
			return wire.Receipt{}, fault.New("dependency_unavailable")
		}
	default:
		return wire.Receipt{}, fault.New("dependency_unavailable")
	}
	return logical, nil
}

// A historical logical state_conflict may have normalized any definitive Media
// outcome. Only the exact authenticated Media receipt supplies that missing fact.
func retainLegacyEconomyReceipt(ctx context.Context, tx pgx.Tx, record economyReceiptRecord, incoming wire.Receipt) error {
	logical, err := decodeEconomyReceipt(record.logical, incoming.ID, incoming.AdmissionHash)
	if err != nil {
		return err
	}
	if (record.state == "SUCCEEDED") != (logical.ErrorCode == "") || (logical != incoming && logical.ErrorCode != "state_conflict") {
		return fault.New("state_conflict")
	}
	raw, err := json.Marshal(incoming)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.economy_commands SET physical_receipt=$2,receipt_source='PHYSICAL' WHERE id=$1`, incoming.ID, raw)
	return err
}
