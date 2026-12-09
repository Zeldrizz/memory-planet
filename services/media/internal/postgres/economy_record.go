package postgres

import (
	"bytes"
	"context"
	"encoding/json"

	wire "memoryplanet/contracts/economy"
	"memoryplanet/media/internal/economy"
	"memoryplanet/platform/fault"
)

type economyRecord struct {
	admission wire.Admission
	original  string
	state     string
	due       bool
}

// The request and its accepted command receipt are immutable. Operational
// state and scheduling remain mutable, so worker reads lock the request row.
func readEconomyRecord(ctx context.Context, db Database, owner, id, epoch string, lock bool) (economyRecord, error) {
	query := `SELECT r.admission,r.admission_hash,r.owner_id::text,r.asset_id::text,r.variant_id::text,
        r.manifest_id::text,r.generation,r.memory_generation,r.owner_generation,r.recovery_epoch::text,
        r.original_blob_id::text,r.state,r.apply_after<=clock_timestamp(),c.receipt,
        coalesce(c.owner_id=r.owner_id AND c.recovery_epoch=r.recovery_epoch AND c.admission_hash=r.admission_hash,false)
        FROM app.economy_requests r LEFT JOIN app.economy_commands c ON c.id=r.id
        WHERE r.id=$1 AND r.owner_id=$2 AND r.recovery_epoch=$3`
	if lock {
		query += " FOR UPDATE OF r"
	}
	var result economyRecord
	var raw, hash, receiptBytes []byte
	var stored wire.Admission
	var accepted bool
	err := db.QueryRow(ctx, query, id, owner, epoch).Scan(&raw, &hash, &stored.Fence.OwnerID, &stored.Fence.AssetID, &stored.VariantID,
		&stored.ManifestID, &stored.Fence.AssetGeneration, &stored.Fence.MemoryGeneration, &stored.Fence.OwnerGeneration, &stored.Fence.RecoveryEpoch,
		&result.original, &result.state, &result.due, &receiptBytes, &accepted)
	if err != nil {
		return economyRecord{}, err
	}
	var receipt wire.Receipt
	a := &result.admission
	if json.Unmarshal(raw, a) != nil || json.Unmarshal(receiptBytes, &receipt) != nil || !accepted ||
		!economy.ValidAdmission(*a, epoch) || a.Cancel || a.ID != id || a.Fence.OwnerID != stored.Fence.OwnerID ||
		a.Fence.AssetID != stored.Fence.AssetID || a.VariantID != stored.VariantID || a.ManifestID != stored.ManifestID ||
		a.Fence.AssetGeneration != stored.Fence.AssetGeneration || a.Fence.MemoryGeneration != stored.Fence.MemoryGeneration ||
		a.Fence.OwnerGeneration != stored.Fence.OwnerGeneration || a.Fence.RecoveryEpoch != stored.Fence.RecoveryEpoch {
		return economyRecord{}, fault.New("dependency_unavailable")
	}
	calculated, digest := economy.Hash(*a)
	if !bytes.Equal(calculated, hash) || receipt.ID != id || receipt.AdmissionHash != digest || receipt.ErrorCode != "" {
		return economyRecord{}, fault.New("dependency_unavailable")
	}
	return result, nil
}
