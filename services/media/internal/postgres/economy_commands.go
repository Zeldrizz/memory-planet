package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	attachment "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/economy"
	"memoryplanet/platform/fault"
)

func (s *Store) ApplyEconomyCommand(
	ctx context.Context,
	admission wire.Admission,
	status identity.AccountStatus,
) (wire.Receipt, error) {
	hash, digest := economy.Hash(admission)
	out := wire.Receipt{ID: admission.ID, AdmissionHash: digest}
	if !economy.ValidAdmission(admission, s.Epoch) || status.ID != admission.Fence.OwnerID {
		return out, fault.New("invalid_request")
	}
	f := admission.Fence
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var generation int64
		var tombstone bool
		if err := tx.QueryRow(ctx, `SELECT generation,tombstoned FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, f.OwnerID).
			Scan(&generation, &tombstone); err != nil {
			return err
		}
		var previous, receipt []byte
		err := tx.QueryRow(ctx, `SELECT admission_hash,receipt FROM app.economy_commands WHERE id=$1 AND recovery_epoch=$2`, admission.ID, s.Epoch).
			Scan(&previous, &receipt)
		if err == nil {
			if !bytes.Equal(previous, hash) {
				return fault.New("idempotency_conflict")
			}
			return json.Unmarshal(receipt, &out)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if tombstone || generation != f.OwnerGeneration || status.State != "ACTIVE" ||
			status.Generation != generation {
			out.ErrorCode = "state_conflict"
		} else {
			if err = lockAccount(ctx, tx, status); err != nil {
				return err
			}
			out.ErrorCode, err = s.changeEconomy(ctx, tx, admission)
			if err != nil {
				return err
			}
		}
		data, err := json.Marshal(out)
		if err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.economy_commands(id,owner_id,admission_hash,receipt,recovery_epoch) VALUES($1,$2,$3,$4,$5)`,
			admission.ID,
			f.OwnerID,
			hash,
			data,
			s.Epoch,
		)
		return err
	})
	return out, err
}
func (s *Store) changeEconomy(ctx context.Context, tx pgx.Tx, admission wire.Admission) (string, error) {
	f := admission.Fence
	var original, manifest string
	var generation, memoryGeneration int64
	err := tx.QueryRow(ctx, `SELECT original_blob_id::text,coalesce(manifest_id::text,''),generation,memory_generation
        FROM app.physical_assets WHERE id=$1 AND owner_id=$2 AND upload_id=$3 AND memory_id=$4
        AND owner_generation=$5 AND recovery_epoch=$6 AND state='READY' AND original_available FOR UPDATE`,
		f.AssetID, f.OwnerID, f.UploadID, f.MemoryID, f.OwnerGeneration, f.RecoveryEpoch).
		Scan(&original, &manifest, &generation, &memoryGeneration)
	if errors.Is(err, pgx.ErrNoRows) {
		return "state_conflict", nil
	}
	if err != nil {
		return "", err
	}
	if generation != f.AssetGeneration || memoryGeneration > f.MemoryGeneration ||
		manifest != admission.ManifestID {
		return "state_conflict", nil
	}
	if admission.Cancel {
		tag, err := tx.Exec(ctx, `UPDATE app.economy_requests SET state='CANCELLED',updated_at=now()
            WHERE asset_id=$1 AND state='PENDING' AND generation=$2 AND memory_generation<=$3`, f.AssetID, f.AssetGeneration, f.MemoryGeneration)
		if err != nil {
			return "", err
		}
		if tag.RowsAffected() != 1 {
			return "state_conflict", nil
		}
		return "", nil
	}
	preview, err := readEconomy(
		ctx,
		tx,
		wire.Query{Logical: attachment.LogicalStatus{Fence: f, State: "READY", Version: admission.Version}},
	)
	if err != nil {
		return "", err
	}
	if !preview.Eligible || preview.VariantID != admission.VariantID {
		return "state_conflict", nil
	}
	raw, _ := json.Marshal(admission)
	hash, _ := economy.Hash(admission)
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.economy_requests(id,owner_id,asset_id,admission,admission_hash,variant_id,original_blob_id,manifest_id,
        generation,memory_generation,owner_generation,recovery_epoch) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		admission.ID,
		f.OwnerID,
		f.AssetID,
		raw,
		hash,
		admission.VariantID,
		original,
		manifest,
		f.AssetGeneration,
		f.MemoryGeneration,
		f.OwnerGeneration,
		f.RecoveryEpoch,
	)
	if err != nil {
		return "", err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key,max_attempts,available_at)
        SELECT owner_id,'MEDIA_ECONOMY','economy',id,generation,'economy:'||id::text,2147483647,apply_after
        FROM app.economy_requests WHERE id=$1`,
		admission.ID,
	)
	return "", err
}
