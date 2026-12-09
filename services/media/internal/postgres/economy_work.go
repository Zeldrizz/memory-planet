package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	attachment "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	"memoryplanet/media/internal/economy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/securetoken"
)

// Caller follows owner -> asset -> request -> job lock order. APPLYING is a
// physical input fence while Memories decides whether reprocessing already won.
func economyWork(ctx context.Context, tx pgx.Tx, job jobs.Job, epoch string) (*economy.Work, bool, error) {
	var tombstone bool
	var ownerGeneration int64
	if err := tx.QueryRow(ctx, `SELECT tombstoned,generation FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, job.OwnerID).
		Scan(&tombstone, &ownerGeneration); err != nil {
		return nil, false, err
	}
	var asset string
	if err := tx.QueryRow(ctx, `SELECT asset_id::text FROM app.economy_requests WHERE id=$1 AND owner_id=$2`, job.AggregateID, job.OwnerID).
		Scan(&asset); err != nil {
		return nil, false, err
	}
	var state, manifest string
	var generation, memoryGeneration int64
	var originalAvailable bool
	if err := tx.QueryRow(ctx, `SELECT state,generation,memory_generation,coalesce(manifest_id::text,''),original_available
        FROM app.physical_assets WHERE id=$1 FOR UPDATE`, asset).
		Scan(&state, &generation, &memoryGeneration, &manifest, &originalAvailable); err != nil {
		return nil, false, err
	}
	work := &economy.Work{}
	var raw []byte
	var due bool
	if err := tx.QueryRow(ctx, `SELECT admission,state,apply_after<=clock_timestamp() FROM app.economy_requests WHERE id=$1 AND recovery_epoch=$2 FOR UPDATE`, job.AggregateID, epoch).
		Scan(&raw, &work.State, &due); err != nil {
		return nil, false, err
	}
	if err := json.Unmarshal(raw, &work.Admission); err != nil {
		return nil, false, err
	}
	if err := jobFence(ctx, tx, job); err != nil {
		return nil, false, err
	}
	a := work.Admission
	valid := !tombstone && ownerGeneration == a.Fence.OwnerGeneration && state == "READY" &&
		generation == a.Fence.AssetGeneration &&
		memoryGeneration <= a.Fence.MemoryGeneration &&
		manifest == a.ManifestID &&
		originalAvailable &&
		due
	return work, valid, nil
}

// Recheck the complete retained manifest under the owner and asset locks.
// Public PENDING is a presentation state, not evidence that copies remain valid.
func economySuitable(ctx context.Context, tx pgx.Tx, a wire.Admission) error {
	p, suitable, err := economySnapshot(ctx, tx, wire.Query{Logical: attachment.LogicalStatus{
		Fence: a.Fence, State: "READY", Version: a.Version,
	}})
	if err != nil {
		return err
	}
	if !suitable || p.VariantID != a.VariantID {
		return fault.New("state_conflict")
	}
	return nil
}

func retainedCopies(ctx context.Context, db Database, asset, manifest string) ([]economy.Copy, error) {
	rows, err := db.Query(
		ctx,
		`SELECT b.object_key,b.sha256,b.actual_bytes FROM app.physical_variants v JOIN app.blob_objects b ON b.id=v.blob_id
        WHERE v.asset_id=$1 AND v.manifest_id=$2 AND v.metadata_sanitized AND b.state='AVAILABLE'
        AND b.sha256=v.sha256 AND b.actual_bytes=v.bytes
        AND NOT EXISTS(SELECT 1 FROM app.physical_variants x JOIN app.blob_objects xb ON xb.id=x.blob_id
            WHERE x.asset_id=$1 AND x.manifest_id=$2 AND (NOT x.metadata_sanitized OR xb.state<>'AVAILABLE'
                OR xb.sha256 IS NULL OR xb.sha256<>x.sha256 OR xb.actual_bytes IS NULL OR xb.actual_bytes<>x.bytes OR xb.actual_bytes<=0))
        ORDER BY v.id`,
		asset,
		manifest,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var copies []economy.Copy
	for rows.Next() {
		var c economy.Copy
		if err = rows.Scan(&c.Key, &c.SHA256, &c.Bytes); err != nil {
			return nil, err
		}
		copies = append(copies, c)
	}
	return copies, rows.Err()
}
func (s *Store) EconomyWork(ctx context.Context, job jobs.Job) (*economy.Work, error) {
	var out *economy.Work
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		work, valid, err := economyWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if work.State != "PENDING" && work.State != "APPLYING" {
			return nil
		}
		if !valid {
			_, err = tx.Exec(
				ctx,
				`UPDATE app.economy_requests SET state='FAILED',error_code='asset_changed',updated_at=now() WHERE id=$1`,
				job.AggregateID,
			)
			return err
		}
		a := work.Admission
		work.Copies, err = retainedCopies(ctx, tx, a.Fence.AssetID, a.ManifestID)
		if err != nil {
			return err
		}
		out = work
		return nil
	})
	return out, err
}
func (s *Store) BeginEconomyApply(ctx context.Context, job jobs.Job) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		work, valid, err := economyWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if !valid || (work.State != "PENDING" && work.State != "APPLYING") {
			return fault.New("state_conflict")
		}
		if err = economySuitable(ctx, tx, work.Admission); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.economy_requests SET state='APPLYING',updated_at=now() WHERE id=$1`,
			job.AggregateID,
		)
		return err
	})
}
func (s *Store) EconomyApplication(ctx context.Context, owner, id string) (wire.Application, error) {
	var out wire.Application
	var raw []byte
	err := s.Pool.QueryRow(ctx, `SELECT admission,state FROM app.economy_requests WHERE id=$1 AND owner_id=$3 AND state='APPLYING' AND recovery_epoch=$2`, id, s.Epoch, owner).
		Scan(&raw, &out.State)
	if err != nil {
		return out, Translate(err)
	}
	err = json.Unmarshal(raw, &out.Admission)
	return out, err
}
func (s *Store) FailEconomy(ctx context.Context, job jobs.Job, code string) error {
	if code != "asset_changed" && code != "retained_copy_integrity_failed" {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		work, _, err := economyWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if work.State != "PENDING" && work.State != "APPLYING" {
			return nil
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.economy_requests SET state='FAILED',error_code=$2,updated_at=now() WHERE id=$1`,
			job.AggregateID,
			code,
		)
		return err
	})
}

func (s *Store) FinishEconomyApply(
	ctx context.Context,
	job jobs.Job,
	approval wire.Approval,
	keys securetoken.Keyring,
) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		work, valid, err := economyWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		_, hash := economy.Hash(work.Admission)
		if !approval.Accepted || approval.ID != job.AggregateID || approval.AdmissionHash != hash {
			return fault.New("state_conflict")
		}
		if work.State == "APPLIED" {
			return nil
		}
		if !valid || work.State != "APPLYING" {
			return fault.New("state_conflict")
		}
		a := work.Admission
		if err = economySuitable(ctx, tx, a); err != nil {
			return err
		}
		var original string
		if err = tx.QueryRow(ctx, `SELECT original_blob_id::text FROM app.economy_requests WHERE id=$1`, job.AggregateID).
			Scan(&original); err != nil {
			return err
		}
		intent, err := privacyIntent(ctx, tx, keys, job.OwnerID, "MEDIA_ORIGINAL_PURGE", map[string]string{
			"asset_id":           a.Fence.AssetID,
			"original_blob_id":   original,
			"variant_id":         a.VariantID,
			"manifest_id":        a.ManifestID,
			"economy_request_id": a.ID,
		})
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET economy_variant_id=$2,original_available=false,source_quality='OPTIMIZED',
            memory_generation=$3,revision=revision+1,updated_at=now() WHERE id=$1`,
			a.Fence.AssetID,
			a.VariantID,
			a.Fence.MemoryGeneration,
		); err != nil {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='RETIRED',retirement_id=$2 WHERE id=$1 AND state='AVAILABLE'`,
			original,
			a.ID,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.economy_requests SET state='APPLIED',privacy_intent_id=$2,updated_at=now() WHERE id=$1`,
			a.ID,
			intent,
		); err != nil {
			return err
		}
		return enqueueResult(ctx, tx, a.Fence.AssetID)
	})
}
