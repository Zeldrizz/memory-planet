package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func (s *Store) ApplyImport(
	ctx context.Context,
	c workflow.Command,
	status identity.AccountStatus,
	id string,
) error {
	if !workflow.ValidID(id) || c.OwnerID != status.ID || len(c.Key) < 1 || len(c.Key) > 128 ||
		len(c.Hash) != 32 {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var own string
		if err := tx.QueryRow(ctx, `SELECT id::text FROM app.workflows WHERE id=$1 AND owner_id=$2 AND kind='IMPORT' AND admitted`, id, status.ID).
			Scan(&own); err != nil {
			return err
		}
		current, err := readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
		if err != nil {
			return err
		}
		var priorID string
		var priorHash []byte
		err = tx.QueryRow(ctx, `SELECT workflow_id::text,request_hash FROM app.request_receipts
   WHERE owner_id=$1 AND scope='import-apply' AND key=$2`, status.ID, c.Key).Scan(&priorID, &priorHash)
		if err == nil {
			if priorID != id || !bytes.Equal(priorHash, c.Hash) {
				return fault.New("idempotency_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if current.Closed || !current.ExpiresAt.After(time.Now()) {
			return fault.New("state_conflict")
		}
		if current.State != "READY_TO_APPLY" && current.State != "PARTIAL" && current.State != "APPLYING" &&
			current.State != "COMPLETED" {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.request_receipts(owner_id,scope,key,request_hash,workflow_id)
   VALUES($1,'import-apply',$2,$3,$4)`,
			status.ID,
			c.Key,
			c.Hash,
			id,
		); err != nil {
			return err
		}
		if current.State == "APPLYING" || current.State == "COMPLETED" {
			return nil
		}
		// Workflow generation is a terminal fence, not a retry counter. Keeping it
		// stable lets already admitted file receipts survive a PARTIAL retry.
		_, err = tx.Exec(ctx, `UPDATE app.workflows SET state='APPLYING',phase='IMPORT_APPLY',checkpoint=0,
   apply_round=apply_round+1,version=version+1,error_code=NULL,lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now() WHERE id=$1`, id)
		if err != nil {
			return err
		}
		return audit(ctx, tx, status.ID, "import.apply_requested", "import", id, current.Generation)
	})
}
func (s *Store) ImportLibrarySnapshot(ctx context.Context, j workflow.Lease) (format.Library, error) {
	var out format.Library
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		var raw []byte
		if err := tx.QueryRow(ctx, `SELECT library FROM app.workflows WHERE id=$1`, j.ID).
			Scan(&raw); err != nil {
			return err
		}
		if json.Unmarshal(raw, &out) != nil || out.Validate() != nil {
			return fault.New("invalid_archive")
		}
		return nil
	})
	return out, err
}
func (s *Store) ImportApplyPage(ctx context.Context, j workflow.Lease, after int64) ([]format.Item, error) {
	out := []format.Item{}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		rows, err := tx.Query(
			ctx,
			`SELECT source_snapshot FROM app.import_items WHERE workflow_id=$1 AND ordinal>$2 ORDER BY ordinal LIMIT 1`,
			j.ID,
			after,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			var item format.Item
			if err = rows.Scan(&raw); err != nil {
				return err
			}
			if json.Unmarshal(raw, &item) != nil {
				return fault.New("invalid_archive")
			}
			out = append(out, item)
		}
		return rows.Err()
	})
	return out, err
}
func (s *Store) ImportItemApplied(ctx context.Context, j workflow.Lease, key string) (bool, error) {
	var applied bool
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT state='APPLIED' FROM app.import_items WHERE workflow_id=$1 AND source_key=$2`, j.ID, key).
			Scan(&applied)
	})
	return applied, err
}

func (s *Store) ImportMemoryMapped(
	ctx context.Context,
	j workflow.Lease,
	key string,
	receipt wire.ImportMemoryReceipt,
) error {
	if receipt.Workflow != j.Workflow || receipt.Key != key || !workflow.ValidID(receipt.MemoryID) ||
		receipt.MemoryGeneration < 1 {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE app.import_items SET memory_id=$3,state='APPLYING'
   WHERE workflow_id=$1 AND source_key=$2 AND (memory_id IS NULL OR memory_id=$3) AND state<>'APPLIED'`, j.ID, key, receipt.MemoryID)
		if err == nil && tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return err
	})
}

// ImportFileDelivered reads a durable transfer outcome under the current lease.
// It deliberately does not ask whether the user has since removed the asset.
func (s *Store) ImportFileDelivered(
	ctx context.Context,
	j workflow.Lease,
	itemKey, fileKey string,
) (bool, error) {
	var delivered bool
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.import_item_files
 WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3 AND stored)`, j.ID, itemKey, fileKey).Scan(&delivered)
	})
	return delivered, err
}

func (s *Store) ImportFileMapped(
	ctx context.Context,
	j workflow.Lease,
	itemKey, fileKey string,
	preparation uploads.Preparation,
) error {
	ref := preparation.Import
	if ref == nil || ref.Workflow != j.Workflow || ref.ItemKey != itemKey || ref.FileKey != fileKey {
		return fault.New("state_conflict")
	}
	raw, err := json.Marshal(preparation)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		var memoryID string
		if err := tx.QueryRow(ctx, `SELECT memory_id::text FROM app.import_items WHERE workflow_id=$1 AND source_key=$2`, j.ID, itemKey).
			Scan(&memoryID); err != nil {
			return err
		}
		if memoryID != preparation.Fence.MemoryID {
			return fault.New("state_conflict")
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.import_item_files(workflow_id,item_key,file_key,upload_id,asset_id,memory_id,preparation)
   VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(workflow_id,item_key,file_key) DO NOTHING`,
			j.ID,
			itemKey,
			fileKey,
			preparation.Fence.UploadID,
			preparation.Fence.AssetID,
			memoryID,
			raw,
		); err != nil {
			return err
		}
		var matches bool
		if err := tx.QueryRow(ctx, `SELECT preparation=$4::jsonb FROM app.import_item_files WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`, j.ID, itemKey, fileKey, raw).
			Scan(&matches); err != nil {
			return err
		}
		if !matches {
			return fault.New("idempotency_conflict")
		}
		return nil
	})
}

func (s *Store) ImportFileStored(
	ctx context.Context,
	j workflow.Lease,
	itemKey, fileKey, uploadID, assetID string,
) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.import_item_files SET stored=true WHERE workflow_id=$1 AND item_key=$2
   AND file_key=$3 AND upload_id=$4 AND asset_id=$5`,
			j.ID,
			itemKey,
			fileKey,
			uploadID,
			assetID,
		)
		if err == nil && tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return err
	})
}

func (s *Store) ImportItemFinished(
	ctx context.Context,
	j workflow.Lease,
	key, code string,
	ordinal int64,
) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, err := s.lockImportApply(ctx, tx, j)
		if err != nil {
			return err
		}
		if ordinal != current.Checkpoint+1 {
			return fault.New("state_conflict")
		}
		var done bool
		if err = tx.QueryRow(ctx, `SELECT state='APPLIED' FROM app.import_items WHERE workflow_id=$1 AND source_key=$2 AND ordinal=$3`, j.ID, key, ordinal).
			Scan(&done); err != nil {
			return err
		}
		if !done {
			if code == "" {
				var valid bool
				if err = tx.QueryRow(ctx, `SELECT memory_id IS NOT NULL
     AND jsonb_array_length(coalesce(nullif(source_snapshot->'files','null'::jsonb),'[]'::jsonb))=(SELECT count(*) FROM app.import_item_files f WHERE f.workflow_id=i.workflow_id AND f.item_key=i.source_key AND stored)
     FROM app.import_items i WHERE workflow_id=$1 AND source_key=$2`, j.ID, key).Scan(&valid); err != nil {
					return err
				}
				if !valid {
					return fault.New("state_conflict")
				}
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.import_items SET state=CASE WHEN $3='' THEN 'APPLIED' ELSE 'FAILED' END,
    error_code=nullif($3,''),applied_round=(SELECT apply_round FROM app.workflows WHERE id=$1) WHERE workflow_id=$1 AND source_key=$2`,
				j.ID,
				key,
				code,
			); err != nil {
				return err
			}
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET checkpoint=$2,updated_at=now() WHERE id=$1`,
			j.ID,
			ordinal,
		)
		return err
	})
}
func (s *Store) ImportApplyFinished(ctx context.Context, j workflow.Lease) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, err := s.lockImportApply(ctx, tx, j)
		if err != nil {
			return err
		}
		var total, applied, failed int64
		if err = tx.QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE state='APPLIED'),count(*) FILTER(WHERE state='FAILED') FROM app.import_items WHERE workflow_id=$1`, j.ID).
			Scan(&total, &applied, &failed); err != nil {
			return err
		}
		if current.Checkpoint != total || applied+failed != total {
			return fault.New("state_conflict")
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET state=CASE WHEN $3>0 THEN 'PARTIAL' ELSE 'COMPLETED' END,
   counts=counts||jsonb_build_object('applied',$2::bigint,'failed',$3::bigint),phase='IMPORT_RETAIN',version=version+1,
   lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now() WHERE id=$1`,
			j.ID,
			applied,
			failed,
		)
		if err != nil {
			return err
		}
		return audit(ctx, tx, j.OwnerID, "import.applied", "import", j.ID, j.Generation)
	})
}
func (s *Store) ImportRetained(ctx context.Context, j workflow.Lease, receipt wire.CloseReceipt) error {
	if j.Kind != "IMPORT" || j.Phase != "IMPORT_RETAIN" || receipt.Workflow != j.Workflow || receipt.Closed ||
		!receipt.Complete {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET phase='IMPORT_IDLE',lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
			j.ID,
		)
		return err
	})
}

func (s *Store) lockImportApply(ctx context.Context, tx pgx.Tx, j workflow.Lease) (workflow.Record, error) {
	if j.Kind != "IMPORT" || j.Phase != "IMPORT_APPLY" || j.Closed {
		return workflow.Record{}, fault.New("state_conflict")
	}
	return s.lockLease(ctx, tx, j)
}

// Source ZIP, extracted originals and strictly bounded normalized metadata
// coexist during apply. Temporary object capacity alone does not reserve disk.
func (s *Store) ImportScratchBytes(ctx context.Context, j workflow.Lease) (int64, error) {
	var out int64
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockImportApply(ctx, tx, j); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT reservation_bytes+(counts->>'original_bytes')::bigint+$2 FROM app.workflows WHERE id=$1`, j.ID, format.MaxManifestBytes+(32<<20)).
			Scan(&out)
	})
	return out, err
}
