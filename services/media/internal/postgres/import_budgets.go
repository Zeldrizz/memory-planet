package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	recoverywire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// All files for one item are admitted atomically before Memories creates the
// destination memory. This is ordinary quota, separate from temporary ZIP space.
func (s *Store) ReserveImportItem(
	ctx context.Context,
	q wire.ImportBudgetRequest,
	status identity.AccountStatus,
) (wire.ImportBudgetReceipt, error) {
	out := wire.ImportBudgetReceipt{Workflow: q.Workflow, ItemKey: q.ItemKey}
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	total, err := archiveio.ValidateBudget(q)
	if err != nil {
		return out, err
	}
	raw, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	hash := sha256.Sum256(raw)
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, q.Workflow, status); err != nil {
			return err
		}
		var previous []byte
		err := tx.QueryRow(ctx, `SELECT request_hash,reserved_bytes,remaining_bytes,closed FROM app.import_item_budgets
   WHERE workflow_id=$1 AND item_key=$2 FOR UPDATE`, q.ID, q.ItemKey).
			Scan(&previous, &out.Bytes, &out.Remaining, &out.Closed)
		if err == nil {
			valid, err := importBudgetHashMatches(ctx, tx, q, previous)
			if err != nil {
				return err
			}
			if !valid {
				return fault.New("idempotency_conflict")
			}
			if out.Closed {
				return fault.New("state_conflict")
			}
			return replenishRestoredImportBudget(ctx, tx, q, &out)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes+$2,version=version+1,updated_at=now()
   WHERE owner_id=$1 AND ($2=0 OR committed_bytes+reserved_bytes+$2<=limit_bytes)`,
			q.OwnerID,
			total,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("quota_exceeded")
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.import_item_budgets(workflow_id,item_key,owner_id,request_hash,reserved_bytes,remaining_bytes)
   VALUES($1,$2,$3,$4,$5,$5)`,
			q.ID,
			q.ItemKey,
			q.OwnerID,
			hash[:],
			total,
		); err != nil {
			return err
		}
		for _, file := range q.Files {
			input := archiveio.FileInput(file)
			encoded, err := json.Marshal(input)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.import_budget_files(workflow_id,item_key,file_key,input,reservation_bytes)
    VALUES($1,$2,$3,$4,$5)`,
				q.ID,
				q.ItemKey,
				file.Key,
				encoded,
				upload.Reservation(input),
			); err != nil {
				return err
			}
		}
		out.Bytes = total
		out.Remaining = total
		return nil
	})
	return out, err
}

// The normal upload reservation takes ownership of these bytes in the same
// transaction as asset creation. It never increments storage_accounts twice.
func consumeImportBudget(ctx context.Context, tx pgx.Tx, in uploads.Preparation) error {
	ref := in.Import
	if ref == nil {
		return fault.New("state_conflict")
	}
	var route recoverywire.ImportFileContinuation
	err := tx.QueryRow(ctx, `SELECT record FROM app.import_file_continuations WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3 AND destination_epoch=$4 AND activated`, ref.ID, ref.ItemKey, ref.FileKey, ref.RecoveryEpoch).
		Scan(&route)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if err == nil &&
		(route.Destination() != ref.Workflow || route.UploadID != in.Fence.UploadID || route.AssetID != in.Fence.AssetID ||
			(route.Outcome != "UNSEEN" && route.Outcome != "INTERRUPTED")) {
		return fault.New("state_conflict")
	}
	var closed bool
	var remaining int64
	if err := tx.QueryRow(ctx, `SELECT closed,remaining_bytes FROM app.import_item_budgets
  WHERE workflow_id=$1 AND item_key=$2 AND owner_id=$3 FOR UPDATE`, ref.ID, ref.ItemKey, ref.OwnerID).Scan(&closed, &remaining); err != nil {
		return err
	}
	if closed {
		return fault.New("state_conflict")
	}
	var encoded []byte
	var cost int64
	var assigned *string
	if err := tx.QueryRow(ctx, `SELECT input,reservation_bytes,upload_id::text FROM app.import_budget_files
  WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3 FOR UPDATE`, ref.ID, ref.ItemKey, ref.FileKey).Scan(&encoded, &cost, &assigned); err != nil {
		return err
	}
	var input uploads.Input
	if json.Unmarshal(encoded, &input) != nil || input != in.Input || cost != upload.Reservation(in.Input) {
		return fault.New("idempotency_conflict")
	}
	if assigned != nil {
		return fault.New("state_conflict")
	}
	if cost > remaining {
		return fault.New("state_conflict")
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.import_budget_files SET upload_id=$4 WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`,
		ref.ID,
		ref.ItemKey,
		ref.FileKey,
		in.Fence.UploadID,
	); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.import_item_budgets SET remaining_bytes=remaining_bytes-$3
  WHERE workflow_id=$1 AND item_key=$2`, ref.ID, ref.ItemKey, cost)
	return err
}

// Unassigned bytes have no object obligation and can be returned immediately.
// Consumed bytes stay with each ordinary upload until its own physical cleanup.
func closeImportBudgets(ctx context.Context, tx pgx.Tx, owner string, id *string) error {
	_, err := tx.Exec(ctx, `WITH selected AS (
  SELECT workflow_id,item_key,remaining_bytes FROM app.import_item_budgets
  WHERE owner_id=$2 AND ($1::uuid IS NULL OR workflow_id=$1) AND NOT closed
  ORDER BY workflow_id,item_key LIMIT 100 FOR UPDATE
 ), closed AS (
  UPDATE app.import_item_budgets b SET closed=true,remaining_bytes=0 FROM selected s
  WHERE b.workflow_id=s.workflow_id AND b.item_key=s.item_key RETURNING s.remaining_bytes)
 UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes-coalesce((SELECT sum(remaining_bytes) FROM closed),0),
  version=version+1,updated_at=now() WHERE owner_id=$2 AND EXISTS(SELECT 1 FROM closed)`, id, owner)
	if err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.import_budget_files SET input='{}' WHERE (workflow_id,item_key,file_key) IN(
  SELECT f.workflow_id,f.item_key,f.file_key FROM app.import_budget_files f JOIN app.import_item_budgets b USING(workflow_id,item_key)
  WHERE b.owner_id=$2 AND ($1::uuid IS NULL OR f.workflow_id=$1) AND b.closed AND f.input<>'{}'::jsonb
  ORDER BY f.workflow_id,f.item_key,f.file_key LIMIT 100)`,
		id,
		owner,
	)
	return err
}
