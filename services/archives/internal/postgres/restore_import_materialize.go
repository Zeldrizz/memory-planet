package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// The source request hash is retained beside the resulting canonical hash.
// Repeating a materialization validates the actual canonical mapping again.
func importCheckpointMaterialized(ctx context.Context, tx pgx.Tx, e wire.ImportCatalogEntry) (bool, error) {
	var hash *string
	err := tx.QueryRow(ctx, `SELECT materialized_hash FROM app.restore_import_checkpoints WHERE restore_id=$1 AND cursor=$2`, e.Stamp.RestoreID, e.Cursor).
		Scan(&hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if hash == nil {
		return false, nil
	}
	if *hash != e.Digest() {
		return false, errors.New("materialized import checkpoint changed")
	}
	return true, nil
}
func MaterializeRestoredImportCheckpoint(ctx context.Context, tx pgx.Tx, in wire.ImportCatalogCommand) error {
	if in.Entry == nil {
		return errors.New("canonical import checkpoint missing")
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if stamp != in.Entry.Stamp {
		return errors.New("import materialization stamp changed")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return err
	}
	var originalHash, resultHash string
	var materializedHash *string
	err = tx.QueryRow(ctx, `SELECT entry_hash,result_hash,materialized_hash FROM app.restore_import_checkpoints WHERE restore_id=$1 AND cursor=$2`, stamp.RestoreID, in.Entry.Cursor).
		Scan(&originalHash, &resultHash, &materializedHash)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if err == nil && materializedHash != nil {
		var result any = in.Memory
		if in.Entry.File != nil {
			if in.LogicalFile == nil || !reflect.DeepEqual(in.LogicalFile, in.PhysicalFile) {
				return errors.New("materialization participants changed")
			}
			result = in.LogicalFile
		}
		raw, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if originalHash != in.Entry.Digest() || privacy.HexHash(raw) != resultHash {
			return errors.New("materialization request changed")
		}
		cursor, err := parseImportCatalogCursor(in.Entry.Cursor)
		if err != nil {
			return err
		}
		current, err := restoreImportCatalogEntry(ctx, tx, stamp, cursor)
		if err != nil {
			return err
		}
		_, err = importCheckpointMaterialized(ctx, tx, current)
		return err
	}
	// This recomputes canonical source and authenticates both participant results.
	if err := AcknowledgeRestoredImportCheckpoint(ctx, tx, in); err != nil {
		return err
	}
	e := *in.Entry
	already, err := importCheckpointMaterialized(ctx, tx, e)
	if err != nil {
		return err
	}
	if already {
		return nil
	}
	if e.Memory != nil {
		c := in.Memory
		if c.Outcome != "UNSEEN" {
			tag, err := tx.Exec(
				ctx,
				`UPDATE app.import_items SET memory_id=$3 WHERE workflow_id=$1 AND source_key=$2 AND (memory_id IS NULL OR memory_id=$3)`,
				e.Workflow.ID,
				e.Memory.Request.Key,
				c.MemoryID,
			)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errors.New("memory mapping changed")
			}
		}
	} else {
		c := in.LogicalFile
		if (c.Outcome == "UNSEEN" || c.Outcome == "INTERRUPTED") && e.ItemState == "APPLIED" {
			return errors.New("completed item lost its transferred file")
		}
		if c.Outcome == "RETAINED" || c.Outcome == "REMOVED" {
			if c.Historical == nil {
				return errors.New("historical mapping missing")
			}
			p := *c.Historical
			// Preserve the original canonical receipt and its checkpoint digest.
			if e.File.KnownPreparation != nil {
				p = *e.File.KnownPreparation
			}
			stored := c.Outcome == "RETAINED" || e.Stored
			raw, err := json.Marshal(p)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(
				ctx,
				`INSERT INTO app.import_item_files(workflow_id,item_key,file_key,upload_id,asset_id,memory_id,preparation,stored)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(workflow_id,item_key,file_key) DO UPDATE SET stored=excluded.stored
 WHERE app.import_item_files.preparation=excluded.preparation AND app.import_item_files.upload_id=excluded.upload_id
 AND app.import_item_files.asset_id=excluded.asset_id AND app.import_item_files.memory_id=excluded.memory_id`,
				e.Workflow.ID,
				e.File.Request.ItemKey,
				e.File.Request.FileKey,
				p.Fence.UploadID,
				p.Fence.AssetID,
				p.Fence.MemoryID,
				raw,
				stored,
			)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errors.New("file mapping changed")
			}
		} else if c.Outcome == "INTERRUPTED" {
			if _, err := tx.Exec(
				ctx,
				`DELETE FROM app.import_item_files WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`,
				e.Workflow.ID,
				e.File.Request.ItemKey,
				e.File.Request.FileKey,
			); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.import_file_continuations SET activated=true WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3 AND file_key=$4`,
			e.Stamp.RestoreID,
			e.Workflow.ID,
			e.File.Request.ItemKey,
			e.File.Request.FileKey,
		); err != nil {
			return err
		}
	}
	cursor, err := parseImportCatalogCursor(e.Cursor)
	if err != nil {
		return err
	}
	current, err := restoreImportCatalogEntry(ctx, tx, e.Stamp, cursor)
	if err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_import_checkpoints SET materialized_hash=$3 WHERE restore_id=$1 AND cursor=$2`,
		e.Stamp.RestoreID,
		e.Cursor,
		current.Digest(),
	)
	return err
}
