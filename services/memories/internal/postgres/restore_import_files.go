package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

func InspectRestoredImportFile(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportFileInspection,
) (wire.ImportFileCheckpoint, error) {
	out := wire.ImportFileCheckpoint{Stamp: i.Stamp, WorkflowID: i.Request.ID, ItemKey: i.Request.ItemKey,
		FileKey: i.Request.FileKey, RequestSHA256: i.Digest(), Outcome: "UNSEEN"}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !i.Valid() || stamp != i.Stamp {
		return out, errors.New("invalid import file inspection")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	if err = inspectImportFence(ctx, tx, i.Request.Workflow); err != nil {
		return out, err
	}
	input, err := imports.FileInput(i.Request)
	if err != nil {
		return out, err
	}
	uploadID, assetID, admissionEpoch, _, err := restorearchives.ImportFileRoute(ctx, tx, i.Request)
	if err != nil {
		return out, err
	}
	var p uploads.Preparation
	err = tx.QueryRow(ctx, `SELECT preparation FROM app.upload_sagas WHERE id=$1 AND owner_id=$2 AND asset_id=$3`, uploadID, i.Request.OwnerID, assetID).
		Scan(&p)
	if errors.Is(err, pgx.ErrNoRows) {
		var orphan bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.upload_sagas WHERE id=$1 OR asset_id=$2)
 OR EXISTS(SELECT 1 FROM app.attachment_slots WHERE id=$2 OR upload_session_id=$1)`, uploadID, assetID).Scan(&orphan); err != nil {
			return out, err
		}
		if orphan || i.KnownPreparation != nil {
			return out, errors.New("import file lacks its admission receipt")
		}
		return out, restorearchives.SaveImportFile(ctx, tx, i, out)
	}
	if err != nil {
		return out, err
	}
	historicalRequest := i.Request
	historicalRequest.RecoveryEpoch = admissionEpoch
	raw, err := json.Marshal(historicalRequest)
	if err != nil {
		return out, err
	}
	hash := sha256.Sum256(raw)
	if p.Import == nil || *p.Import != historicalImportRef(i.Request.ImportFileRef, admissionEpoch) ||
		p.Input != input ||
		!bytes.Equal(p.RequestHash, hash[:]) ||
		p.Fence.UploadID != uploadID ||
		p.Fence.AssetID != assetID ||
		p.Fence.OwnerID != i.Request.OwnerID ||
		p.Fence.OwnerGeneration != i.Request.OwnerGeneration ||
		p.Fence.RecoveryEpoch != admissionEpoch ||
		(i.KnownPreparation != nil && !reflect.DeepEqual(*i.KnownPreparation, p)) {
		return out, errors.New("import file admission mismatch")
	}
	var memory string
	var admitted, current int64
	var state string
	err = tx.QueryRow(ctx, `SELECT r.memory_id::text,r.memory_generation,m.lifecycle_generation,m.state FROM app.import_memory_receipts r
 JOIN app.memories m ON m.id=r.memory_id AND m.owner_id=$3 WHERE r.workflow_id=$1 AND r.source_key=$2`, i.Request.ID, i.Request.ItemKey, i.Request.OwnerID).
		Scan(&memory, &admitted, &current, &state)
	if err != nil {
		return out, err
	}
	if p.Fence.MemoryID != memory || p.Fence.MemoryGeneration != admitted || current < admitted {
		return out, errors.New("import file memory binding mismatch")
	}
	var resolution wire.AttachmentResolution
	err = tx.QueryRow(ctx, `SELECT response FROM app.restore_attachments WHERE restore_id=$1 AND asset_id=$2`, stamp.RestoreID, assetID).
		Scan(&resolution)
	if err != nil {
		return out, err
	}
	f := resolution.Result.Fence
	if resolution.Stamp != stamp || f.OwnerID != i.Request.OwnerID || f.UploadID != uploadID ||
		f.MemoryID != memory ||
		f.OwnerGeneration != i.Request.OwnerGeneration ||
		f.MemoryGeneration != current ||
		f.AssetGeneration <= p.Fence.AssetGeneration {
		return out, errors.New("import file attachment agreement mismatch")
	}
	switch resolution.Continuation {
	case "RETAINED", "INTERRUPTED", "REMOVED":
		out.Outcome = resolution.Continuation
	default:
		return out, errors.New("import file continuation provenance missing")
	}
	if current != admitted || (state != "DRAFT" && state != "PUBLISHED") {
		out.Outcome = "REMOVED"
	}
	out.Historical = &p
	out.Resolution = &resolution
	return out, restorearchives.SaveImportFile(ctx, tx, i, out)
}

func inspectImportFence(ctx context.Context, tx pgx.Tx, w archives.Workflow) error {
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.subjects WHERE id=$1 AND generation=$2 AND NOT tombstoned
 AND state NOT IN ('DELETING','DELETED'))`, w.OwnerID, w.OwnerGeneration).
		Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return errors.New("import checkpoint owner is not current")
	}
	var own archives.Workflow
	var closed bool
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,closed
 FROM app.import_workflows WHERE id=$1 FOR UPDATE`, w.ID).
		Scan(&own.ID, &own.OwnerID, &own.Generation, &own.OwnerGeneration, &own.RecoveryEpoch, &closed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	own.Kind = "IMPORT"
	if closed || own != w {
		return errors.New("import checkpoint workflow mismatch")
	}
	return nil
}

func historicalImportRef(ref archives.ImportFileRef, epoch string) archives.ImportFileRef {
	ref.RecoveryEpoch = epoch
	return ref
}
