package postgres

import (
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

// InspectRestoredImportFile verifies the logical owner's checkpoint against
// Media's own budget, transfer and physical-object records. No cross-owner SQL.
func InspectRestoredImportFile(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportFileInspection,
	logical wire.ImportFileCheckpoint,
) (wire.ImportFileCheckpoint, error) {
	out := logical
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !i.Valid() || stamp != i.Stamp || logical.Stamp != stamp || logical.WorkflowID != i.Request.ID ||
		logical.ItemKey != i.Request.ItemKey || logical.FileKey != i.Request.FileKey || logical.RequestSHA256 != i.Digest() {
		return out, errors.New("import file checkpoint binding mismatch")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	own, err := archiveReservation(ctx, tx, i.Request.ID)
	if err != nil {
		return out, err
	}
	if own.Workflow != i.Request.Workflow || own.Released ||
		(own.State != "ACTIVE" && own.State != "RETAINED") {
		return out, errors.New("import file workflow mismatch")
	}
	input := archiveio.FileInput(i.Request.File)
	uploadID, assetID, admissionEpoch, _, err := restorearchives.ImportFileRoute(ctx, tx, i.Request)
	if err != nil {
		return out, err
	}
	var storedInput uploads.Input
	var assigned, stagedEpoch *string
	var budgetOwner string
	var closed bool
	err = tx.QueryRow(ctx, `SELECT f.input,f.upload_id::text,b.owner_id::text,b.closed,e.admission_epoch::text
 FROM app.import_budget_files f JOIN app.import_item_budgets b USING(workflow_id,item_key)
 LEFT JOIN app.legacy_import_budget_epochs e ON e.workflow_id=f.workflow_id AND e.item_key=f.item_key AND e.destination_epoch=$4
 WHERE f.workflow_id=$1 AND f.item_key=$2 AND f.file_key=$3`,
		i.Request.ID, i.Request.ItemKey, i.Request.FileKey, admissionEpoch).
		Scan(&storedInput, &assigned, &budgetOwner, &closed, &stagedEpoch)
	budgetFound := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if budgetFound && (closed || storedInput != input || budgetOwner != i.Request.OwnerID) {
		return out, errors.New("import file budget mismatch")
	}
	if logical.Outcome == "UNSEEN" {
		if logical.Historical != nil || logical.Resolution != nil || i.KnownPreparation != nil ||
			assigned != nil {
			return out, errors.New("unseen import file has effects")
		}
		if err = absentImportPhysical(ctx, tx, uploadID, assetID); err != nil {
			return out, err
		}
		return out, restorearchives.SaveImportFile(ctx, tx, i, out)
	}
	p := logical.Historical
	if p == nil || p.Import == nil || !budgetFound ||
		*p.Import != historicalImportRef(i.Request.ImportFileRef, admissionEpoch) ||
		p.Input != input ||
		p.Fence.UploadID != uploadID ||
		p.Fence.AssetID != assetID ||
		p.Fence.OwnerID != i.Request.OwnerID ||
		p.Fence.OwnerGeneration != i.Request.OwnerGeneration ||
		p.Fence.RecoveryEpoch != admissionEpoch {
		return out, errors.New("historical import file admission mismatch")
	}
	requestEpoch := admissionEpoch
	// A file first prepared after the cut has a current fingerprint, even
	// when it uses a reservation admitted before the cut.
	if stagedEpoch != nil && !restorearchives.ImportFileRequestMatches(i.Request, *p, admissionEpoch) {
		requestEpoch = *stagedEpoch
	}
	if !restorearchives.ImportFileRequestMatches(i.Request, *p, requestEpoch) ||
		!restorearchives.ImportFilePreparationMatches(i.KnownPreparation, *p, requestEpoch) {
		return out, errors.New("import file historical payload mismatch")
	}

	var ownResolution wire.AttachmentResolution
	if err = tx.QueryRow(ctx, `SELECT response FROM app.restore_attachments WHERE restore_id=$1 AND asset_id=$2`, stamp.RestoreID, assetID).
		Scan(&ownResolution); err != nil {
		return out, err
	}
	if logical.Resolution == nil || !reflect.DeepEqual(ownResolution, *logical.Resolution) {
		return out, errors.New("import file attachment owners disagree")
	}
	if logical.Outcome != ownResolution.Continuation && logical.Outcome != "REMOVED" {
		return out, errors.New("invalid import file continuation")
	}
	switch logical.Outcome {
	case "RETAINED", "REMOVED", "INTERRUPTED":
	default:
		return out, errors.New("unknown import file outcome")
	}
	if assigned == nil {
		if logical.Outcome == "RETAINED" {
			return out, errors.New("retained file was never assigned")
		}
		if err = absentImportPhysical(ctx, tx, uploadID, assetID); err != nil {
			return out, err
		}
	} else {
		if *assigned != uploadID {
			return out, errors.New("import file transfer assignment changed")
		}
		var valid bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.upload_sessions u JOIN app.physical_assets a ON a.id=u.asset_id
 WHERE u.id=$1 AND u.owner_id=$2 AND a.id=$3 AND a.owner_id=$2 AND a.memory_id=$4 AND a.upload_id=u.id
 AND u.expected_bytes=$5 AND u.expected_sha256=$6 AND u.reservation_settled AND u.storage_id IS NULL
 AND a.recovery_epoch=$7 AND u.preparation_hash=$8 AND u.state IN ('STORED','ABORTED'))`, uploadID, i.Request.OwnerID, assetID, p.Fence.MemoryID, input.Bytes, input.SHA256, stamp.Epoch, preparationDigest(*p)).
			Scan(&valid)
		if err != nil {
			return out, err
		}
		if !valid {
			return out, errors.New("import file physical admission mismatch")
		}
	}
	if logical.Outcome == "RETAINED" && (ownResolution.Terminal || (ownResolution.Result.State != "READY" &&
		!(ownResolution.Result.State == "FAILED" && ownResolution.Result.Descriptor.OriginalAvailable))) {
		return out, errors.New("retained import file has no verified content")
	}
	return out, restorearchives.SaveImportFile(ctx, tx, i, out)
}

func absentImportPhysical(ctx context.Context, tx pgx.Tx, uploadID, assetID string) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.physical_assets WHERE id=$2 OR upload_id=$1)
 OR EXISTS(SELECT 1 FROM app.upload_sessions WHERE id=$1 OR asset_id=$2)
 OR EXISTS(SELECT 1 FROM app.blob_objects WHERE asset_id=$2)`, uploadID, assetID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return errors.New("import file physical effects have no logical admission")
	}
	return nil
}

func preparationDigest(p uploads.Preparation) []byte { h := upload.Digest(p); return h[:] }

func historicalImportRef(ref archives.ImportFileRef, epoch string) archives.ImportFileRef {
	ref.RecoveryEpoch = epoch
	return ref
}
