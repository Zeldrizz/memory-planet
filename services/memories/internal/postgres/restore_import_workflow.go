package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

func ResumeRestoredImport(
	ctx context.Context,
	tx pgx.Tx,
	c wire.ImportContinuation,
) (wire.ImportContinuationReceipt, error) {
	out := wire.ImportContinuationReceipt{Continuation: c, Owner: "memories"}
	repeat, err := restorearchives.CheckImportContinuation(ctx, tx, c)
	if err != nil {
		return out, err
	}
	stamp, w := c.Import.Stamp, c.Import.Workflow
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	if err = verifyContinuedImportMemories(ctx, tx, stamp, w); err != nil {
		return out, err
	}
	if err = verifyContinuedImportLibrary(ctx, tx, stamp, w); err != nil {
		return out, err
	}
	// All canonical items have a receipt, including an explicit UNSEEN outcome.
	var proof wire.ImportWorkflowProof
	proof.FileCount, proof.FileSHA256, err = restorearchives.ImportFilesProof(ctx, tx, stamp, w)
	if err != nil {
		return out, err
	}
	proof.LibraryCount, proof.LibrarySHA256, err = restorearchives.ImportLibraryProof(ctx, tx, stamp, w)
	if err != nil {
		return out, err
	}
	proof.MemoryCount, proof.MemorySHA256, err = restorearchives.ImportMemoriesProof(ctx, tx, stamp, w)
	if err != nil {
		return out, err
	}
	if proof.FileCount != c.Proof.FileCount || proof.FileSHA256 != c.Proof.FileSHA256 ||
		proof.LibraryCount != c.Proof.LibraryCount ||
		proof.LibrarySHA256 != c.Proof.LibrarySHA256 ||
		proof.MemoryCount != c.Proof.MemoryCount ||
		proof.MemorySHA256 != c.Proof.MemorySHA256 {
		return out, errors.New("logical import checkpoint proof incomplete")
	}
	var orphan bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.import_memory_receipts r WHERE r.workflow_id=$1 AND NOT EXISTS
 (SELECT 1 FROM app.restore_import_memories p WHERE p.restore_id=$2 AND p.workflow_id=r.workflow_id AND p.source_key=r.source_key))
 OR EXISTS(SELECT 1 FROM app.import_library_receipts r WHERE r.workflow_id=$1 AND NOT EXISTS
 (SELECT 1 FROM app.restore_import_library p CROSS JOIN LATERAL jsonb_array_elements(p.record->'nodes') n
 WHERE p.restore_id=$2 AND p.workflow_id=r.workflow_id AND n->>'kind'=r.kind AND n->>'key'=r.source_key::text AND n->>'id'=r.destination_id::text))`, w.ID, stamp.RestoreID).
		Scan(&orphan)
	if err != nil {
		return out, err
	}
	if orphan {
		return out, errors.New("unmatched logical import receipt")
	}
	own := w
	if repeat {
		own = c.Destination()
	}
	if err = inspectImportFence(ctx, tx, own); err != nil {
		return out, err
	}
	// A wholly unseen library may not yet have a local workflow fence.
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.import_workflows(id,owner_id,generation,owner_generation,recovery_epoch) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(id) DO UPDATE SET recovery_epoch=excluded.recovery_epoch`,
		w.ID,
		w.OwnerID,
		w.Generation,
		w.OwnerGeneration,
		stamp.Epoch,
	)
	if err != nil {
		return out, err
	}
	out.Complete = true
	return out, restorearchives.SaveImportContinuation(ctx, tx, c)
}
