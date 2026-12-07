package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

func restoredImportContinuation(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	id string,
) (wire.ImportContinuation, error) {
	c := wire.ImportContinuation{Import: wire.ArchiveImport{Stamp: stamp}}
	i := &c.Import
	w := &i.Workflow
	var library, counts, validation []byte
	err := tx.QueryRow(ctx, `SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,
 w.state,w.phase,w.checkpoint,w.apply_round,w.expires_at,w.library,w.counts,w.validation,s.upload_id::text,s.verified_bytes,s.verified_sha256
 FROM app.workflows w JOIN app.import_sources s ON s.workflow_id=w.id WHERE w.id=$1 AND w.kind='IMPORT' AND NOT w.closed AND w.admitted
 AND w.state IN ('APPLYING','PARTIAL','COMPLETED')`, id).
		Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch, &i.State, &c.Phase, &i.Checkpoint, &c.ApplyRound, &c.ExpiresAt, &library, &counts, &validation, &i.UploadID, &i.Bytes, &i.SHA256)
	if err != nil {
		return c, err
	}
	c.ExpiresAt = c.ExpiresAt.UTC()
	var previous wire.ImportContinuation
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_import_continuations WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, id).
		Scan(&previous)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return c, err
	}
	if err == nil {
		if !previous.Valid() || previous.Import.Stamp != stamp || previous.Destination() != *w {
			return c, errors.New("continued import workflow changed")
		}
		*w = previous.Import.Workflow
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err = enc.Encode([]json.RawMessage{library, counts, validation}); err != nil {
		return c, err
	}
	var declared struct {
		Memories int64 `json:"memories"`
		Files    int64 `json:"files"`
	}
	var valid struct {
		Integrity bool `json:"integrity_verified"`
	}
	if json.Unmarshal(counts, &declared) != nil || json.Unmarshal(validation, &valid) != nil ||
		!valid.Integrity {
		return c, errors.New("import validation checkpoint missing")
	}
	// Item admissions are already bounded by the portable format. Re-read each
	// materialized mapping; a stored receipt alone does not certify current SQL.
	var lib format.Library
	if json.Unmarshal(library, &lib) != nil || lib.Validate() != nil {
		return c, errors.New("import library metadata changed")
	}
	libRaw, err := json.Marshal(lib)
	if err != nil {
		return c, err
	}
	var libraryChanged bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_import_library WHERE restore_id=$1 AND workflow_id=$2 AND
 (record->>'library_sha256'<>$3 OR (record->>'total')::int<>$4))`, stamp.RestoreID, id, privacy.HexHash(libRaw), len(lib.Categories)+len(lib.Tags)+len(lib.Collections)).
		Scan(&libraryChanged); err != nil {
		return c, err
	}
	if libraryChanged {
		return c, errors.New("canonical import library changed after inspection")
	}
	var total, files int64
	for ordinal := int64(1); ; ordinal++ {
		var exists bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.import_items WHERE workflow_id=$1 AND ordinal=$2)`, id, ordinal).
			Scan(&exists); err != nil {
			return c, err
		}
		if !exists {
			break
		}
		e, err := restoreImportCatalogEntry(
			ctx,
			tx,
			stamp,
			importCatalogCursor{Workflow: id, Ordinal: ordinal},
		)
		if err != nil {
			return c, err
		}
		normalizeContinuationEntry(&e, *w)
		done, err := importCheckpointMaterialized(ctx, tx, e)
		if err != nil {
			return c, err
		}
		if !done {
			return c, errors.New("import memory checkpoint not materialized")
		}
		if err = enc.Encode([]any{ordinal, e.SourceSHA256}); err != nil {
			return c, err
		}
		total++
		for f := 1; f <= len(e.Budget.Request.Files); f++ {
			entry, err := restoreImportCatalogEntry(
				ctx,
				tx,
				stamp,
				importCatalogCursor{Workflow: id, Ordinal: ordinal, File: f},
			)
			if err != nil {
				return c, err
			}
			normalizeContinuationEntry(&entry, *w)
			done, err := importCheckpointMaterialized(ctx, tx, entry)
			if err != nil {
				return c, err
			}
			if !done {
				return c, errors.New("import file checkpoint not materialized")
			}
			files++
		}
	}
	var actual int64
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_items WHERE workflow_id=$1`, id).
		Scan(&actual); err != nil {
		return c, err
	}
	if total != actual || total != declared.Memories || files != declared.Files || i.Checkpoint > total {
		return c, errors.New("import source counts or checkpoint changed")
	}
	i.MetadataSHA256 = hex.EncodeToString(h.Sum(nil))
	proof := &c.Proof
	proof.MemoryCount, proof.MemorySHA256, err = restorearchives.ImportMemoriesProof(ctx, tx, stamp, *w)
	if err != nil {
		return c, err
	}
	proof.FileCount, proof.FileSHA256, err = restorearchives.ImportFilesProof(ctx, tx, stamp, *w)
	if err != nil {
		return c, err
	}
	proof.LibraryCount, proof.LibrarySHA256, err = restorearchives.ImportLibraryProof(ctx, tx, stamp, *w)
	if err != nil {
		return c, err
	}
	proof.BudgetCount, proof.BudgetSHA256, err = restorearchives.ImportBudgetsProof(ctx, tx, stamp, *w)
	if err != nil {
		return c, err
	}
	if proof.MemoryCount != total || proof.FileCount != files || proof.BudgetCount != total || !c.Valid() {
		return c, errors.New("incomplete import continuation proof")
	}
	if previous.Valid() && !reflect.DeepEqual(c, previous) {
		return c, errors.New("import workflow continuation proof changed")
	}
	return c, nil
}

func normalizeContinuationEntry(e *wire.ImportCatalogEntry, w archives.Workflow) {
	e.Workflow = w
	if e.Memory != nil {
		e.Memory.Request.Workflow = w
	}
	if e.File != nil {
		e.File.Request.Workflow = w
	}
	if e.Budget != nil {
		e.Budget.Request.Workflow = w
	}
}

func RestoredImportContinuationsPage(
	ctx context.Context,
	tx pgx.Tx,
	after string,
) (wire.ImportContinuationPage, error) {
	out := wire.ImportContinuationPage{Items: []wire.ImportContinuation{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid import continuation cursor")
	}
	// One workflow per command bounds cross-owner messages independently of size.
	var id string
	err = tx.QueryRow(ctx, `SELECT id::text FROM app.workflows WHERE kind='IMPORT' AND NOT closed AND admitted AND state IN ('APPLYING','PARTIAL','COMPLETED')
 AND ($1='' OR id>nullif($1,'')::uuid) ORDER BY id LIMIT 1`, after).
		Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	c, err := restoredImportContinuation(ctx, tx, stamp, id)
	if err != nil {
		return out, err
	}
	out.Items = append(out.Items, c)
	var more bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.workflows WHERE kind='IMPORT' AND NOT closed AND admitted AND state IN ('APPLYING','PARTIAL','COMPLETED') AND id>$1)`, id).
		Scan(&more); err != nil {
		return out, err
	}
	if more {
		out.Next = id
	}
	return out, nil
}

func FinalizeRestoredImportContinuation(
	ctx context.Context,
	tx pgx.Tx,
	c wire.ImportContinuation,
	memories, media *wire.ImportContinuationReceipt,
) (wire.ImportContinuationReceipt, error) {
	out := wire.ImportContinuationReceipt{Continuation: c, Owner: "archives"}
	if _, err := restorearchives.CheckImportContinuation(ctx, tx, c); err != nil {
		return out, err
	}
	if memories == nil || media == nil || memories.Owner != "memories" || media.Owner != "media" ||
		!memories.Complete ||
		!media.Complete ||
		!reflect.DeepEqual(memories.Continuation, c) ||
		!reflect.DeepEqual(media.Continuation, c) {
		return out, errors.New("partial import participants incomplete")
	}
	if err := checkArchiveRestoreAccounts(ctx, tx, c.Import.Stamp); err != nil {
		return out, err
	}
	current, err := restoredImportContinuation(ctx, tx, c.Import.Stamp, c.Import.Workflow.ID)
	if err != nil {
		return out, err
	}
	if !reflect.DeepEqual(current, c) {
		return out, errors.New("partial import canonical state changed")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.workflows SET recovery_epoch=$2,lease_token=NULL,lease_until=NULL,attempts=0,available_at=now(),updated_at=now() WHERE id=$1`,
		c.Import.Workflow.ID,
		c.Import.Stamp.Epoch,
	); err != nil {
		return out, err
	}
	out.Complete = true
	return out, restorearchives.SaveImportContinuation(ctx, tx, c)
}
