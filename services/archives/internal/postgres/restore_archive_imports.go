package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

func restoreImportCandidate(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	id string,
) (wire.ArchiveImport, error) {
	out := wire.ArchiveImport{Stamp: stamp}
	w := &out.Workflow
	err := tx.QueryRow(ctx, `SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,
 w.state,w.checkpoint,s.upload_id::text,s.verified_bytes,s.verified_sha256
 FROM app.workflows w JOIN app.import_sources s ON s.workflow_id=w.id WHERE w.id=$1 AND NOT w.closed AND w.kind='IMPORT'`, id).
		Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch, &out.State, &out.Checkpoint, &out.UploadID, &out.Bytes, &out.SHA256)
	if err != nil {
		return out, err
	}
	out.MetadataSHA256, err = restoreImportMetadata(ctx, tx, out)
	if err != nil {
		return out, err
	}
	if !out.Valid() {
		return out, errors.New("invalid unapplied import")
	}
	return out, nil
}
func RestoredImportsPage(ctx context.Context, tx pgx.Tx, after string) (wire.ArchiveImportPage, error) {
	out := wire.ArchiveImportPage{Items: []wire.ArchiveImport{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid import cursor")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT id::text FROM app.workflows WHERE kind='IMPORT' AND NOT closed AND state IN ('VALIDATING','READY_TO_APPLY')
 AND ($1='' OR id>nullif($1,'')::uuid) ORDER BY id LIMIT 129`,
		after,
	)
	if err != nil {
		return out, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return out, err
	}
	for _, id := range ids {
		if len(out.Items) == 128 {
			out.Next = out.Items[127].Workflow.ID
			break
		}
		i, err := restoreImportCandidate(ctx, tx, stamp, id)
		if err != nil {
			return out, err
		}
		var old wire.ArchiveImport
		err = tx.QueryRow(ctx, `SELECT record FROM app.restore_archive_imports WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, id).
			Scan(&old)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
		if err == nil {
			expected := old
			expected.Workflow = old.Destination()
			if !old.Valid() || expected != i {
				return out, errors.New("restored import metadata changed")
			}
			i = old
		}
		out.Items = append(out.Items, i)
	}
	return out, nil
}

func FinalizeRestoredImport(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ArchiveImport,
	memories, media *wire.ArchiveImportReceipt,
) (wire.ArchiveImportReceipt, error) {
	out := wire.ArchiveImportReceipt{Import: i, Owner: "archives"}
	repeat, err := restorearchives.CheckImport(ctx, tx, i)
	if err != nil {
		return out, err
	}
	if memories == nil || media == nil || memories.Owner != "memories" || media.Owner != "media" ||
		!memories.Complete ||
		!media.Complete ||
		memories.Import != i ||
		media.Import != i {
		return out, errors.New("import participant agreement incomplete")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, i.Stamp); err != nil {
		return out, err
	}
	current, err := restoreImportCandidate(ctx, tx, i.Stamp, i.Workflow.ID)
	if err != nil {
		return out, err
	}
	expected := i
	if repeat {
		expected.Workflow = i.Destination()
	}
	if current != expected {
		return out, errors.New("canonical import changed")
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.workflows SET recovery_epoch=$2,lease_token=NULL,lease_until=NULL,attempts=0,available_at=now(),updated_at=now() WHERE id=$1`,
		i.Workflow.ID,
		i.Stamp.Epoch,
	)
	if err != nil {
		return out, err
	}
	out.Complete = true
	return out, restorearchives.SaveImport(ctx, tx, i, true)
}
