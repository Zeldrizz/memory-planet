package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

func RestoredExportsPage(ctx context.Context, tx pgx.Tx, after string) (wire.ArchiveExportPage, error) {
	out := wire.ArchiveExportPage{Items: []wire.ArchiveExport{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid export cursor")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,w.output,r.record
 FROM app.workflows w LEFT JOIN app.restore_archive_exports r ON r.workflow_id=w.id AND r.restore_id=$1
 WHERE w.kind='EXPORT' AND w.state='READY' AND NOT w.closed AND ($2='' OR w.id>nullif($2,'')::uuid) ORDER BY w.id LIMIT 129`,
		stamp.RestoreID,
		after,
	)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		e := wire.ArchiveExport{Stamp: stamp}
		w := &e.Workflow
		var saved *wire.ArchiveExport
		if err = rows.Scan(
			&w.ID,
			&w.OwnerID,
			&w.Kind,
			&w.Generation,
			&w.OwnerGeneration,
			&w.RecoveryEpoch,
			&e.Output,
			&saved,
		); err != nil {
			return out, err
		}
		if saved != nil {
			if !saved.Valid() || saved.Stamp != stamp || saved.Output != e.Output ||
				saved.Destination() != e.Workflow {
				return out, errors.New("restored export changed")
			}
			e = *saved
		}
		if !e.Valid() {
			return out, errors.New("invalid published export")
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].Workflow.ID
			break
		}
		out.Items = append(out.Items, e)
	}
	return out, rows.Err()
}

func FinalizeRestoredExport(
	ctx context.Context,
	tx pgx.Tx,
	e wire.ArchiveExport,
	memories, media *wire.ArchiveExportReceipt,
) (wire.ArchiveExportReceipt, error) {
	out := wire.ArchiveExportReceipt{Export: e, Owner: "archives"}
	repeat, err := restorearchives.CheckExport(ctx, tx, e)
	if err != nil {
		return out, err
	}
	if memories == nil || media == nil || memories.Owner != "memories" || media.Owner != "media" ||
		!memories.Complete ||
		!media.Complete ||
		memories.Export != e ||
		media.Export != e {
		return out, errors.New("export participant agreement incomplete")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, e.Stamp); err != nil {
		return out, err
	}
	current, err := readWorkflow(ctx, tx, workflow.Reference{OwnerID: e.Workflow.OwnerID, ID: e.Workflow.ID})
	if err != nil {
		return out, err
	}
	if current.Closed || current.State != "READY" || !current.Admitted ||
		(current.Workflow != e.Workflow && !(repeat && current.Workflow == e.Destination())) {
		return out, errors.New("canonical export changed")
	}
	var output archives.Output
	if err = tx.QueryRow(ctx, `SELECT output FROM app.workflows WHERE id=$1`, e.Workflow.ID).
		Scan(&output); err != nil {
		return out, err
	}
	if output != e.Output {
		return out, errors.New("published export result changed")
	}
	if _, err = tx.Exec(ctx, `DELETE FROM app.export_items WHERE workflow_id=$1 AND ordinal IN
 (SELECT ordinal FROM app.export_items WHERE workflow_id=$1 ORDER BY ordinal LIMIT 100)`, e.Workflow.ID); err != nil {
		return out, err
	}
	err = tx.QueryRow(ctx, `UPDATE app.workflows SET recovery_epoch=$2,library=NULL,lease_token=NULL,lease_until=NULL,attempts=0,
 phase=CASE WHEN EXISTS(SELECT 1 FROM app.export_items WHERE workflow_id=$1) THEN 'RETAIN' ELSE 'DONE' END,updated_at=now()
 WHERE id=$1 RETURNING phase='DONE'`, e.Workflow.ID, e.Stamp.Epoch).
		Scan(&out.Complete)
	if err != nil {
		return out, err
	}
	return out, restorearchives.SaveExport(ctx, tx, e, out.Complete)
}
