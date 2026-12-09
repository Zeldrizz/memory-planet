package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreaccounts"
	"memoryplanet/platform/restorearchives"
)

func checkArchiveRestoreAccounts(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var proof wire.AccountProof
	if err := tx.QueryRow(ctx, `SELECT proof FROM app.restore_account_proof WHERE restore_id=$1`, stamp.RestoreID).
		Scan(&proof); err != nil {
		return err
	}
	_, err := restoreaccounts.Proof(ctx, tx, VerifyRestoreAccounts, &proof)
	return err
}

func RestoredArchiveClosuresPage(
	ctx context.Context,
	tx pgx.Tx,
	after string,
) (wire.ArchiveClosurePage, error) {
	out := wire.ArchiveClosurePage{Items: []wire.ArchiveClosure{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid archive cursor")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,w.state,r.record
 FROM app.workflows w LEFT JOIN app.restore_archive_closures r ON r.workflow_id=w.id AND r.restore_id=$1
 WHERE w.closed AND ($2='' OR w.id>nullif($2,'')::uuid) ORDER BY w.id LIMIT 129`,
		stamp.RestoreID,
		after,
	)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		c := wire.ArchiveClosure{Stamp: stamp}
		var saved *wire.ArchiveClosure
		w := &c.Workflow
		if err = rows.Scan(
			&w.ID,
			&w.OwnerID,
			&w.Kind,
			&w.Generation,
			&w.OwnerGeneration,
			&w.RecoveryEpoch,
			&c.State,
			&saved,
		); err != nil {
			break
		}
		if saved != nil {
			if !saved.Valid() || saved.Stamp != stamp || saved.State != c.State ||
				saved.Destination() != c.Workflow {
				err = errors.New("restored archive fence changed")
				break
			}
			c = *saved
		}
		if !c.Valid() {
			err = errors.New("unsupported closed archive state")
			break
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].Workflow.ID
			break
		}
		out.Items = append(out.Items, c)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	return out, err
}

func FinalizeRestoredArchive(
	ctx context.Context,
	tx pgx.Tx,
	c wire.ArchiveClosure,
	memories, media *wire.ArchiveClosureReceipt,
) (wire.ArchiveClosureReceipt, error) {
	out := wire.ArchiveClosureReceipt{Closure: c, Owner: "archives"}
	repeat, err := restorearchives.Check(ctx, tx, c)
	if err != nil {
		return out, err
	}
	if memories == nil || media == nil || memories.Owner != "memories" || media.Owner != "media" ||
		!memories.Complete || !media.Complete || memories.Closure != c || media.Closure != c {
		return out, errors.New("archive participant closure incomplete")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, c.Stamp); err != nil {
		return out, err
	}
	current, err := readWorkflow(ctx, tx, workflow.Reference{OwnerID: c.Workflow.OwnerID, ID: c.Workflow.ID})
	if err != nil {
		return out, err
	}
	if !current.Closed || current.State != c.State ||
		(current.Workflow != c.Workflow && !(repeat && current.Workflow == c.Destination())) {
		return out, errors.New("canonical archive closure changed")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.workflows SET recovery_epoch=$2,phase='CLEANUP',lease_token=NULL,lease_until=NULL,attempts=0,
 available_at=now(),updated_at=now() WHERE id=$1`,
		c.Workflow.ID,
		c.Stamp.Epoch,
	); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM app.export_items WHERE workflow_id=$1 AND ordinal IN
 (SELECT ordinal FROM app.export_items WHERE workflow_id=$1 ORDER BY ordinal LIMIT 100)`, c.Workflow.ID); err != nil {
		return out, err
	}
	importsComplete, err := cleanImportItems(ctx, tx, workflow.Lease{Record: current})
	if err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.import_sources SET input=NULL,verified_sha256=NULL,verified_bytes=NULL WHERE workflow_id=$1`,
		c.Workflow.ID,
	); err != nil {
		return out, err
	}
	err = tx.QueryRow(ctx, `UPDATE app.workflows SET library=NULL,validation=NULL,output=NULL,
 cleanup_complete=$2 AND NOT EXISTS(SELECT 1 FROM app.export_items WHERE workflow_id=$1)
 WHERE id=$1 RETURNING cleanup_complete`, c.Workflow.ID, importsComplete).Scan(&out.Complete)
	if err != nil {
		return out, err
	}
	return out, restorearchives.Save(ctx, tx, c, out.Complete)
}
