package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

func CloseRestoredArchive(
	ctx context.Context,
	tx pgx.Tx,
	c wire.ArchiveClosure,
) (wire.ArchiveClosureReceipt, error) {
	out := wire.ArchiveClosureReceipt{Closure: c, Owner: "memories"}
	repeat, err := restorearchives.Check(ctx, tx, c)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, c.Stamp); err != nil {
		return out, err
	}
	w := c.Workflow
	var own archives.Workflow
	var state string
	sql := `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,state FROM app.export_snapshots WHERE id=$1 FOR UPDATE`
	if w.Kind == "IMPORT" {
		sql = `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,CASE WHEN closed THEN 'CLOSED' ELSE 'OPEN' END FROM app.import_workflows WHERE id=$1 FOR UPDATE`
	}
	err = tx.QueryRow(ctx, sql, w.ID).
		Scan(&own.ID, &own.OwnerID, &own.Generation, &own.OwnerGeneration, &own.RecoveryEpoch, &state)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err == nil {
		if own.OwnerID != w.OwnerID || own.OwnerGeneration != w.OwnerGeneration ||
			own.Generation > w.Generation ||
			(own.RecoveryEpoch != w.RecoveryEpoch && !(repeat && own.RecoveryEpoch == c.Stamp.Epoch)) {
			return out, errors.New("logical archive closure authority mismatch")
		}
	}
	if w.Kind == "EXPORT" {
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.export_snapshots(id,owner_id,generation,owner_generation,recovery_epoch,state)
 VALUES($1,$2,$3,$4,$5,'CLOSED') ON CONFLICT(id) DO UPDATE SET state='CLOSED',generation=excluded.generation,recovery_epoch=excluded.recovery_epoch,library=NULL`,
			w.ID,
			w.OwnerID,
			w.Generation,
			w.OwnerGeneration,
			c.Stamp.Epoch,
		)
		if err != nil {
			return out, err
		}
		_, err = tx.Exec(ctx, `DELETE FROM app.export_snapshot_items WHERE snapshot_id=$1 AND ordinal IN
 (SELECT ordinal FROM app.export_snapshot_items WHERE snapshot_id=$1 ORDER BY ordinal LIMIT 100)`, w.ID)
		if err != nil {
			return out, err
		}
		err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.export_snapshot_items WHERE snapshot_id=$1)`, w.ID).
			Scan(&out.Complete)
	} else {
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.import_workflows(id,owner_id,generation,owner_generation,recovery_epoch,closed)
 VALUES($1,$2,$3,$4,$5,true) ON CONFLICT(id) DO UPDATE SET closed=true,generation=excluded.generation,recovery_epoch=excluded.recovery_epoch`,
			w.ID,
			w.OwnerID,
			w.Generation,
			w.OwnerGeneration,
			c.Stamp.Epoch,
		)
		out.Complete = err == nil
	}
	if err != nil {
		return out, err
	}
	return out, restorearchives.Save(ctx, tx, c, out.Complete)
}
