package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

func VerifyRestoredArchiveGraph(
	ctx context.Context,
	tx pgx.Tx,
	peer *wire.ArchiveGraph,
) (wire.ArchiveGraph, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.ArchiveGraph{}, err
	}
	var missing bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM (SELECT id,recovery_epoch FROM app.export_snapshots UNION ALL SELECT id,recovery_epoch FROM app.import_workflows) w WHERE recovery_epoch<>$2 OR NOT EXISTS(
 SELECT 1 FROM (SELECT workflow_id FROM app.restore_archive_closures WHERE restore_id=$1 AND complete
 UNION ALL SELECT workflow_id FROM app.restore_archive_exports WHERE restore_id=$1 AND complete
 UNION ALL SELECT workflow_id FROM app.restore_archive_imports WHERE restore_id=$1 AND complete
 UNION ALL SELECT workflow_id FROM app.restore_import_continuations WHERE restore_id=$1) r WHERE r.workflow_id=w.id))`, stamp.RestoreID, stamp.Epoch).
		Scan(&missing); err != nil {
		return wire.ArchiveGraph{}, err
	}
	if missing {
		return wire.ArchiveGraph{}, errors.New("unreconciled archive owner fence")
	}
	verifiers := restorearchives.FinalVerifiers{
		Closure: func(ctx context.Context, tx pgx.Tx, c wire.ArchiveClosure) error {
			if err := checkFinalArchiveFence(ctx, tx, c.Destination(), "CLOSED"); err != nil {
				return err
			}
			r, err := CloseRestoredArchive(ctx, tx, c)
			if err != nil {
				return err
			}
			if !r.Complete {
				return errors.New("archive closure incomplete")
			}
			return nil
		},
		Export: func(ctx context.Context, tx pgx.Tx, c wire.ArchiveExport) error {
			if err := checkFinalArchiveFence(ctx, tx, c.Destination(), "EXPORT"); err != nil {
				return err
			}
			r, err := RetainRestoredExport(ctx, tx, c)
			if err != nil {
				return err
			}
			if !r.Complete {
				return errors.New("archive export incomplete")
			}
			return nil
		},
		Import: func(ctx context.Context, tx pgx.Tx, c wire.ArchiveImport) error {
			if err := checkFinalArchiveFence(ctx, tx, c.Destination(), "IMPORT"); err != nil {
				return err
			}
			r, err := ResumeUnappliedImport(ctx, tx, c)
			if err != nil {
				return err
			}
			if !r.Complete {
				return errors.New("archive import incomplete")
			}
			return nil
		},
		Continuation: func(ctx context.Context, tx pgx.Tx, c wire.ImportContinuation) error {
			if err := checkFinalArchiveFence(ctx, tx, c.Destination(), "IMPORT"); err != nil {
				return err
			}
			r, err := ResumeRestoredImport(ctx, tx, c)
			if err != nil {
				return err
			}
			if !r.Complete {
				return errors.New("import continuation incomplete")
			}
			return nil
		},
	}
	return restorearchives.FinalGraph(ctx, tx, verifiers, peer)
}

func checkFinalArchiveFence(ctx context.Context, tx pgx.Tx, w archives.Workflow, disposition string) error {
	var matches bool
	var err error
	if w.Kind == "EXPORT" {
		err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND generation=$3 AND owner_generation=$4 AND recovery_epoch=$5 AND state='CLOSED' AND library IS NULL AND NOT EXISTS(SELECT 1 FROM app.export_snapshot_items WHERE snapshot_id=$1) FROM app.export_snapshots WHERE id=$1`, w.ID, w.OwnerID, w.Generation, w.OwnerGeneration, w.RecoveryEpoch).
			Scan(&matches)
	} else {
		err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND generation=$3 AND owner_generation=$4 AND recovery_epoch=$5 AND closed=($6::text='CLOSED') FROM app.import_workflows WHERE id=$1`, w.ID, w.OwnerID, w.Generation, w.OwnerGeneration, w.RecoveryEpoch, disposition).
			Scan(&matches)
	}
	if err != nil {
		return err
	}
	if !matches {
		return errors.New("archive final fence changed")
	}
	return nil
}
