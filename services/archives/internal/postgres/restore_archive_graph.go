package postgres

import (
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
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
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return wire.ArchiveGraph{}, err
	}
	var invalid bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.workflows w WHERE recovery_epoch<>$2 OR lease_token IS NOT NULL OR lease_until IS NOT NULL
 OR (closed AND NOT cleanup_complete) OR NOT EXISTS(
 SELECT 1 FROM (SELECT workflow_id FROM app.restore_archive_closures WHERE restore_id=$1 AND complete
 UNION ALL SELECT workflow_id FROM app.restore_archive_exports WHERE restore_id=$1 AND complete
 UNION ALL SELECT workflow_id FROM app.restore_archive_imports WHERE restore_id=$1 AND complete
 UNION ALL SELECT workflow_id FROM app.restore_import_continuations WHERE restore_id=$1) r WHERE r.workflow_id=w.id))
 OR EXISTS(SELECT 1 FROM app.export_items)
 OR EXISTS(SELECT 1 FROM app.workflows w WHERE closed AND (output IS NOT NULL OR library IS NOT NULL OR validation IS NOT NULL))
 OR EXISTS(SELECT 1 FROM app.import_sources s JOIN app.workflows w ON w.id=s.workflow_id WHERE w.closed AND (s.input IS NOT NULL OR s.verified_sha256 IS NOT NULL OR s.verified_bytes IS NOT NULL))
 OR EXISTS(SELECT 1 FROM app.import_items i JOIN app.workflows w ON w.id=i.workflow_id WHERE w.closed AND (NOT w.reports_retained OR NOT i.payload_erased))
 OR EXISTS(SELECT 1 FROM app.import_item_files f JOIN app.workflows w ON w.id=f.workflow_id WHERE w.closed AND (NOT w.reports_retained OR f.preparation<>'{}'::jsonb))`, stamp.RestoreID, stamp.Epoch).
		Scan(&invalid)
	if err != nil {
		return wire.ArchiveGraph{}, err
	}
	if invalid {
		return wire.ArchiveGraph{}, errors.New("canonical archive recovery incomplete")
	}
	verifiers := restorearchives.FinalVerifiers{
		Closure: func(ctx context.Context, tx pgx.Tx, c wire.ArchiveClosure) error {
			current, err := readWorkflow(ctx, tx, workflow.Reference{OwnerID: c.Workflow.OwnerID, ID: c.Workflow.ID})
			if err != nil {
				return err
			}
			if !current.Closed || current.State != c.State || current.Workflow != c.Destination() {
				return errors.New("canonical closed archive changed")
			}
			return nil
		},
		Export: func(ctx context.Context, tx pgx.Tx, c wire.ArchiveExport) error {
			current, err := readWorkflow(ctx, tx, workflow.Reference{OwnerID: c.Workflow.OwnerID, ID: c.Workflow.ID})
			if err != nil {
				return err
			}
			if current.Closed || current.State != "READY" || current.Workflow != c.Destination() ||
				!current.Admitted {
				return errors.New("canonical export changed")
			}
			var output archives.Output
			if err = tx.QueryRow(ctx, `SELECT output FROM app.workflows WHERE id=$1 AND phase='DONE' AND library IS NULL`, c.Workflow.ID).
				Scan(&output); err != nil {
				return err
			}
			if output != c.Output {
				return errors.New("canonical export output changed")
			}
			return nil
		},
		Import: func(ctx context.Context, tx pgx.Tx, c wire.ArchiveImport) error {
			current, err := restoreImportCandidate(ctx, tx, c.Stamp, c.Workflow.ID)
			if err != nil {
				return err
			}
			expected := c
			expected.Workflow = c.Destination()
			if current != expected {
				return errors.New("canonical unapplied import changed")
			}
			return nil
		},
		Continuation: func(ctx context.Context, tx pgx.Tx, c wire.ImportContinuation) error {
			current, err := restoredImportContinuation(ctx, tx, c.Import.Stamp, c.Import.Workflow.ID)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(current, c) {
				return errors.New("canonical import continuation changed")
			}
			return nil
		},
	}
	return restorearchives.FinalGraph(ctx, tx, verifiers, peer)
}
