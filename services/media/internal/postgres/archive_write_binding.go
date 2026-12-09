package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// A completion settles one admitted external write, even after its workflow
// closes. It cannot authorize publication or settle another owner's attempt.
func lockArchiveWriteBinding(ctx context.Context, tx pgx.Tx, w archiveio.Write, epoch string, imported *archiveio.FileWrite) error {
	if archiveio.Validate(w.Workflow, epoch) != nil || !upload.ValidID(w.ID) ||
		!upload.ValidID(w.Output.ID) || w.Output.Bytes < 1 || w.Output.Bytes > archiveio.MaxBytes ||
		!processing.ValidHash(w.Output.SHA256) || w.Key == "" {
		return fault.New("state_conflict")
	}
	table, extra := "app.archive_writes", ""
	checksum := " AND blob.sha256=$11"
	args := []any{w.ID, w.Workflow.ID, w.Workflow.OwnerID, w.Workflow.Generation,
		epoch, w.Workflow.Kind, w.Workflow.OwnerGeneration, w.Output.ID, w.Key,
		w.Output.Bytes, w.Output.SHA256}
	if imported != nil {
		in := imported.Preparation
		if w.Workflow.Kind != "IMPORT" || in.Import == nil || in.Import.Workflow != w.Workflow ||
			in.Fence.OwnerID != w.Workflow.OwnerID || upload.ValidatePreparation(in, epoch, archiveio.MaxBytes) != nil {
			return fault.New("state_conflict")
		}
		digest := upload.Digest(in)
		table = "app.import_file_writes"
		// Imported originals acquire blob.sha256 only after verified publication.
		// Their admission hash and expected checksum already live in the upload.
		checksum = " AND (blob.sha256 IS NULL OR blob.sha256=$11)"
		extra = ` AND aw.upload_id=$12 AND EXISTS(SELECT 1 FROM app.upload_sessions u
            WHERE u.id=aw.upload_id AND u.owner_id=aw.owner_id AND u.blob_id=aw.blob_id
                AND u.preparation_hash=$13 AND u.expected_bytes=$10 AND u.expected_sha256=$11)`
		args = append(args, in.Fence.UploadID, digest[:])
	} else if w.Workflow.Kind != "EXPORT" {
		return fault.New("state_conflict")
	}
	// The table and optional clause come only from the two closed cases above.
	// In particular no request value can become an SQL identifier.
	var state string
	err := tx.QueryRow(ctx, `SELECT aw.state FROM `+table+` aw
        JOIN app.archive_workflows workflow ON workflow.id=aw.workflow_id
        JOIN app.blob_objects blob ON blob.id=aw.blob_id
        WHERE aw.id=$1 AND aw.workflow_id=$2 AND aw.owner_id=$3 AND aw.generation=$4 AND aw.recovery_epoch=$5
            AND workflow.owner_id=$3 AND workflow.recovery_epoch=$5 AND workflow.kind=$6 AND workflow.owner_generation=$7
            AND blob.id=$8 AND blob.owner_id=$3 AND blob.recovery_epoch=$5 AND blob.object_key=$9
            AND blob.expected_bytes=$10`+checksum+extra+` FOR UPDATE OF aw`, args...).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return fault.New("state_conflict")
	}
	return err
}
