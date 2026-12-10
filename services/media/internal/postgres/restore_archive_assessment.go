package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// AssessRestoredArchive distinguishes missing temporary work from integrity
// failure. An incomplete copy ledger is never evidence that a source is absent.
func AssessRestoredArchive(
	ctx context.Context,
	tx pgx.Tx,
	c wire.ArchiveCandidate,
) (wire.ArchiveAssessment, error) {
	out := wire.ArchiveAssessment{Candidate: c, Owner: "media"}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !c.Valid() || c.Stamp != stamp {
		return out, errors.New("invalid archive assessment binding")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	if err = verifyRestoredRuntime(ctx, tx, stamp); err != nil {
		return out, err
	}
	var copied bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_storage WHERE restore_id=$1 AND journal_digest=$2 AND verified_at IS NOT NULL AND transfers_reconciled_at IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM app.restore_objects WHERE restore_id=$1 AND verified_at IS NULL)`, stamp.RestoreID, stamp.JournalDigest).
		Scan(&copied); err != nil {
		return out, err
	}
	if !copied {
		return out, errors.New("physical copy verification incomplete")
	}
	w := c.Workflow
	own, err := archiveReservation(ctx, tx, w.ID)
	if errors.Is(err, pgx.ErrNoRows) && !c.Admitted && !c.RequiresSource() {
		out.Source = "INTERRUPTED"
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if own.Workflow != w || own.Released || (own.State != "ACTIVE" && own.State != "RETAINED") {
		return out, errors.New("archive reservation changed during classification")
	}
	if !c.RequiresSource() {
		out.Source = "INTERRUPTED"
		return out, nil
	}
	var id, owner, purpose, epoch, state, health, key, checksum string
	var actual, expected int64
	var workflow *string
	query := `SELECT b.id::text,b.owner_id::text,b.purpose,b.recovery_epoch::text,b.archive_workflow_id::text,b.state,b.health,b.object_key,coalesce(b.actual_bytes,0),b.expected_bytes,coalesce(b.sha256,'') FROM app.blob_objects b WHERE b.id=$1`
	if w.Kind == "IMPORT" {
		query = `SELECT b.id::text,b.owner_id::text,b.purpose,b.recovery_epoch::text,b.archive_workflow_id::text,b.state,b.health,b.object_key,coalesce(b.actual_bytes,0),b.expected_bytes,coalesce(b.sha256,'') FROM app.upload_sessions u JOIN app.blob_objects b ON b.id=u.blob_id WHERE u.id=$1`
	}
	err = tx.QueryRow(ctx, query, c.SourceID).
		Scan(&id, &owner, &purpose, &epoch, &workflow, &state, &health, &key, &actual, &expected, &checksum)
	if errors.Is(err, pgx.ErrNoRows) {
		out.Source = "ABSENT"
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if owner != w.OwnerID || purpose != w.Kind || epoch != stamp.Epoch || workflow == nil ||
		*workflow != w.ID {
		return out, errors.New("archive source belongs to another owner or epoch")
	}
	if state == "DELETED" || state == "RETIRED" {
		out.Source = "ABSENT"
		return out, nil
	}
	if state != "AVAILABLE" || health != "HEALTHY" || actual != c.Bytes || expected != c.Bytes ||
		checksum != c.SHA256 {
		return out, errors.New("archive source integrity mismatch")
	}
	var valid bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_objects WHERE restore_id=$1 AND blob_id=$2 AND target_key=$3 AND bytes=$4 AND sha256=$5 AND verified_at IS NOT NULL AND (write_claimed_at IS NOT NULL OR replica_pinned))`, stamp.RestoreID, id, key, c.Bytes, c.SHA256).
		Scan(&valid); err != nil {
		return out, err
	}
	if !valid {
		return out, errors.New("archive source has no verified destination")
	}
	if w.Kind == "IMPORT" {
		if err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND archive_workflow_id=$3 AND state='STORED' AND storage_id IS NULL AND reservation_settled AND expected_bytes=$4 AND expected_sha256=$5 FROM app.upload_sessions WHERE id=$1`, c.SourceID, w.OwnerID, w.ID, c.Bytes, c.SHA256).
			Scan(&valid); err != nil {
			return out, err
		}
		if !valid {
			return out, errors.New("archive source upload mismatch")
		}
	}
	out.Source = "VERIFIED"
	return out, nil
}
