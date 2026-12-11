package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) lockLease(ctx context.Context, tx pgx.Tx, j workflow.Lease) (workflow.Record, error) {
	owner, err := lockWorkflowOwner(ctx, tx, j.OwnerID)
	if err != nil {
		return workflow.Record{}, err
	}
	if (owner.tombstoned || owner.generation != j.OwnerGeneration) && j.Phase != "CLEANUP" {
		return workflow.Record{}, fault.New("state_conflict")
	}
	current, err := readWorkflow(ctx, tx, j.Reference())
	if errors.Is(err, pgx.ErrNoRows) {
		return workflow.Record{}, fault.New("state_conflict")
	}
	if err != nil {
		return current, err
	}
	if j.Phase != "CLEANUP" && !current.ExpiresAt.After(time.Now()) {
		return current, fault.New("state_conflict")
	}
	if current.Workflow != j.Workflow || current.Phase != j.Phase || current.Closed != j.Closed ||
		current.RecoveryEpoch != s.Epoch {
		return current, fault.New("state_conflict")
	}
	var valid bool
	if err = tx.QueryRow(ctx, `SELECT coalesce(lease_token=$2 AND lease_until>clock_timestamp(),false) FROM app.workflows WHERE id=$1`, j.ID, j.Token).
		Scan(&valid); err != nil {
		return current, err
	}
	if !valid {
		return current, fault.New("state_conflict")
	}
	return current, nil
}
func (s *Store) SnapshotSaved(ctx context.Context, j workflow.Lease, snapshot wire.Snapshot) error {
	if snapshot.Workflow != j.Workflow || snapshot.Count < 0 || snapshot.Count > 100000 ||
		snapshot.Revision < 1 ||
		snapshot.At.IsZero() ||
		len(snapshot.Library) > 16<<20 ||
		!json.Valid(snapshot.Library) {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		if j.Phase != "SNAPSHOT" {
			return fault.New("state_conflict")
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET snapshot_at=$2,snapshot_revision=$3,snapshot_count=$4,library=$5,
            phase='ESTIMATE',attempts=0,lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
			j.ID,
			snapshot.At,
			snapshot.Revision,
			snapshot.Count,
			snapshot.Library,
		)
		return err
	})
}
func (s *Store) PageSaved(ctx context.Context, j workflow.Lease, page wire.SnapshotPage, bytes int64) error {
	if bytes < 0 || bytes > 32<<30 || len(page.Items) > 25 {
		return fault.New("state_conflict")
	}
	after := j.Checkpoint
	for _, item := range page.Items {
		if item.Ordinal != after+1 || !workflow.ValidID(item.MemoryID) || !json.Valid(item.Item) {
			return fault.New("state_conflict")
		}
		after = item.Ordinal
	}
	if page.Next != 0 && (page.Next != after || after == j.Checkpoint) {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, err := s.lockLease(ctx, tx, j)
		if err != nil {
			return err
		}
		if j.Phase != "ESTIMATE" || current.Checkpoint != j.Checkpoint {
			return fault.New("state_conflict")
		}
		if bytes > (32<<30)-current.ReservationBytes {
			return fault.New("archive_capacity_exceeded")
		}
		var count int64
		if err = tx.QueryRow(ctx, `SELECT snapshot_count FROM app.workflows WHERE id=$1`, j.ID).
			Scan(&count); err != nil {
			return err
		}
		if after > count || (page.Next == 0 && after != count) {
			return fault.New("state_conflict")
		}
		for _, item := range page.Items {
			slots, err := json.Marshal(item.Slots)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.export_items(workflow_id,ordinal,memory_id,item,slots) VALUES($1,$2,$3,$4,$5)`,
				j.ID,
				item.Ordinal,
				item.MemoryID,
				item.Item,
				slots,
			); err != nil {
				return err
			}
		}
		phase := "ESTIMATE"
		if page.Next == 0 {
			phase = "RESERVE"
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET checkpoint=$2,reservation_bytes=reservation_bytes+$3,phase=$4,attempts=0,
            lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
			j.ID,
			after,
			bytes,
			phase,
		)
		return err
	})
}
func (s *Store) Admitted(ctx context.Context, j workflow.Lease, receipt wire.Reservation) error {
	if receipt.Workflow != j.Workflow || receipt.Bytes != j.ReservationBytes || receipt.State != "ACTIVE" ||
		receipt.Released {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		if j.Phase != "RESERVE" {
			return fault.New("state_conflict")
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET admitted=true,phase='EXPORT',attempts=0,lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
			j.ID,
		)
		if err != nil {
			return err
		}
		return audit(ctx, tx, j.OwnerID, "export.created", "export", j.ID, 1)
	})
}
func (s *Store) Retry(ctx context.Context, j workflow.Lease, code string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET lease_token=NULL,lease_until=NULL,available_at=clock_timestamp()+interval '2 seconds',updated_at=now()
            WHERE id=$1`,
			j.ID,
		)
		return err
	})
}
func (s *Store) Fail(ctx context.Context, j workflow.Lease, code string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET closed=true,state='FAILED',phase='CLEANUP',generation=generation+1,error_code=$2,
            lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
			j.ID,
			code,
		)
		return err
	})
}
func (s *Store) Closed(ctx context.Context, j workflow.Lease, media, memories wire.CloseReceipt) error {
	if media.Workflow != j.Workflow || memories.Workflow != j.Workflow || !media.Closed || !memories.Closed ||
		!media.Complete ||
		!memories.Complete {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		if !j.Closed || j.Phase != "CLEANUP" {
			return fault.New("state_conflict")
		}
		if _, err := tx.Exec(
			ctx,
			`DELETE FROM app.export_items WHERE workflow_id=$1 AND ordinal IN(SELECT ordinal FROM app.export_items WHERE workflow_id=$1 ORDER BY ordinal LIMIT 100)`,
			j.ID,
		); err != nil {
			return err
		}
		importsComplete, err := cleanImportItems(ctx, tx, j)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.import_sources SET input=NULL,verified_sha256=NULL,verified_bytes=NULL WHERE workflow_id=$1`,
			j.ID,
		); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.workflows SET library=NULL,validation=NULL,output=NULL,
            cleanup_complete=NOT EXISTS(SELECT 1 FROM app.export_items WHERE workflow_id=$1) AND $2,lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`, j.ID, importsComplete)
		return err
	})
}
func (s *Store) Expire(ctx context.Context) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET closed=true,state=CASE WHEN closed THEN state ELSE 'EXPIRED' END,
            phase='CLEANUP',generation=generation+CASE WHEN closed THEN 0 ELSE 1 END,
            reports_retained=false,cleanup_complete=false,lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now()
            WHERE id IN(SELECT id FROM app.workflows WHERE (NOT closed OR reports_retained)
              AND expires_at<=clock_timestamp() ORDER BY expires_at,id LIMIT 20 FOR UPDATE SKIP LOCKED)`,
		)
		return err
	})
}

// SQL status uses the original public shape, without internal generation or lease.
func (s *Store) Status(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
) (workflow.Status, error) {
	var out workflow.Status
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT id::text,CASE WHEN state='READY' AND expires_at<=now() THEN 'EXPIRED' ELSE state END,
            counts,1,created_at,expires_at,error_code,result_bytes,result_sha256
            FROM app.workflows WHERE owner_id=$1 AND id=$2 AND admitted`, status.ID, id).
			Scan(&out.ID, &out.State, &out.Counts, &out.ManifestVersion, &out.CreatedAt, &out.ExpiresAt, &out.ErrorCode, &out.Bytes, &out.SHA256)
	})
	return out, err
}
