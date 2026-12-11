package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (s *Store) BeginStorageWrite(ctx context.Context, job jobs.Job, key string) (string, error) {
	id := uuid.NewString()
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var generation int64
		if err := tx.QueryRow(ctx, `SELECT generation FROM app.storage_accounts WHERE owner_id=$1 AND NOT tombstoned FOR UPDATE`, job.OwnerID).
			Scan(&generation); err != nil {
			return err
		}
		var blobID string
		if job.AggregateType == "archive_upload" {
			var workflowID string
			if err := tx.QueryRow(ctx, `SELECT archive_workflow_id::text FROM app.upload_sessions WHERE id=$1 AND owner_id=$2`, job.AggregateID, job.OwnerID).
				Scan(&workflowID); err != nil {
				return err
			}
			current, err := archiveReservation(ctx, tx, workflowID)
			if err != nil {
				return err
			}
			if current.State != "ACTIVE" || current.OwnerGeneration != generation ||
				current.RecoveryEpoch != s.Epoch {
				return fault.New("state_conflict")
			}
			if err = tx.QueryRow(ctx, `SELECT b.id::text FROM app.blob_objects b JOIN app.upload_sessions u ON u.blob_id=b.id
                WHERE b.object_key=$1 AND b.owner_id=$2 AND b.recovery_epoch=$3 AND b.state='RESERVED'
                AND u.id=$4 AND u.generation=$5 AND u.state IN('INITIALIZING','FINALIZING')
                AND u.expires_at>clock_timestamp() AND u.archive_workflow_id=$6 FOR UPDATE OF u,b`,
				key, job.OwnerID, s.Epoch, job.AggregateID, job.Generation, workflowID).
				Scan(&blobID); err != nil {
				return err
			}
		} else {
			if err := tx.QueryRow(ctx, `SELECT b.id::text FROM app.blob_objects b
            JOIN app.physical_assets a ON a.id=b.asset_id AND a.owner_id=b.owner_id AND a.recovery_epoch=b.recovery_epoch
            JOIN app.upload_sessions u ON u.id=a.upload_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
            WHERE b.object_key=$1 AND b.owner_id=$2 AND b.state IN ('RESERVED','AVAILABLE') AND b.recovery_epoch=$3
                AND a.owner_generation=$4 AND a.state NOT IN ('PURGING','PURGED','CANCELLED','FAILED')
                AND (($5='asset' AND a.id=$6 AND a.generation=$7 AND b.write_job_id=$8 AND b.write_lease_token=$9)
                    OR ($5='upload' AND u.id=$6 AND u.generation=$7 AND b.id=u.blob_id AND u.state IN ('INITIALIZING','FINALIZING')))
            FOR UPDATE OF a,u,b`, key, job.OwnerID, s.Epoch, generation, job.AggregateType, job.AggregateID, job.Generation, job.ID, job.LeaseToken).Scan(&blobID); err != nil {
				return err
			}
		}
		if err := jobFence(ctx, tx, job); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.storage_writes(id,owner_id,blob_id,job_id,lease_token,recovery_epoch,not_before)
            VALUES($1,$2,$3,$4,$5,$6,clock_timestamp()+interval '2 minutes')`,
			id,
			job.OwnerID,
			blobID,
			job.ID,
			job.LeaseToken,
			s.Epoch,
		)
		return err
	})
	return id, err
}
func (s *Store) FinishStorageWrite(ctx context.Context, owner, id string, settled bool) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.storage_writes SET state=CASE WHEN $3 THEN 'SETTLED' ELSE 'UNCERTAIN' END,
            finished_at=clock_timestamp() WHERE id=$1 AND owner_id=$2 AND recovery_epoch=$4 AND state='IN_FLIGHT'`,
			id,
			owner,
			settled,
			s.Epoch,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return nil
	})
}
