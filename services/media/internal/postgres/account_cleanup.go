package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/deletion"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func lockAccountCleanup(ctx context.Context, tx pgx.Tx, job jobs.Job, epoch string) (bool, error) {
	var owner string
	if job.Kind != "ACCOUNT_CLEANUP" {
		return false, fault.New("state_conflict")
	}
	if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts
        WHERE owner_id=$1 AND tombstoned AND generation=$2 FOR UPDATE`, job.OwnerID, job.Generation).Scan(&owner); err != nil {
		return false, err
	}
	var complete bool
	if err := tx.QueryRow(ctx, `SELECT completed_at IS NOT NULL FROM app.account_deletions
        WHERE workflow_id=$1 AND owner_id=$2 AND generation=$3 AND recovery_epoch=$4 AND journal_reference IS NOT NULL FOR UPDATE`,
		job.AggregateID, owner, job.Generation, epoch).Scan(&complete); err != nil {
		return false, err
	}
	return complete, jobFence(ctx, tx, job)
}

func (s *Store) PlanAccountCleanup(ctx context.Context, job jobs.Job) (deletion.CleanupPlan, error) {
	out := deletion.CleanupPlan{Blobs: []deletion.Blob{}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out.Complete, err = lockAccountCleanup(ctx, tx, job, s.Epoch)
		if err != nil || out.Complete {
			return err
		}
		// Bounded work under one owner lock. The tombstone fences every writer
		// immediately; cancelling job rows is housekeeping, not authorization.
		_, err = tx.Exec(ctx, `UPDATE app.jobs SET state='CANCELLED',lease_until=NULL,updated_at=now()
            WHERE id IN(SELECT id FROM app.jobs WHERE owner_id=$1
            AND kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE','UPLOAD_CANCEL','MEDIA_PROCESS','MEDIA_IMAGE','MEDIA_VIDEO',
                'MEDIA_AUDIO','MEDIA_ATTACHMENT','ATTACHMENT_CLEANUP','ASSET_RESULT','MEDIA_ECONOMY')
            AND state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED') ORDER BY id LIMIT 100)`, job.OwnerID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='PURGING',generation=generation+1,revision=revision+1,updated_at=now()
            WHERE id IN(SELECT id FROM app.physical_assets WHERE owner_id=$1 AND state NOT IN ('PURGING','PURGED') ORDER BY id LIMIT 32)`,
			job.OwnerID,
		)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id::text,object_key FROM app.blob_objects
            WHERE owner_id=$1 AND (state<>'DELETED' OR NOT EXISTS(SELECT 1 FROM app.account_deletion_objects r
                WHERE r.workflow_id=$2 AND r.blob_id=app.blob_objects.id)) ORDER BY id LIMIT 32 FOR UPDATE`, job.OwnerID, job.AggregateID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var b deletion.Blob
			if err = rows.Scan(&b.ID, &b.Key); err != nil {
				rows.Close()
				return err
			}
			out.Blobs = append(out.Blobs, b)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, b := range out.Blobs {
			_, err = tx.Exec(ctx, `UPDATE app.blob_objects SET state='RETIRED',retirement_id=$2
                WHERE id=$1 AND state IN ('RESERVED','AVAILABLE','RETIRED')`, b.ID, job.AggregateID)
			if err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

func (s *Store) FinishAccountCleanup(ctx context.Context, job jobs.Job) (bool, error) {
	complete := false
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		complete, err = lockAccountCleanup(ctx, tx, job, s.Epoch)
		if err != nil || complete {
			return err
		}
		if err = closeImportBudgets(ctx, tx, job.OwnerID, nil); err != nil {
			return err
		}
		// Reservations are released per upload only after all its objects have
		// confirmed negative receipts. Never reset the owner's counters to zero.
		_, err = tx.Exec(ctx, `WITH released AS (
            UPDATE app.upload_sessions u SET reservation_settled=true,state='ABORTED',generation=generation+1,
                storage_id=NULL,preparation='{}',filename='',updated_at=now()
            WHERE id IN(SELECT u.id FROM app.upload_sessions u WHERE u.owner_id=$1 AND NOT u.reservation_settled
                AND NOT EXISTS(SELECT 1 FROM app.blob_objects b WHERE (b.asset_id=u.asset_id OR b.id=u.blob_id) AND (b.state<>'DELETED' OR NOT EXISTS(SELECT 1 FROM app.account_deletion_objects r WHERE r.workflow_id=$2 AND r.blob_id=b.id)))
                ORDER BY u.id LIMIT 32) RETURNING reservation_bytes)
            UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes-coalesce((SELECT sum(reservation_bytes) FROM released),0),
                version=version+1,updated_at=now() WHERE owner_id=$1 AND EXISTS(SELECT 1 FROM released)`, job.OwnerID, job.AggregateID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.upload_sessions SET state='ABORTED',generation=generation+1,
                storage_id=NULL,preparation='{}',filename='',updated_at=now()
            WHERE id IN(SELECT u.id FROM app.upload_sessions u WHERE owner_id=$1 AND reservation_settled
                AND (state<>'ABORTED' OR storage_id IS NOT NULL OR preparation<>'{}'::jsonb OR filename<>'')
                AND NOT EXISTS(SELECT 1 FROM app.blob_objects b WHERE (b.asset_id=u.asset_id OR b.id=u.blob_id) AND (b.state<>'DELETED' OR NOT EXISTS(SELECT 1 FROM app.account_deletion_objects r WHERE r.workflow_id=$2 AND r.blob_id=b.id)))
                ORDER BY u.id LIMIT 32)`, job.OwnerID, job.AggregateID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='PURGED',original_available=false,manifest_id=NULL,
                metadata='{}',filename='',updated_at=now()
            WHERE id IN(SELECT a.id FROM app.physical_assets a WHERE owner_id=$1
                AND (state<>'PURGED' OR filename<>'' OR metadata<>'{}'::jsonb)
                AND NOT EXISTS(SELECT 1 FROM app.blob_objects b WHERE (b.asset_id=a.id OR b.id=a.original_blob_id) AND (b.state<>'DELETED' OR NOT EXISTS(SELECT 1 FROM app.account_deletion_objects r WHERE r.workflow_id=$2 AND r.blob_id=b.id)))
                ORDER BY a.id LIMIT 32)`,
			job.OwnerID,
			job.AggregateID,
		)
		if err != nil {
			return err
		}
		if err = completeDeletedActions(ctx, tx, job.OwnerID); err != nil {
			return err
		}
		var pending bool
		err = tx.QueryRow(ctx, `SELECT
            EXISTS(SELECT 1 FROM app.blob_objects b WHERE owner_id=$1 AND (state<>'DELETED' OR NOT EXISTS(SELECT 1 FROM app.account_deletion_objects r WHERE r.workflow_id=$2 AND r.blob_id=b.id)))
            OR EXISTS(SELECT 1 FROM app.physical_assets WHERE owner_id=$1 AND (state<>'PURGED' OR filename<>'' OR metadata<>'{}'::jsonb))
            OR EXISTS(SELECT 1 FROM app.upload_sessions WHERE owner_id=$1 AND (NOT reservation_settled OR state<>'ABORTED' OR preparation<>'{}'::jsonb OR storage_id IS NOT NULL OR filename<>''))
            OR EXISTS(SELECT 1 FROM app.privacy_intents WHERE owner_id=$1 AND state<>'DURABLE')
            OR EXISTS(SELECT 1 FROM app.pin_workflows WHERE owner_id=$1 AND state='ACTIVE')
            OR EXISTS(SELECT 1 FROM app.archive_workflows WHERE owner_id=$1 AND NOT released)
            OR EXISTS(SELECT 1 FROM app.attachment_actions WHERE owner_id=$1 AND state='ACCEPTED')
            OR EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE','UPLOAD_CANCEL',
                'MEDIA_PROCESS','MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','ATTACHMENT_CLEANUP','ASSET_RESULT','MEDIA_ECONOMY')
                AND state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED'))
            OR EXISTS(SELECT 1 FROM app.import_item_budgets WHERE owner_id=$1 AND NOT closed)
            OR EXISTS(SELECT 1 FROM app.import_budget_files f JOIN app.import_item_budgets b USING(workflow_id,item_key)
                WHERE b.owner_id=$1 AND f.input<>'{}'::jsonb)
            OR EXISTS(SELECT 1 FROM app.storage_accounts WHERE owner_id=$1 AND (committed_bytes<>0 OR reserved_bytes<>0))`, job.OwnerID, job.AggregateID).Scan(&pending)
		if err != nil || pending {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.account_deletions SET completed_at=now() WHERE workflow_id=$1`,
			job.AggregateID,
		)
		complete = err == nil
		return err
	})
	return complete, err
}

func completeDeletedActions(ctx context.Context, tx pgx.Tx, owner string) error {
	_, err := tx.Exec(ctx, `WITH closed AS (
        UPDATE app.attachment_actions SET state=CASE WHEN action->>'kind'='REPROCESS' THEN 'OBSOLETE' ELSE 'COMPLETE' END
        WHERE id IN(SELECT c.id FROM app.attachment_actions c WHERE c.owner_id=$1 AND c.state='ACCEPTED'
            AND NOT EXISTS(SELECT 1 FROM app.physical_assets a WHERE a.id=c.asset_id AND a.state<>'PURGED')
            ORDER BY c.id LIMIT 32) RETURNING id)
        INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
        SELECT $1,'ACTION_RECEIPT','attachment_action',id,'action-receipt:'||id::text,2147483647 FROM closed
        ON CONFLICT(dedupe_key) DO NOTHING`, owner)
	return err
}

// The worker calls this only after aborting all exact-key multiparts and checking
// object absence. Generic GC receipts deliberately cannot finish account cleanup.
func (s *Store) ConfirmAccountBlobDeleted(
	ctx context.Context,
	job jobs.Job,
	claim storage.DeleteClaim,
) error {
	if job.OwnerID != claim.OwnerID {
		return fault.New("state_conflict")
	}
	if err := s.ConfirmBlobDeleted(ctx, claim); err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := lockAccountCleanup(ctx, tx, job, s.Epoch); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO app.account_deletion_objects(workflow_id,blob_id)
            SELECT $1,id FROM app.blob_objects WHERE id=$2 AND owner_id=$3 AND state='DELETED'
            AND delete_claim=$4 AND recovery_epoch=$5 ON CONFLICT DO NOTHING`, job.AggregateID, claim.BlobID, claim.OwnerID, claim.Token, s.Epoch)
		return err
	})
}
