package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/provisioning"
	"memoryplanet/platform/fault"
)

func (s *Store) ClaimProvisioning(ctx context.Context) (provisioning.Work, error) {
	return s.claimProvisioning(ctx, nil, nil)
}

func (s *Store) claimProvisioning(ctx context.Context, owner, workflow any) (provisioning.Work, error) {
	var work provisioning.Work
	work.Lease = uuid.NewString()
	work.Command.RecoveryEpoch = s.Epoch
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
  WITH candidate AS (
   SELECT p.id FROM app.account_provisioning p JOIN app.users u ON u.id=p.owner_id
   WHERE p.state='PENDING' AND p.available_at<=clock_timestamp()
    AND (p.lease_until IS NULL OR p.lease_until<clock_timestamp())
    AND ($2::uuid IS NULL OR p.owner_id=$2) AND ($3::uuid IS NULL OR p.id=$3)
    AND u.generation=p.generation AND u.state IN('ACTIVE','PENDING_VERIFICATION') AND u.blocked_at IS NULL
   ORDER BY p.available_at,p.id FOR UPDATE OF p SKIP LOCKED LIMIT 1
  )
  UPDATE app.account_provisioning p SET lease_token=$1,lease_until=clock_timestamp()+interval '30 seconds',attempts=least(attempts,2147483646)+1
  FROM candidate WHERE p.id=candidate.id
  RETURNING p.id::text,p.owner_id::text,p.generation,p.memories_done,p.media_done
 `, work.Lease, owner, workflow).Scan(&work.Command.WorkflowID, &work.Command.OwnerID, &work.Command.Generation, &work.MemoriesDone, &work.MediaDone)
	})
	if errors.Is(err, pgx.ErrNoRows) || fault.Code(err) == "resource_not_found" {
		return work, provisioning.ErrEmpty
	}
	return work, Translate(err)
}

func (s *Store) CompleteProvisioningStep(
	ctx context.Context,
	work provisioning.Work,
	participant string,
) error {
	if participant != "memories" && participant != "media" {
		return errors.New("invalid provisioning participant")
	}
	if work.Command.RecoveryEpoch != s.Epoch {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var state string
		var generation, version int64
		if err := tx.QueryRow(ctx, `SELECT state,generation,version FROM app.users WHERE id=$1 FOR UPDATE`, work.Command.OwnerID).
			Scan(&state, &generation, &version); err != nil {
			return err
		}
		if generation != work.Command.Generation || (state != "ACTIVE" && state != "PENDING_VERIFICATION") {
			return fault.New("state_conflict")
		}
		var memoriesDone, mediaDone bool
		column := "memories_done"
		if participant == "media" {
			column = "media_done"
		}
		err := tx.QueryRow(ctx, `UPDATE app.account_provisioning SET `+column+`=true
   WHERE id=$1 AND owner_id=$2 AND generation=$3 AND lease_token=$4 AND lease_until>clock_timestamp() AND state='PENDING'
   RETURNING memories_done,media_done`, work.Command.WorkflowID, work.Command.OwnerID, work.Command.Generation, work.Lease).Scan(&memoriesDone, &mediaDone)
		if err != nil {
			return err
		}
		if !memoriesDone || !mediaDone {
			return nil
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.users SET provisioned_at=clock_timestamp() WHERE id=$1`,
			work.Command.OwnerID,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.account_provisioning SET state='SUCCEEDED',completed_at=clock_timestamp(),lease_token=NULL,lease_until=NULL WHERE id=$1`,
			work.Command.WorkflowID,
		); err != nil {
			return err
		}
		return s.accountEvent(ctx, tx, work.Command.OwnerID, "provisioned", version, generation)
	})
}

func (s *Store) RetryProvisioning(ctx context.Context, work provisioning.Work) error {
	if work.Command.RecoveryEpoch != s.Epoch {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.account_provisioning SET lease_token=NULL,lease_until=NULL,
 available_at=clock_timestamp()+make_interval(secs=>least(60,least(attempts,8)*least(attempts,8)))
 WHERE id=$1 AND lease_token=$2 AND state='PENDING' AND owner_id=$3 AND generation=$4`, work.Command.WorkflowID, work.Lease, work.Command.OwnerID, work.Command.Generation)
		return err
	})
}
