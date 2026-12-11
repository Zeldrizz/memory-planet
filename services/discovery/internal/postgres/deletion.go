package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) DeleteAccount(ctx context.Context, c wire.DeleteCommand) (wire.DeleteReceipt, error) {
	out := wire.DeleteReceipt{
		WorkflowID:    c.WorkflowID,
		OwnerID:       c.OwnerID,
		Generation:    c.Generation,
		RecoveryEpoch: s.Epoch,
		Participant:   "discovery",
	}
	if c.RecoveryEpoch != s.Epoch {
		return out, fault.New("state_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.owner_segments(owner_id,generation,desired_revision,tombstoned,dirty)
   VALUES($1,$2,1,true,false) ON CONFLICT(owner_id) DO UPDATE SET
   generation=$2,tombstoned=true,dirty=false,current_build=NULL,build_id=NULL,build_revision=0,build_after=NULL,lease_id=NULL,lease_until=NULL
   WHERE app.owner_segments.generation<=$2`,
			c.OwnerID,
			c.Generation,
		)
		if err != nil {
			return err
		}
		var generation int64
		if err = tx.QueryRow(ctx, `SELECT generation FROM app.owner_segments WHERE owner_id=$1 FOR UPDATE`, c.OwnerID).
			Scan(&generation); err != nil {
			return err
		}
		if generation != c.Generation {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.account_deletions(owner_id,workflow_id,generation,recovery_epoch)
   VALUES($1,$2,$3,$4) ON CONFLICT(owner_id) DO NOTHING`,
			c.OwnerID,
			c.WorkflowID,
			c.Generation,
			c.RecoveryEpoch,
		); err != nil {
			return err
		}
		var previous wire.DeleteCommand
		if err = tx.QueryRow(ctx, `SELECT owner_id::text,workflow_id::text,generation,recovery_epoch::text FROM app.account_deletions WHERE owner_id=$1`, c.OwnerID).
			Scan(&previous.OwnerID, &previous.WorkflowID, &previous.Generation, &previous.RecoveryEpoch); err != nil {
			return err
		}
		if previous != c {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`DELETE FROM app.candidate_points WHERE ctid IN(SELECT ctid FROM app.candidate_points WHERE owner_id=$1 LIMIT 2048)`,
			c.OwnerID,
		); err != nil {
			return err
		}
		if err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.candidate_points WHERE owner_id=$1)`, c.OwnerID).
			Scan(&out.Complete); err != nil {
			return err
		}
		out.Fenced = true
		return nil
	})
	return out, err
}
