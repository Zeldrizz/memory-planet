package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) DeleteAccount(
	ctx context.Context,
	proof wire.DeleteProof,
	status wire.AccountStatus,
) (wire.DeleteReceipt, error) {
	c := proof.Command
	out := wire.DeleteReceipt{
		WorkflowID:    c.WorkflowID,
		OwnerID:       c.OwnerID,
		Generation:    c.Generation,
		RecoveryEpoch: s.Epoch,
		Participant:   "archives",
	}
	if c.RecoveryEpoch != s.Epoch || status.ID != c.OwnerID || status.Generation != c.Generation ||
		proof.JournalReference == "" {
		return out, fault.New("state_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.owners(id,generation,identity_version,tombstoned) VALUES($1,$2,$3,true)
            ON CONFLICT(id) DO UPDATE SET generation=$2,identity_version=greatest(app.owners.identity_version,$3),tombstoned=true
            WHERE app.owners.generation<=$2`,
			c.OwnerID,
			c.Generation,
			status.Version,
		); err != nil {
			return err
		}
		var generation int64
		if err := tx.QueryRow(ctx, `SELECT generation FROM app.owners WHERE id=$1 FOR UPDATE`, c.OwnerID).
			Scan(&generation); err != nil {
			return err
		}
		if generation != c.Generation {
			return fault.New("state_conflict")
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.account_deletions(workflow_id,owner_id,generation,recovery_epoch,journal_reference)
            VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id) DO NOTHING`,
			c.WorkflowID,
			c.OwnerID,
			c.Generation,
			s.Epoch,
			proof.JournalReference,
		); err != nil {
			return err
		}
		var previous wire.DeleteProof
		if err := tx.QueryRow(ctx, `SELECT workflow_id::text,owner_id::text,generation,recovery_epoch::text,journal_reference
            FROM app.account_deletions WHERE owner_id=$1`, c.OwnerID).
			Scan(&previous.Command.WorkflowID, &previous.Command.OwnerID, &previous.Command.Generation, &previous.Command.RecoveryEpoch, &previous.JournalReference); err != nil {
			return err
		}
		if previous != proof {
			return fault.New("state_conflict")
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET closed=true,state='CANCELLED',generation=generation+CASE WHEN closed THEN 0 ELSE 1 END,phase='CLEANUP',
            reports_retained=false,cleanup_complete=false,
            lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now()
            WHERE id IN(SELECT id FROM app.workflows WHERE owner_id=$1 AND (NOT closed OR reports_retained) ORDER BY id LIMIT 20 FOR UPDATE)`,
			c.OwnerID,
		); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.workflows WHERE owner_id=$1 AND (NOT closed OR NOT cleanup_complete))`, c.OwnerID).
			Scan(&out.Complete); err != nil {
			return err
		}
		if out.Complete {
			if _, err := tx.Exec(
				ctx,
				`UPDATE app.account_deletions SET completed_at=coalesce(completed_at,now()) WHERE workflow_id=$1`,
				c.WorkflowID,
			); err != nil {
				return err
			}
		}
		out.Fenced = true
		return nil
	})
	return out, err
}
