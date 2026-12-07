package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/deletion"
	"memoryplanet/platform/fault"
)

// FenceAccount commits the owner tombstone before any network call or physical
// work. It also handles a delete delivered before provisioning; late ensure can
// never recreate an active storage account.
func (s *Store) FenceAccount(
	ctx context.Context,
	command wire.DeleteCommand,
	status wire.AccountStatus,
) (wire.DeleteReceipt, error) {
	out := wire.DeleteReceipt{
		WorkflowID:    command.WorkflowID,
		OwnerID:       command.OwnerID,
		Generation:    command.Generation,
		RecoveryEpoch: command.RecoveryEpoch,
		Participant:   "media",
	}
	if !deletion.ValidCommand(command, s.Epoch) || status.ID != command.OwnerID ||
		status.Generation != command.Generation ||
		status.Version < 1 ||
		(status.State != "DELETING" && status.State != "DELETED") {
		return out, fault.New("state_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,tombstoned,limit_bytes)
            VALUES($1,$2,$3,true,0) ON CONFLICT DO NOTHING`,
			command.OwnerID,
			command.Generation,
			status.Version,
		)
		if err != nil {
			return err
		}
		var generation, version int64
		if err = tx.QueryRow(ctx, `SELECT generation,identity_version FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, command.OwnerID).
			Scan(&generation, &version); err != nil {
			return err
		}
		if generation > command.Generation || version > status.Version {
			return fault.New("state_conflict")
		}
		var previous wire.DeleteCommand
		var completed *time.Time
		err = tx.QueryRow(ctx, `SELECT workflow_id::text,owner_id::text,generation,recovery_epoch::text,completed_at
            FROM app.account_deletions WHERE owner_id=$1 OR workflow_id=$2`, command.OwnerID, command.WorkflowID).
			Scan(&previous.WorkflowID, &previous.OwnerID, &previous.Generation, &previous.RecoveryEpoch, &completed)
		if err == nil {
			if previous != command {
				return fault.New("state_conflict")
			}
		} else if errors.Is(err, pgx.ErrNoRows) {
			_, err = tx.Exec(
				ctx,
				`INSERT INTO app.account_deletions(workflow_id,owner_id,generation,recovery_epoch)
                VALUES($1,$2,$3,$4)`,
				command.WorkflowID,
				command.OwnerID,
				command.Generation,
				command.RecoveryEpoch,
			)
			if err != nil {
				return err
			}
		} else {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.storage_accounts SET tombstoned=true,generation=$2,identity_version=$3,
            version=version+1,updated_at=now() WHERE owner_id=$1 AND (NOT tombstoned OR generation<>$2 OR identity_version<>$3)`,
			command.OwnerID,
			command.Generation,
			status.Version,
		)
		if err != nil {
			return err
		}
		out.Fenced = true
		out.Complete = completed != nil
		return nil
	})
	return out, err
}

// Called with a canonical proof fetched by the application service, never with
// a proof accepted from an untrusted request. The reference is immutable.
func (s *Store) AdmitAccountCleanup(ctx context.Context, proof wire.DeleteProof) error {
	if !deletion.ValidProof(proof, s.Epoch) {
		return fault.New("invalid_request")
	}
	c := proof.Command
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var owner string
		if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts
            WHERE owner_id=$1 AND tombstoned AND generation=$2 FOR UPDATE`, c.OwnerID, c.Generation).Scan(&owner); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE app.account_deletions SET journal_reference=$5
            WHERE workflow_id=$1 AND owner_id=$2 AND generation=$3 AND recovery_epoch=$4
            AND (journal_reference IS NULL OR journal_reference=$5)`, c.WorkflowID, owner, c.Generation, c.RecoveryEpoch, proof.JournalReference)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key,max_attempts)
            VALUES($1,'ACCOUNT_CLEANUP','account_deletion',$2,$3,$4,2147483647) ON CONFLICT(dedupe_key) DO NOTHING`,
			owner,
			c.WorkflowID,
			c.Generation,
			"account-cleanup:"+c.RecoveryEpoch+":"+c.WorkflowID,
		)
		return err
	})
}
