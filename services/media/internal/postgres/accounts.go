package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) Provision(
	ctx context.Context,
	command wire.ProvisionCommand,
	status wire.AccountStatus,
) error {
	if command.RecoveryEpoch != s.Epoch || status.ID != command.OwnerID ||
		status.Generation != command.Generation || status.Version < 1 ||
		(status.State != "ACTIVE" && status.State != "PENDING_VERIFICATION") {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		// The helper pins policy lineage before account locks. New accounts
		// start at today's policy; existing rows retain their historical marker.
		if _, err := tx.Exec(ctx, `INSERT INTO app.storage_accounts
            (owner_id,generation,identity_version,limit_bytes,policy_applied_version)
            SELECT $1,$2,$3,policy.default_limit_bytes,
                CASE WHEN policy.genesis_version IS NULL THEN NULL ELSE policy.version END
            FROM app.current_quota_policy() AS policy ON CONFLICT DO NOTHING`,
			command.OwnerID, command.Generation, status.Version); err != nil {
			return err
		}
		var generation int64
		var tombstoned bool
		if err := tx.QueryRow(ctx, `SELECT generation,tombstoned FROM app.storage_accounts
            WHERE owner_id=$1 FOR UPDATE`, command.OwnerID).Scan(&generation, &tombstoned); err != nil {
			return err
		}
		if tombstoned || generation != command.Generation {
			return fault.New("state_conflict")
		}
		var old wire.ProvisionCommand
		err := tx.QueryRow(ctx, `SELECT workflow_id::text,owner_id::text,generation,recovery_epoch::text
            FROM app.account_provisioning WHERE owner_id=$1 OR workflow_id=$2`, command.OwnerID, command.WorkflowID).
			Scan(&old.WorkflowID, &old.OwnerID, &old.Generation, &old.RecoveryEpoch)
		if err == nil {
			if old != command {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.account_provisioning(workflow_id,owner_id,generation,recovery_epoch)
            VALUES($1,$2,$3,$4)`,
			command.WorkflowID,
			command.OwnerID,
			command.Generation,
			command.RecoveryEpoch,
		)
		return err
	})
}

// lockAccount rejects old owner generations even if an earlier authority read
// raced account deletion. It never creates an account or clears a tombstone.
func lockAccount(ctx context.Context, tx pgx.Tx, status wire.AccountStatus) error {
	if _, err := tx.Exec(ctx, `SELECT app.materialize_quota_accounts($1::uuid[])`, []string{status.ID}); err != nil {
		return err
	}
	var generation, version int64
	var tombstoned bool
	if err := tx.QueryRow(ctx, `SELECT generation,identity_version,tombstoned FROM app.storage_accounts
        WHERE owner_id=$1 FOR UPDATE`, status.ID).Scan(&generation, &version, &tombstoned); err != nil {
		return err
	}
	if tombstoned || generation != status.Generation || status.Version < version {
		return fault.New("state_conflict")
	}
	if status.Version > version {
		_, err := tx.Exec(
			ctx,
			`UPDATE app.storage_accounts SET identity_version=$2 WHERE owner_id=$1`,
			status.ID,
			status.Version,
		)
		return err
	}
	return nil
}
