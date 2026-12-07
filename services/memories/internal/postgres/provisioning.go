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
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		var generation int64
		var state string
		var tombstoned bool
		if err := tx.QueryRow(ctx, `SELECT generation,state,tombstoned FROM app.subjects WHERE id=$1 FOR UPDATE`,
			command.OwnerID).
			Scan(&generation, &state, &tombstoned); err != nil {
			return err
		}
		if tombstoned || generation != command.Generation ||
			(state != "ACTIVE" && state != "PENDING_VERIFICATION") {
			return fault.New("state_conflict")
		}
		var previous wire.ProvisionCommand
		err := tx.QueryRow(ctx, `SELECT workflow_id::text,owner_id::text,generation,recovery_epoch::text
   FROM app.account_provisioning WHERE owner_id=$1 OR workflow_id=$2`, command.OwnerID, command.WorkflowID).
			Scan(&previous.WorkflowID, &previous.OwnerID, &previous.Generation, &previous.RecoveryEpoch)
		if err == nil {
			if previous != command {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.owner_revisions(owner_id) VALUES($1) ON CONFLICT DO NOTHING`,
			command.OwnerID,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.access_categories(owner_id,name,normalized_name,is_private_system)
   VALUES($1,'Личное','private',true) ON CONFLICT DO NOTHING`,
			command.OwnerID,
		); err != nil {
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
