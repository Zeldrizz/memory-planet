package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func active(status identity.AccountStatus) bool {
	return status.State == "ACTIVE" && status.Provisioned && !status.Blocked && status.Generation > 0 &&
		status.Version > 0
}
func lockOwner(ctx context.Context, tx pgx.Tx, status identity.AccountStatus) error {
	if !active(status) {
		return fault.New("operation_not_allowed")
	}
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO app.owners(id,generation,identity_version) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`,
		status.ID,
		status.Generation,
		status.Version,
	); err != nil {
		return err
	}
	var version, generation int64
	var tombstoned bool
	if err := tx.QueryRow(ctx, `SELECT generation,identity_version,tombstoned FROM app.owners WHERE id=$1 FOR UPDATE`, status.ID).
		Scan(&generation, &version, &tombstoned); err != nil {
		return err
	}
	if tombstoned || generation != status.Generation || version > status.Version {
		return fault.New("state_conflict")
	}
	if version < status.Version {
		_, err := tx.Exec(
			ctx,
			`UPDATE app.owners SET identity_version=$2 WHERE id=$1`,
			status.ID,
			status.Version,
		)
		return err
	}
	return nil
}
func readWorkflow(ctx context.Context, tx pgx.Tx, ref workflow.Reference) (workflow.Record, error) {
	var out workflow.Record
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,state,closed,expires_at,
        admitted,phase,checkpoint,reservation_bytes,coalesce(error_code,''),cleanup_complete,correlation_id::text
        FROM app.workflows WHERE owner_id=$1 AND id=$2 FOR UPDATE`, ref.OwnerID, ref.ID).
		Scan(&out.ID, &out.OwnerID, &out.Kind, &out.Generation, &out.OwnerGeneration, &out.RecoveryEpoch,
			&out.State, &out.Closed, &out.ExpiresAt, &out.Admitted, &out.Phase, &out.Checkpoint, &out.ReservationBytes, &out.ErrorCode, &out.CleanupComplete, &out.CorrelationID)
	return out, err
}

func (s *Store) BeginExport(
	ctx context.Context,
	command workflow.Command,
	status identity.AccountStatus,
) (workflow.Record, error) {
	var out workflow.Record
	if command.OwnerID != status.ID || !workflow.ValidID(status.ID) || len(command.Key) < 1 ||
		len(command.Key) > 128 ||
		len(command.Hash) != 32 {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var id string
		var previous []byte
		err := tx.QueryRow(ctx, `SELECT workflow_id::text,request_hash FROM app.request_receipts WHERE owner_id=$1 AND scope='export' AND key=$2`, status.ID, command.Key).
			Scan(&id, &previous)
		if err == nil {
			if !bytes.Equal(previous, command.Hash) {
				return fault.New("idempotency_conflict")
			}
			out, err = readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var preparing int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.workflows WHERE owner_id=$1 AND NOT admitted AND NOT closed`, status.ID).
			Scan(&preparing); err != nil {
			return err
		}
		if preparing >= 2 {
			return fault.New("archive_capacity_exceeded")
		}
		id = uuid.NewString()
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.workflows(id,owner_id,kind,owner_generation,recovery_epoch,state)
            VALUES($1,$2,'EXPORT',$3,$4,'PENDING')`,
			id,
			status.ID,
			status.Generation,
			s.Epoch,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.request_receipts(owner_id,scope,key,request_hash,workflow_id)
            VALUES($1,'export',$2,$3,$4)`,
			status.ID,
			command.Key,
			command.Hash,
			id,
		); err != nil {
			return err
		}
		out, err = readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
		return err
	})
	return out, err
}
func (s *Store) Workflow(ctx context.Context, ref workflow.Reference) (workflow.Record, error) {
	if !ref.Valid() {
		return workflow.Record{}, fault.New("invalid_request")
	}
	var out workflow.Record
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := lockWorkflowOwner(ctx, tx, ref.OwnerID); err != nil {
			return err
		}
		var err error
		out, err = readWorkflow(ctx, tx, ref)
		return err
	})
	if err != nil {
		return workflow.Record{}, err
	}
	return out, nil
}

func (s *Store) Proof(ctx context.Context, owner, id string) (wire.Proof, error) {
	if !workflow.ValidID(owner) || !workflow.ValidID(id) {
		return wire.Proof{}, fault.New("invalid_request")
	}
	var out wire.Proof
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,state,closed,expires_at
            FROM app.workflows WHERE id=$1 AND owner_id=$2 AND recovery_epoch=$3`, id, owner, s.Epoch).
			Scan(&out.ID, &out.OwnerID, &out.Kind, &out.Generation, &out.OwnerGeneration, &out.RecoveryEpoch, &out.State, &out.Closed, &out.ExpiresAt)
	})
	if err != nil {
		return wire.Proof{}, err
	}
	return out, nil
}
