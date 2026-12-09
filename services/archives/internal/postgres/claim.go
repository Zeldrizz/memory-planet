package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/fault"
)

type workflowOwner struct {
	generation int64
	tombstoned bool
}

// All ordinary workflow locks follow the same order: owner, then workflow.
// Cleanup may advance after a tombstone; it still needs that owner's lock.
func lockWorkflowOwner(ctx context.Context, tx pgx.Tx, id string) (workflowOwner, error) {
	var owner workflowOwner
	err := tx.QueryRow(ctx, `SELECT generation,tombstoned
        FROM app.owners WHERE id=$1 FOR UPDATE`, id).
		Scan(&owner.generation, &owner.tombstoned)
	return owner, err
}

func (s *Store) Claim(ctx context.Context, ref workflow.Reference) (*workflow.Lease, error) {
	if !ref.Valid() {
		return nil, fault.New("invalid_request")
	}
	var out *workflow.Lease
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = s.claimWorkflow(ctx, tx, ref)
		return err
	})
	return claimedResult(out, err)
}

// ClaimNext is the single-store technical scan. The routed repository replaces
// placement discovery with active bucket windows and calls Claim on an exact
// owner/reference after closing the lead scan transaction.
func (s *Store) ClaimNext(ctx context.Context) (*workflow.Lease, error) {
	var out *workflow.Lease
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var ref workflow.Reference
		err := tx.QueryRow(ctx, `SELECT w.owner_id::text,w.id::text
            FROM app.workflows w JOIN app.owners o ON o.id=w.owner_id
            WHERE w.recovery_epoch=$1 AND NOT w.cleanup_complete
              AND w.phase IN('SNAPSHOT','ESTIMATE','RESERVE','EXPORT','RETAIN','CLEANUP',
                'IMPORT_RESERVE','IMPORT_UPLOAD','IMPORT_WAIT','IMPORT_VALIDATE','IMPORT_APPLY','IMPORT_RETAIN')
              AND w.available_at<=clock_timestamp()
              AND (w.lease_until IS NULL OR w.lease_until<clock_timestamp())
              AND (w.phase='CLEANUP' OR (NOT o.tombstoned AND o.generation=w.owner_generation
                AND w.expires_at>clock_timestamp()))
            ORDER BY w.available_at,w.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED`, s.Epoch).
			Scan(&ref.OwnerID, &ref.ID)
		if err != nil {
			return err
		}
		out, err = s.claimWorkflow(ctx, tx, ref)
		return err
	})
	return claimedResult(out, err)
}

func (s *Store) claimWorkflow(ctx context.Context, tx pgx.Tx, ref workflow.Reference) (*workflow.Lease, error) {
	owner, err := lockWorkflowOwner(ctx, tx, ref.OwnerID)
	if err != nil {
		return nil, err
	}
	var selected string
	err = tx.QueryRow(ctx, `SELECT id::text FROM app.workflows
        WHERE owner_id=$1 AND id=$2 AND recovery_epoch=$3 AND NOT cleanup_complete
          AND phase IN('SNAPSHOT','ESTIMATE','RESERVE','EXPORT','RETAIN','CLEANUP',
            'IMPORT_RESERVE','IMPORT_UPLOAD','IMPORT_WAIT','IMPORT_VALIDATE','IMPORT_APPLY','IMPORT_RETAIN')
          AND available_at<=clock_timestamp()
          AND (lease_until IS NULL OR lease_until<clock_timestamp())
          AND (phase='CLEANUP' OR (NOT $4 AND owner_generation=$5 AND expires_at>clock_timestamp()))
        FOR UPDATE SKIP LOCKED`, ref.OwnerID, ref.ID, s.Epoch, owner.tombstoned, owner.generation).
		Scan(&selected)
	if err != nil {
		return nil, err
	}
	var out workflow.Lease
	out.Record, err = readWorkflow(ctx, tx, ref)
	if err != nil {
		return nil, err
	}
	if out.Phase == "EXPORT" {
		if _, err = tx.Exec(ctx, `UPDATE app.workflows SET state='RUNNING'
            WHERE owner_id=$1 AND id=$2 AND state='PENDING'`, ref.OwnerID, selected); err != nil {
			return nil, err
		}
		out.State = "RUNNING"
	}
	out.Token = uuid.NewString()
	err = tx.QueryRow(ctx, `UPDATE app.workflows
        SET lease_token=$3,lease_until=clock_timestamp()+interval '90 seconds',attempts=attempts+1
        WHERE owner_id=$1 AND id=$2 RETURNING lease_until`, ref.OwnerID, selected, out.Token).
		Scan(&out.Until)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func claimedResult(out *workflow.Lease, err error) (*workflow.Lease, error) {
	if fault.Code(err) == "resource_not_found" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}
