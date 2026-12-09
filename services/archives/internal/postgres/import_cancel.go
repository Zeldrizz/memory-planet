package postgres

import (
	"bytes"
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

// CancelImport commits a permanent negative fence before any remote cleanup.
// A lost reply can be replayed with the same command; it never starts a new job.
func (s *Store) CancelImport(
	ctx context.Context,
	c workflow.Command,
	status identity.AccountStatus,
	id string,
) (workflow.Record, error) {
	var out workflow.Record
	if !workflow.ValidID(id) || c.OwnerID != status.ID || len(c.Key) < 1 || len(c.Key) > 128 ||
		strings.ContainsAny(c.Key, "\r\n") ||
		len(c.Hash) != 32 {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var previousID string
		var previousHash []byte
		err := tx.QueryRow(ctx, `SELECT workflow_id::text,request_hash FROM app.request_receipts
   WHERE owner_id=$1 AND scope='import-cancel' AND key=$2`, status.ID, c.Key).Scan(&previousID, &previousHash)
		replay := err == nil
		if replay && (previousID != id || !bytes.Equal(previousHash, c.Hash)) {
			return fault.New("idempotency_conflict")
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// Never reveal another owner's workflow, including on replay.
		if err = tx.QueryRow(ctx, `SELECT id::text FROM app.workflows
   WHERE id=$1 AND owner_id=$2 AND kind='IMPORT' AND admitted`, id, status.ID).Scan(&previousID); err != nil {
			return err
		}
		out, err = readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
		if err != nil {
			return err
		}
		if !replay {
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.request_receipts(owner_id,scope,key,request_hash,workflow_id)
    VALUES($1,'import-cancel',$2,$3,$4)`,
				status.ID,
				c.Key,
				c.Hash,
				id,
			); err != nil {
				return err
			}
		}
		if out.Closed {
			return nil
		}
		if _, err = tx.Exec(ctx, `UPDATE app.workflows SET closed=true,state='CANCELLED',phase='CLEANUP',
   generation=generation+1,version=version+1,lease_token=NULL,lease_until=NULL,available_at=now(),updated_at=now()
   WHERE id=$1`, id); err != nil {
			return err
		}
		// Per-item status is projected from the terminal workflow by ImportItems.
		// Avoid an unbounded UPDATE of up to 100,000 items inside this command.
		out, err = readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
		if err != nil {
			return err
		}
		return audit(ctx, tx, status.ID, "import.cancelled", "import", id, 0)
	})
	return out, err
}

func (s *Store) ImportForUpload(
	ctx context.Context,
	status identity.AccountStatus,
	uploadID string,
) (string, error) {
	var id string
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT w.id::text FROM app.workflows w JOIN app.import_sources s ON s.workflow_id=w.id
   WHERE s.upload_id=$1 AND w.owner_id=$2 AND w.kind='IMPORT' AND w.admitted`, uploadID, status.ID).
			Scan(&id)
	})
	return id, err
}
