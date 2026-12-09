package postgres

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func (s *Store) RenewImport(
	ctx context.Context,
	c workflow.Command,
	status identity.AccountStatus,
	id string,
	source uploads.Public,
) error {
	if c.OwnerID != status.ID || !workflow.ValidID(id) || !workflow.ValidID(source.ID) ||
		source.ImportID != id ||
		source.Purpose != "IMPORT" ||
		len(c.Key) < 1 ||
		len(c.Key) > 128 ||
		len(c.Hash) != 32 {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var owned bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.workflows w JOIN app.import_sources s ON s.workflow_id=w.id
   WHERE w.id=$1 AND w.owner_id=$2 AND w.kind='IMPORT' AND w.admitted AND s.upload_id=$3)`, id, status.ID, source.ID).
			Scan(&owned); err != nil {
			return err
		}
		if !owned {
			return fault.New("resource_not_found")
		}
		current, err := readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
		if err != nil {
			return err
		}
		var previous []byte
		var priorID string
		err = tx.QueryRow(ctx, `SELECT workflow_id::text,request_hash FROM app.request_receipts WHERE owner_id=$1 AND scope='import-renew' AND key=$2`, status.ID, c.Key).
			Scan(&priorID, &previous)
		if err == nil {
			if priorID != id || !bytes.Equal(previous, c.Hash) {
				return fault.New("idempotency_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if current.Closed || current.State != "UPLOADING" || !current.ExpiresAt.After(time.Now()) ||
			source.State != "UPLOADING" ||
			!source.ExpiresAt.After(time.Now()) ||
			source.ExpiresAt.After(time.Now().Add(24*time.Hour+time.Minute)) {
			return fault.New("operation_expired")
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.request_receipts(owner_id,scope,key,request_hash,workflow_id) VALUES($1,'import-renew',$2,$3,$4)`,
			status.ID,
			c.Key,
			c.Hash,
			id,
		); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET expires_at=greatest(expires_at,$2),version=version+1,updated_at=now() WHERE id=$1`,
			id,
			source.ExpiresAt,
		)
		return err
	})
}
