package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
)

// fenceMemoryAttachments runs under the owner/memory locks already held by the
// lifecycle command. READY references survive trash/restore; unfinished work
// receives a durable cancellation and cannot activate in a later lifecycle.
func (s *Store) fenceMemoryAttachments(
	ctx context.Context,
	tx pgx.Tx,
	record memory.Record,
	change memory.LifecycleChange,
	intent string,
) error {
	if !change.EnterTrash && !change.Restore && !change.Purge {
		return nil
	}
	rows, err := tx.Query(
		ctx,
		`SELECT id::text FROM app.attachment_slots WHERE memory_id=$1 AND NOT terminal ORDER BY id`,
		record.ID,
	)
	if err != nil {
		return err
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	next := record.Generation + 1
	for _, id := range ids {
		current, err := loadSlot(ctx, tx, id, s.Epoch)
		if err != nil {
			return err
		}
		if change.Purge {
			if err = saveAction(ctx, tx, current, "DETACH", 0, intent); err != nil {
				return err
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET state='PURGING',terminal=true,generation=generation+1,
    memory_generation=$2,version=version+1,updated_at=now() WHERE id=$1`,
				id,
				next,
			); err != nil {
				return err
			}
			continue
		}
		if current.State == "READY" {
			// The exact existing manifest is retained. No old callback is accepted on
			// the new fence, and an unrelated manifest cannot replace this reference.
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET memory_generation=$2,updated_at=now() WHERE id=$1`,
				id,
				next,
			); err != nil {
				return err
			}
			continue
		}
		if current.State == "RESERVED" {
			if err = saveAction(ctx, tx, current, "CANCEL_UPLOAD", 0, intent); err != nil {
				return err
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET state='CANCELLED',terminal=true,generation=generation+1,
             memory_generation=$2,updated_at=now() WHERE id=$1`,
				id,
				next,
			); err != nil {
				return err
			}
			continue
		}
		if !change.Restore {
			if err = saveAction(ctx, tx, current, "CANCEL_UPLOAD", 0, intent); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `UPDATE app.attachment_slots SET state='FAILED',generation=generation+1,
    physical_revision=0,physical_hash=NULL,version=version+1,failure_code='lifecycle_changed',
    memory_generation=$2,descriptor=jsonb_set(descriptor,'{retryable}','false'::jsonb),updated_at=now() WHERE id=$1`, id, next); err != nil {
				return err
			}
		} else {
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET memory_generation=$2,updated_at=now() WHERE id=$1`,
				id,
				next,
			); err != nil {
				return err
			}
		}
	}
	return nil
}
