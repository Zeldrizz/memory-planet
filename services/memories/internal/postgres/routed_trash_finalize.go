package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// A terminal upload reservation can still have outstanding physical cleanup.
// A cancelled upload with an assigned upload ID therefore needs its receipt.
const memoryPurgeReady = `
    m.state='PURGING'
    AND EXISTS (
        SELECT 1 FROM app.privacy_intents AS p
        WHERE p.owner_id=m.owner_id AND p.targets->>'memory_id'=m.id::text
          AND p.action='MEMORY_PURGE' AND p.state='DURABLE'
          AND p.journal_reference=p.envelope_hash
          AND p.envelope_hash=encode(sha256(p.envelope),'hex')
    )
    AND NOT EXISTS (
        SELECT 1 FROM app.attachment_slots AS a
        WHERE a.owner_id=m.owner_id AND a.memory_id=m.id
          AND NOT (
            a.terminal AND (
                a.state='PURGED'
                OR (a.state='CANCELLED' AND (
                    (a.upload_session_id IS NULL AND a.physical_revision=0 AND a.descriptor='{}'::jsonb)
                    OR EXISTS (
                        SELECT 1 FROM app.attachment_actions AS c
                        WHERE c.owner_id=a.owner_id AND c.asset_id=a.id AND c.kind='CANCEL_UPLOAD'
                          AND c.fence->>'memory_id'=a.memory_id::text AND c.fence->>'upload_id'=a.upload_session_id::text
                          AND c.receipt->>'state'='COMPLETE'
                    )
                ))
            )
          )
    )`

// Finalize clears one record on its authoritative shard once the journal and
// Media have confirmed deletion. Keep identifiers to block another restore.
func (r *RoutedTrash) Finalize(ctx context.Context) (bool, error) {
	candidate, err := r.find(ctx, memoryPurgeReady)
	if err != nil || candidate.ID == "" {
		return false, err
	}
	var finished bool
	err = r.reads.ownedSQL(ctx, candidate.OwnerID, func(ctx context.Context, _ *Store, tx pgx.Tx) error {
		var active bool
		if err := tx.QueryRow(ctx, `
            SELECT state='ACTIVE' AND NOT tombstoned FROM app.subjects WHERE id=$1 FOR UPDATE`,
			candidate.OwnerID).Scan(&active); err != nil || !active {
			return err
		}
		var version int64
		err := tx.QueryRow(ctx, `
            SELECT m.version FROM app.memories AS m
            WHERE m.owner_id=$1 AND m.id=$2 AND m.lifecycle_generation=$3 AND (`+memoryPurgeReady+`)
            FOR UPDATE OF m`, candidate.OwnerID, candidate.ID, candidate.Generation).Scan(&version)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := scrubMemory(ctx, tx, candidate.OwnerID, candidate.ID); err != nil {
			return err
		}
		finished = true
		return auditAs(ctx, tx, candidate.OwnerID, "", "memory.purged", "memory", candidate.ID, version+1)
	})
	return finished && err == nil, err
}

func scrubMemory(ctx context.Context, tx pgx.Tx, owner, id string) error {
	if _, err := tx.Exec(ctx, `
        UPDATE app.memories SET `+purgedMemoryFields+`,
           access_category_id=coalesce((SELECT id FROM app.access_categories WHERE owner_id=$1 AND is_private_system),access_category_id),
           created_by=NULL,trashed_at=NULL,purge_after=NULL
        WHERE owner_id=$1 AND id=$2`, owner, id); err != nil {
		return err
	}
	if err := detachMemoryFromCollections(ctx, tx, owner, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM app.memory_tags WHERE owner_id=$1 AND memory_id=$2`, owner, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
        UPDATE app.attachment_slots SET caption='',display_name='',descriptor='{}'
        WHERE owner_id=$1 AND memory_id=$2`, owner, id); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
        UPDATE app.upload_sagas AS u
        SET state='CANCELLED',error_code='state_conflict',preparation=u.preparation-'input',
            completed_at=coalesce(u.completed_at,now())
        FROM app.attachment_slots AS a
        WHERE u.asset_id=a.id AND u.owner_id=a.owner_id AND a.owner_id=$1 AND a.memory_id=$2`, owner, id)
	return err
}
