package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

// SetCollectionMemory adopts the album audience. Both resource versions advance
// so a stale memory editor cannot overwrite this change.
func (s *Store) SetCollectionMemory(
	ctx context.Context,
	c memory.Command,
	collectionID, memoryID string,
	version int64,
	add bool,
	keys securetoken.Keyring,
) (memory.Mutation, error) {
	var err error
	c, err = s.collaborationCommand(ctx, c, memoryID, []string{collectionID})
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		if err := verifyCollaborationLocks(ctx, tx, c, memoryID, []string{collectionID}); err != nil {
			return memory.Mutation{}, err
		}
		out := memory.Mutation{ID: collectionID, Status: 200}
		var collectionOwner string
		var currentVersion int64
		var contribute bool
		if err := tx.QueryRow(ctx, `SELECT owner_id::text,version,app.can_contribute_collection($2,c)
            FROM app.collections c WHERE id=$1 FOR UPDATE`, collectionID, c.Actor).Scan(&collectionOwner, &currentVersion, &contribute); err != nil {
			return out, err
		}
		if currentVersion != version {
			return out, fault.New("version_conflict")
		}
		// Linking records never transfers storage between accounts.
		// Legacy cross-owner memberships remain removable by their original owners.
		var m memory.Record
		var err error
		if add {
			m, err = lockedEditableMemory(ctx, tx, c.Actor, memoryID)
		} else {
			m, err = lockedRemovableCollectionMemory(ctx, tx, c.Actor, collectionID, memoryID)
		}
		if err != nil {
			return out, err
		}
		if add && !contribute {
			return out, fault.New("operation_not_allowed")
		}
		if !add && m.OwnerID != c.Actor && collectionOwner != c.Actor {
			return out, fault.New("operation_not_allowed")
		}
		if m.State != "DRAFT" && m.State != "PUBLISHED" {
			return out, fault.New("state_conflict")
		}
		var exists bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.collection_memories WHERE collection_id=$1 AND memory_id=$2)`, collectionID, memoryID).
			Scan(&exists); err != nil {
			return out, err
		}
		if exists == add {
			return out, nil
		}
		if add && m.OwnerID != collectionOwner {
			return out, fault.Invalid("collection_ids", "Создайте воспоминание сразу в совместном альбоме: оно будет храниться у его владельца.")
		}
		if add {
			var count int
			if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.collection_memories WHERE memory_id=$1`, memoryID).
				Scan(&count); err != nil {
				return out, err
			}
			if count >= 100 {
				return out, fault.Invalid("collection_ids", "Слишком много связей.")
			}
			_, err = tx.Exec(ctx, `
			INSERT INTO
			    app.collection_memories (owner_id, collection_id, memory_id, position)
			VALUES
			    (
			        $1,
			        $2,
			        $3,
			        (
			            SELECT coalesce(max(position), 0) + 1
			            FROM app.collection_memories
			            WHERE collection_id = $2
			        )
			    )
			`, m.OwnerID, collectionID, memoryID)
		} else {
			_, err = tx.Exec(
				ctx,
				`DELETE FROM app.collection_memories WHERE collection_id=$1 AND memory_id=$2`,
				collectionID,
				memoryID,
			)
		}
		if err != nil {
			return out, err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.collections SET version=version+1,updated_at=now() WHERE id=$1`,
			collectionID,
		); err != nil {
			return out, err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.memories SET version=version+1,updated_at=now(),
                access_category_id=(SELECT id FROM app.access_categories WHERE owner_id=$2 AND is_private_system) WHERE id=$1`,
			memoryID, m.OwnerID,
		); err != nil {
			return out, err
		}
		out.OperationID, err = privacyIntent(ctx, tx, keys, m.OwnerID, "MEMORY_PRIVATE", map[string]string{"memory_id": memoryID})
		if err != nil {
			return out, err
		}
		out.Status = 202
		return out, auditAs(
			ctx,
			tx,
			collectionOwner, c.Actor,
			"collection.membership_changed",
			"collection",
			collectionID,
			version+1,
		)
	})
}

// Detaching a single memory invalidates album revisions in the same transaction.
func detachMemoryFromCollections(ctx context.Context, tx pgx.Tx, owner, memoryID string) error {
	_, err := tx.Exec(ctx, `
		WITH detached AS (
		    DELETE FROM app.collection_memories
		    WHERE owner_id=$1 AND memory_id=$2
		    RETURNING collection_id
		)
		UPDATE app.collections AS c
		SET version=c.version+1,updated_at=now()
		FROM detached
		WHERE c.id=detached.collection_id`, owner, memoryID)
	return err
}
