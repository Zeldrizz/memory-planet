package postgres

import (
	"context"
	"slices"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

type participantReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func collaborationOwners(ctx context.Context, reader participantReader, memoryID string, albums []string) ([]string, error) {
	rows, err := reader.Query(ctx, `
        SELECT owner_id::text FROM app.memories WHERE id=NULLIF($1,'')::uuid
        UNION
        SELECT c.owner_id::text FROM app.collections c
        WHERE c.id=ANY(coalesce($2::uuid[],'{}'::uuid[]))
            OR EXISTS (SELECT 1 FROM app.collection_memories cm WHERE cm.collection_id=c.id AND cm.memory_id=NULLIF($1,'')::uuid)
        ORDER BY 1`, memoryID, albums)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var owners []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		owners = append(owners, id)
	}
	return owners, rows.Err()
}

// Permission writers lock participant accounts in the same order as friendship,
// block and album updates. Recheck the graph after locking: membership may have
// changed between discovery and the transaction, in which case the caller retries.
func (s *Store) collaborationCommand(ctx context.Context, c memory.Command, id string, albums []string) (memory.Command, error) {
	owners, err := collaborationOwners(ctx, s.Pool, id, albums)
	c.LockParticipants = append(c.LockParticipants, owners...)
	return c, err
}

func verifyCollaborationLocks(ctx context.Context, tx pgx.Tx, c memory.Command, id string, albums []string) error {
	owners, err := collaborationOwners(ctx, tx, id, albums)
	if err != nil {
		return err
	}
	for _, owner := range owners {
		if owner != c.Actor && !slices.Contains(c.LockUsers, owner) && !slices.Contains(c.LockParticipants, owner) {
			return fault.New("state_conflict")
		}
	}
	return nil
}

func lockedEditableMemory(ctx context.Context, tx pgx.Tx, actor, id string) (memory.Record, error) {
	var owner string
	if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.memories m WHERE id=$1 AND (m.owner_id=$2 OR app.can_edit_memory($2,m))`, id, actor).Scan(&owner); err != nil {
		return memory.Record{}, err
	}
	// Internal state must include all classifications. Returning a viewer-filtered
	// projection here could silently remove an author's private album membership.
	return lockedMemory(ctx, tx, owner, id)
}

// Removing a published contribution is album moderation, not shared editing.
// Its creator can still do this after disabling collaboration; drafts stay private.
func lockedRemovableCollectionMemory(ctx context.Context, tx pgx.Tx, actor, album, id string) (memory.Record, error) {
	var owner string
	err := tx.QueryRow(ctx, `SELECT m.owner_id::text FROM app.memories m
        WHERE m.id=$1 AND app.can_view_memory($2,m) AND (
            m.owner_id=$2 OR (m.state='PUBLISHED' AND EXISTS (
                SELECT 1 FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
                WHERE cm.memory_id=m.id AND c.id=$3 AND c.owner_id=$2)))`, id, actor, album).Scan(&owner)
	if err != nil {
		return memory.Record{}, err
	}
	return lockedMemory(ctx, tx, owner, id)
}

func validateCollectionChanges(ctx context.Context, tx pgx.Tx, owner, id string, albums []string) error {
	var allowed bool
	err := tx.QueryRow(ctx, `SELECT NOT EXISTS (
        SELECT 1 FROM unnest(coalesce($3::uuid[],'{}'::uuid[])) requested(id)
        LEFT JOIN app.collections c ON c.id=requested.id
        WHERE c.id IS NULL OR NOT (
            c.owner_id=$1
            OR EXISTS(SELECT 1 FROM app.collection_memories cm WHERE cm.collection_id=c.id AND cm.memory_id=$2 AND cm.owner_id=$1)))`, owner, id, albums).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return fault.New("operation_not_allowed")
	}
	return nil
}

func (s *Store) attachmentCommand(ctx context.Context, c memory.Command, asset string) (memory.Command, error) {
	var memoryID string
	if err := s.Pool.QueryRow(ctx, `SELECT memory_id::text FROM app.attachment_slots WHERE id=$1`, asset).Scan(&memoryID); err != nil {
		return c, err
	}
	return s.collaborationCommand(ctx, c, memoryID, nil)
}
