package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

func (s *Store) OrderMedia(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	ids []string,
) (memory.Mutation, error) {
	if len(ids) > 1000 {
		return memory.Mutation{}, fault.New("invalid_request")
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		parsed, e := uuid.Parse(id)
		if e != nil || seen[parsed.String()] {
			return memory.Mutation{}, fault.New("invalid_request")
		}
		seen[parsed.String()] = true
	}
	var err error
	c, err = s.collaborationCommand(ctx, c, id, nil)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 200}
		m, e := lockedEditableMemory(ctx, tx, c.Actor, id)
		if e != nil {
			return out, e
		}
		if m.State != "DRAFT" && m.State != "PUBLISHED" {
			return out, fault.New("state_conflict")
		}
		if m.Version != version {
			return out, fault.New("version_conflict")
		}
		var total, matched int
		if e = tx.QueryRow(ctx, `
		SELECT count(*),
		    count(*) FILTER (
		        WHERE id = ANY ($2::uuid[])
		    )
		FROM app.attachment_slots
		WHERE memory_id = $1
		    AND state NOT IN ('RESERVED', 'PURGING', 'PURGED', 'CANCELLED')
		`, id, ids).Scan(&total, &matched); e != nil {
			return out, e
		}
		if total != len(ids) || matched != len(ids) {
			return out, fault.New("state_conflict")
		}
		if _, e = tx.Exec(ctx, `
		UPDATE app.attachment_slots a
		SET position = ordering.n,
		    version = version + 1,
		    updated_at = now()
		FROM unnest($2::uuid[]) WITH ORDINALITY AS ordering (id, n)
		WHERE a.memory_id = $1
		    AND a.id = ordering.id
		`, id, ids); e != nil {
			return out, e
		}
		if _, e = tx.Exec(
			ctx,
			`UPDATE app.memories SET version=version+1,updated_at=now() WHERE id=$1`,
			id,
		); e != nil {
			return out, e
		}
		return out, auditAs(ctx, tx, m.OwnerID, c.Actor, "memory.media_reordered", "memory", id, version+1)
	})
}
