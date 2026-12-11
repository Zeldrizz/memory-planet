package postgres

import (
	"context"
	"slices"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// The caller passes the sorted, deduplicated lock set. All commands take the
// same UUID order, including collaboration and changes that revoke access.
func lockCommandSubjects(ctx context.Context, tx pgx.Tx, command memory.Command, users []string) error {
	rows, err := tx.Query(ctx, `SELECT id::text,state='ACTIVE' AND app.live_subject(id)
        FROM app.subjects WHERE id=ANY($1::uuid[]) ORDER BY id FOR UPDATE`, users)
	if err != nil {
		return err
	}
	defer rows.Close()
	active := make(map[string]bool, len(users))
	for rows.Next() {
		var id string
		var allowed bool
		if err = rows.Scan(&id, &allowed); err != nil {
			return err
		}
		active[id] = allowed
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range users {
		allowed, found := active[id]
		if !found {
			return pgx.ErrNoRows
		}
		if !allowed && (id == command.Actor || slices.Contains(command.LockUsers, id)) {
			if id == command.Actor {
				return fault.New("authentication_required")
			}
			return fault.New("resource_not_found")
		}
	}
	return nil
}
