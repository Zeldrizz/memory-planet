package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func audit(ctx context.Context, tx pgx.Tx, owner, action, kind, id string, version int64) error {
	_, err := tx.Exec(
		ctx,
		`INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,entity_version) VALUES($1,$1,$2,$3,$4,nullif($5,0))`,
		owner,
		action,
		kind,
		id,
		version,
	)
	return err
}
