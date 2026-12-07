package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/command"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) Profile(ctx context.Context, actor string) (identity.User, error) {
	return scanUser(
		s.Pool.QueryRow(ctx, `SELECT `+userColumns+` FROM app.users WHERE id=$1 AND state='ACTIVE'`, actor),
	)
}

func (s *Store) UpdateProfile(ctx context.Context, session identity.Session, c wire.Metadata,
	version int64, value identity.User) (wire.Mutation, error) {
	return s.command(ctx, session, c, "PATCH /api/v1/me", func(tx pgx.Tx) (wire.Mutation, error) {
		out := wire.Mutation{ID: session.User.ID, Status: 200}
		var generation int64
		err := tx.QueryRow(
			ctx,
			`
			UPDATE app.users SET display_name=$3,locale=$4,display_timezone=$5,
			avatar=$6,map_preferences=$7,version=version+1,updated_at=now()
			WHERE id=$1 AND version=$2 AND state='ACTIVE' RETURNING generation`,
			session.User.ID,
			version,
			value.DisplayName,
			value.Locale,
			value.Timezone,
			value.Avatar,
			value.MapPreferences,
		).Scan(&generation)
		if err == pgx.ErrNoRows {
			return out, fault.New("version_conflict")
		}
		if err != nil {
			return out, err
		}
		if err = audit(ctx, tx, out.ID, "profile.updated", "user", out.ID, version+1); err != nil {
			return out, err
		}
		return out, s.accountEvent(ctx, tx, out.ID, "profile_updated", version+1, generation)
	})
}
