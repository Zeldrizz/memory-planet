package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/fault"
)

// The caller holds the administrative advisory lock, then this target row.
// Role changes follow the same order, so a newly appointed administrator
// cannot be blocked by a command which checked its role before the appointment.
func (s *Store) changeAccountTarget(ctx context.Context, tx pgx.Tx, c wire.Command) (string, error) {
	var state string
	var version int64
	if err := tx.QueryRow(ctx, `SELECT state,version FROM app.users WHERE id=$1 FOR UPDATE`, c.TargetID).Scan(&state, &version); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", fault.New("resource_not_found")
		}
		return "", err
	}
	var administrator bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.account_administrators WHERE user_id=$1)`, c.TargetID).Scan(&administrator); err != nil {
		return "", err
	}
	if c.TargetID == c.ActorID || administrator {
		return "", fault.New("operation_not_allowed")
	}
	if state != "ACTIVE" && state != "PENDING_VERIFICATION" {
		return "", fault.New("state_conflict")
	}
	if version != c.ExpectedVersion {
		return "", fault.New("version_conflict")
	}
	action := c.Action
	if action == "account.block" {
		if _, err := tx.Exec(ctx, `UPDATE app.users SET blocked_at=CASE WHEN $2 THEN coalesce(blocked_at,now()) ELSE NULL END WHERE id=$1`, c.TargetID, c.Change.Blocked); err != nil {
			return "", err
		}
		if !c.Change.Blocked {
			action = "account.unblock"
		}
	}
	var generation int64
	if err := tx.QueryRow(ctx, `UPDATE app.users SET auth_version=auth_version+1,version=version+1,updated_at=now()
        WHERE id=$1 RETURNING version,generation`, c.TargetID).Scan(&version, &generation); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL`, c.TargetID); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE app.email_tokens SET invalidated_at=now()
        WHERE user_id=$1 AND consumed_at IS NULL AND invalidated_at IS NULL`, c.TargetID); err != nil {
		return "", err
	}
	if err := s.accountEvent(ctx, tx, c.TargetID, "auth_changed", version, generation); err != nil {
		return "", err
	}
	return action, nil
}

func appendAccountAdminAudit(ctx context.Context, tx pgx.Tx, c wire.Command, action string) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.account_admin_audit(actor_id,target_id,action,reason) VALUES($1,$2,$3,$4)`, c.ActorID, c.TargetID, action, strings.TrimSpace(c.Change.Reason))
	return err
}
