package postgres

import (
	"context"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) AccountStatus(ctx context.Context, id string) (wire.AccountStatus, error) {
	batch, err := s.AccountStatusBatch(ctx, []string{id})
	if err != nil {
		return wire.AccountStatus{}, err
	}
	if len(batch.Items) != 1 {
		return wire.AccountStatus{}, fault.New("resource_not_found")
	}
	return batch.Items[0], nil
}

// SessionActive always queries current rows. A valid delegation is insufficient
// after logout, password change, administrative block or account deletion.
func (s *Store) SessionActive(ctx context.Context, in wire.SessionStatus) error {
	var active bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS(
  SELECT 1 FROM app.sessions s JOIN app.users u ON u.id=s.user_id
  WHERE s.id=$1 AND u.id=$2 AND s.auth_version=$3 AND u.auth_version=$3
   AND s.revoked_at IS NULL AND s.idle_expires_at>now() AND s.absolute_expires_at>now()
   AND u.state='ACTIVE' AND u.blocked_at IS NULL AND u.provisioned_at IS NOT NULL
 )`, in.SessionID, in.UserID, in.AuthVersion).Scan(&active)
	if err != nil {
		return Translate(err)
	}
	if !active {
		return fault.New("authentication_required")
	}
	return nil
}
