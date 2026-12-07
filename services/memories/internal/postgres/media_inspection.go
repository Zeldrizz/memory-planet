package postgres

import (
	"context"

	wire "memoryplanet/contracts/attachments"
)

func (s *Store) InspectAttachment(ctx context.Context, actor, id string) (wire.LogicalStatus, error) {
	var out wire.LogicalStatus
	permission, err := s.AuthorizeMedia(ctx, actor, id, "")
	if err != nil {
		return out, err
	}
	out.Fence = permission.Fence
	err = s.Pool.QueryRow(ctx, `SELECT state,version,updated_at,failure_code FROM app.attachment_slots WHERE id=$1`, id).
		Scan(&out.State, &out.Version, &out.UpdatedAt, &out.FailureCode)
	return out, Translate(err)
}
