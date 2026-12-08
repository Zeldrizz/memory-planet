package postgres

import (
	"context"

	wire "memoryplanet/contracts/attachments"
)

func (s *Store) InspectAttachment(ctx context.Context, actor, id string) (wire.LogicalStatus, error) {
	return s.inspectAttachment(ctx, actor, "", id)
}

func (s *Store) inspectAttachment(ctx context.Context, actor, owner, id string) (wire.LogicalStatus, error) {
	var out wire.LogicalStatus
	permission, err := s.authorizeMedia(ctx, actor, owner, id, "")
	if err != nil {
		return out, err
	}
	out.Fence = permission.Fence
	err = s.Pool.QueryRow(ctx, `SELECT state,version,updated_at,failure_code FROM app.attachment_slots WHERE id=$1 AND ($2='' OR owner_id=NULLIF($2,'')::uuid)`, id, owner).
		Scan(&out.State, &out.Version, &out.UpdatedAt, &out.FailureCode)
	return out, Translate(err)
}
