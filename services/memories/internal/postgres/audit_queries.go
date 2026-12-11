package postgres

import (
	"context"

	auditwire "memoryplanet/contracts/audit"
	"memoryplanet/platform/fault"
)

func (s *Store) AuditWindow(
	ctx context.Context,
	actor string,
	window auditwire.Window,
) (auditwire.Page, error) {
	out := auditwire.Page{Items: []auditwire.Item{}}
	if !window.Valid() {
		return out, fault.New("invalid_request")
	}
	rows, err := s.Pool.Query(
		ctx,
		`SELECT id::text,action,entity_type,entity_id::text,entity_version,created_at
 FROM app.audit_events WHERE owner_id=$1 AND created_at<=$2 AND (created_at,id)<($3,$4::uuid)
 ORDER BY created_at DESC,id DESC LIMIT 51`,
		actor,
		window.Cutoff,
		window.CreatedAt,
		window.ID,
	)
	if err != nil {
		return out, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item auditwire.Item
		if err = rows.Scan(
			&item.ID,
			&item.Action,
			&item.EntityType,
			&item.EntityID,
			&item.EntityVersion,
			&item.CreatedAt,
		); err != nil {
			return out, Translate(err)
		}
		out.Items = append(out.Items, item)
	}
	return out, Translate(rows.Err())
}
