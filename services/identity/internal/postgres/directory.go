package postgres

import (
	"context"

	auditwire "memoryplanet/contracts/audit"
	wire "memoryplanet/contracts/identity"
)

func (s *Store) AccountStatusBatch(ctx context.Context, ids []string) (wire.StatusBatch, error) {
	out := wire.StatusBatch{Items: []wire.AccountStatus{}}
	rows, err := s.Pool.Query(ctx, `SELECT id::text,state,generation,auth_version,blocked_at IS NOT NULL,
  provisioned_at IS NOT NULL,version,
  EXISTS(SELECT 1 FROM app.account_administrators a WHERE a.user_id=u.id),
  CASE WHEN state='ACTIVE' AND provisioned_at IS NOT NULL THEN coalesce(handle,'') ELSE '' END,
  CASE WHEN state='ACTIVE' AND provisioned_at IS NOT NULL THEN display_name ELSE '' END,
  CASE WHEN state='ACTIVE' AND provisioned_at IS NOT NULL THEN avatar ELSE '' END
  FROM app.users u WHERE id=ANY($1::uuid[]) ORDER BY id`, ids)
	if err != nil {
		return out, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item wire.AccountStatus
		if err = rows.Scan(
			&item.ID,
			&item.State,
			&item.Generation,
			&item.AuthVersion,
			&item.Blocked,
			&item.Provisioned,
			&item.Version,
			&item.IsAdmin,
			&item.Handle,
			&item.DisplayName,
			&item.Avatar,
		); err != nil {
			return out, Translate(err)
		}
		out.Items = append(out.Items, item)
	}
	return out, Translate(rows.Err())
}

func (s *Store) ProfilesBatch(ctx context.Context, ids []string) (wire.ProfileBatch, error) {
	out := wire.ProfileBatch{Items: []wire.ProfileCard{}}
	rows, err := s.Pool.Query(ctx, `SELECT id::text,handle,display_name,avatar,version
  FROM app.users WHERE id=ANY($1::uuid[]) AND state='ACTIVE' AND provisioned_at IS NOT NULL ORDER BY id`, ids)
	if err != nil {
		return out, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item wire.ProfileCard
		if err = rows.Scan(
			&item.ID,
			&item.Handle,
			&item.DisplayName,
			&item.Avatar,
			&item.Version,
		); err != nil {
			return out, Translate(err)
		}
		out.Items = append(out.Items, item)
	}
	return out, Translate(rows.Err())
}

// LookupHandle is private to memories. Memories applies social blocking before
// returning a card to a viewer; no administrator or BFF directory bypass exists.
func (s *Store) LookupHandle(ctx context.Context, handle string) (wire.ProfileCard, error) {
	var out wire.ProfileCard
	err := s.Pool.QueryRow(ctx, `SELECT id::text,handle,display_name,avatar,version
  FROM app.users WHERE handle=$1 AND state='ACTIVE' AND provisioned_at IS NOT NULL`, handle).
		Scan(&out.ID, &out.Handle, &out.DisplayName, &out.Avatar, &out.Version)
	return out, Translate(err)
}

func (s *Store) AuditWindow(
	ctx context.Context,
	actor string,
	window auditwire.Window,
) (auditwire.Page, error) {
	out := auditwire.Page{Items: []auditwire.Item{}}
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
