package postgres

import (
	"context"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
)

func (s *Store) AdminAccounts(ctx context.Context, query, status, after string) (wire.AccountPage, error) {
	out := wire.AccountPage{Items: []wire.Account{}}
	rows, err := s.Pool.Query(ctx, `
 SELECT u.id::text,coalesce(u.email_normalized,''),coalesce(u.handle,''),u.display_name,
  u.state,u.blocked_at IS NOT NULL,
  EXISTS(SELECT 1 FROM app.account_administrators a WHERE a.user_id=u.id),u.created_at,u.version
 FROM app.users u
 WHERE ($1='' OR strpos(lower(concat_ws(' ',u.email_normalized,u.handle,u.display_name)),lower($1))>0)
 AND ($2='' OR ($2='blocked' AND u.blocked_at IS NOT NULL)
  OR ($2='active' AND u.state='ACTIVE' AND u.blocked_at IS NULL)
  OR ($2='pending' AND u.state='PENDING_VERIFICATION' AND u.blocked_at IS NULL)
  OR ($2='deleted' AND u.state IN('DELETING','DELETED')))
 AND ($3='' OR u.id>NULLIF($3,'')::uuid)
 ORDER BY u.id LIMIT 51`, query, status, after)
	if err != nil {
		return out, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item wire.Account
		if err = rows.Scan(&item.ID, &item.Email, &item.Handle, &item.DisplayName, &item.State,
			&item.Blocked, &item.IsAdmin, &item.CreatedAt, &item.Version); err != nil {
			return out, Translate(err)
		}
		out.Items = append(out.Items, item)
	}
	if len(out.Items) > 50 {
		out.Items = out.Items[:50]
		out.NextCursor = out.Items[49].ID
	}
	return out, Translate(rows.Err())
}

func (s *Store) AdminAudit(ctx context.Context, before int64) (administration.AuditPage, error) {
	out := administration.AuditPage{Items: []administration.Audit{}}
	rows, err := s.Pool.Query(ctx, `
 SELECT id,actor_id::text,coalesce(target_id::text,''),action,reason,previous_limit_bytes,limit_bytes,created_at
 FROM app.account_admin_audit WHERE ($1::bigint=0 OR id<$1) ORDER BY id DESC LIMIT 51`, before)
	if err != nil {
		return out, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item administration.Audit
		if err = rows.Scan(&item.ID, &item.ActorID, &item.TargetID, &item.Action, &item.Reason,
			&item.PreviousLimitBytes, &item.LimitBytes, &item.CreatedAt); err != nil {
			return out, Translate(err)
		}
		out.Items = append(out.Items, item)
	}
	if len(out.Items) > 50 {
		out.Items = out.Items[:50]
		out.NextCursor = out.Items[49].ID
	}
	return out, Translate(rows.Err())
}
