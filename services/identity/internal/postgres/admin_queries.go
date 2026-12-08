package postgres

import (
	"context"
	"fmt"
	"strings"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
)

func (s *Store) AdminCursorScope() string { return "admin/v2/local/" + s.Epoch }

func (s *Store) AdminAccounts(ctx context.Context, q administration.AccountQuery) ([]wire.Account, error) {
	return s.adminAccounts(ctx, q, nil)
}

func literalSearch(value string) string {
	return "%" + strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(value)) + "%"
}

func (s *Store) adminAccounts(ctx context.Context, q administration.AccountQuery, buckets []int32) ([]wire.Account, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	out := []wire.Account{}
	rows, err := s.Pool.Query(ctx, `
        SELECT u.id::text, coalesce(u.email_normalized,''), coalesce(u.handle,''), u.display_name,
               u.state, u.blocked_at IS NOT NULL,
               EXISTS(SELECT 1 FROM app.account_administrators a WHERE a.user_id=u.id),
               u.created_at, u.version
        FROM app.users u
        WHERE ($1='' OR u.admin_search LIKE $2 ESCAPE '\')
          AND ($3='' OR ($3='blocked' AND u.blocked_at IS NOT NULL)
            OR ($3='active' AND u.state='ACTIVE' AND u.blocked_at IS NULL)
            OR ($3='pending' AND u.state='PENDING_VERIFICATION' AND u.blocked_at IS NULL)
            OR ($3='deleted' AND u.state IN('DELETING','DELETED')))
          AND ($4='' OR u.id>NULLIF($4,'')::uuid)
          AND u.created_at <= $5
          AND ($6::integer[] IS NULL OR u.owner_bucket=ANY($6))
        ORDER BY u.id LIMIT 51`, q.Text, literalSearch(q.Text), q.Status, q.After, q.Cutoff, buckets)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item wire.Account
		if err := rows.Scan(&item.ID, &item.Email, &item.Handle, &item.DisplayName, &item.State,
			&item.Blocked, &item.IsAdmin, &item.CreatedAt, &item.Version); err != nil {
			return nil, Translate(err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, Translate(err)
	}
	return out, nil
}

func (s *Store) AdminAudit(ctx context.Context, q administration.AuditQuery) ([]administration.Audit, error) {
	return s.adminAudit(ctx, q, nil)
}

func (s *Store) adminAudit(ctx context.Context, q administration.AuditQuery, buckets []int32) ([]administration.Audit, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	out := []administration.Audit{}
	var before any
	if !q.Before.IsZero() {
		before = q.Before
	}
	rows, err := s.Pool.Query(ctx, `
        SELECT entry_id::text, actor_id::text, coalesce(target_id::text,''), action, reason,
               previous_limit_bytes, limit_bytes, created_at
        FROM app.account_admin_audit
        WHERE created_at <= $1
          AND ($2::timestamptz IS NULL OR (created_at,entry_id)<($2,NULLIF($3,'')::uuid))
          AND ($4::integer[] IS NULL OR owner_bucket=ANY($4))
        ORDER BY created_at DESC, entry_id DESC LIMIT 51`, q.Cutoff, before, q.ID, buckets)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var item administration.Audit
		if err := rows.Scan(&item.ID, &item.ActorID, &item.TargetID, &item.Action, &item.Reason,
			&item.PreviousLimitBytes, &item.LimitBytes, &item.CreatedAt); err != nil {
			return nil, Translate(err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, Translate(err)
	}
	return out, nil
}

func (s *RoutedRepository) AdminCursorScope() string {
	return fmt.Sprintf("admin/v2/%s/%d", s.router.Catalog().Epoch(), s.router.Catalog().Version())
}
