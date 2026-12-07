package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/platform/fault"
)

func (s *Store) OperatorRole(ctx context.Context, c wire.RoleCommand) (wire.RoleResult, error) {
	var out wire.RoleResult
	for _, value := range []string{c.CommandID, c.OwnerID} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return out, fault.New("invalid_request")
		}
	}
	if c.Action != "grant-admin" && c.Action != "revoke-admin" {
		return out, fault.New("invalid_request")
	}
	if err := (administration.Change{Reason: c.Reason}).Validate(); err != nil {
		return out, err
	}
	request, err := json.Marshal(map[string]string{"kind": c.Action, "owner": c.OwnerID, "reason": c.Reason})
	if err != nil {
		return out, err
	}
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(713534321)`); err != nil {
			return err
		}
		var blocked bool
		if err := tx.QueryRow(ctx, `SELECT restore_required FROM app.runtime_control WHERE singleton FOR SHARE`).
			Scan(&blocked); err != nil {
			return err
		}
		if blocked {
			return fault.New("dependency_unavailable")
		}
		var match bool
		var old []byte
		err := tx.QueryRow(ctx, `SELECT request=$2::jsonb,result FROM app.operator_commands WHERE principal='mp_operator' AND command_id=$1`, c.CommandID, request).
			Scan(&match, &old)
		if err == nil {
			if !match {
				return fault.New("idempotency_conflict")
			}
			return json.Unmarshal(old, &out)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT state='ACTIVE' AND blocked_at IS NULL FROM app.users WHERE id=$1 FOR UPDATE`, c.OwnerID).
			Scan(&active); err != nil {
			return err
		}
		if !active {
			return fault.New("resource_not_found")
		}
		if c.Action == "grant-admin" {
			_, err = tx.Exec(
				ctx,
				`INSERT INTO app.account_administrators(user_id,principal) VALUES($1,'mp_operator') ON CONFLICT DO NOTHING`,
				c.OwnerID,
			)
		} else {
			_, err = tx.Exec(ctx, `DELETE FROM app.account_administrators WHERE user_id=$1`, c.OwnerID)
		}
		if err != nil {
			return err
		}
		var version, generation int64
		if err = tx.QueryRow(ctx, `UPDATE app.users SET auth_version=auth_version+1,version=version+1,updated_at=now()
   WHERE id=$1 RETURNING version,generation`, c.OwnerID).
			Scan(&version, &generation); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL`,
			c.OwnerID,
		); err != nil {
			return err
		}
		action := "operator.admin.revoked"
		if c.Action == "grant-admin" {
			action = "operator.admin.granted"
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.audit_events(owner_id,action,entity_type,entity_id,safe_details)
   VALUES($1,$2,'user',$1,jsonb_build_object('principal','mp_operator','command_id',$3::text,'reason',$4::text))`,
			c.OwnerID,
			action,
			c.CommandID,
			c.Reason,
		); err != nil {
			return err
		}
		out = wire.RoleResult{UserID: c.OwnerID, IsAdmin: c.Action == "grant-admin"}
		result, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO app.operator_commands(principal,command_id,request,result)
   VALUES('mp_operator',$1,$2,$3)`, c.CommandID, request, result); err != nil {
			return err
		}
		return s.accountEvent(ctx, tx, c.OwnerID, "auth_changed", version, generation)
	})
	return out, err
}
