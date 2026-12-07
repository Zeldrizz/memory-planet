package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/command"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
)

// command locks the current account before checking idempotency. A replay may
// return identifiers only, and cannot bypass logout, block or account deletion.
func (s *Store) command(ctx context.Context, session identity.Session, c wire.Metadata,
	scope string, fn func(pgx.Tx) (wire.Mutation, error)) (out wire.Mutation, err error) {
	if c.Scope != scope || len(c.Key) < 1 || len(c.Key) > 128 || strings.ContainsAny(c.Key, "\r\n") ||
		len(c.Hash) != 32 {
		return out, fault.New("invalid_request")
	}
	key := sha256.Sum256([]byte(c.Key))
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		var active bool
		if err := tx.QueryRow(ctx, `
			SELECT state='ACTIVE' AND blocked_at IS NULL AND auth_version=$2
			FROM app.users WHERE id=$1 FOR UPDATE`, session.User.ID, session.User.AuthVersion).Scan(&active); err != nil {
			return err
		}
		if !active {
			return fault.New("authentication_required")
		}
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM app.sessions WHERE id=$1 AND user_id=$2
			AND auth_version=$3 AND revoked_at IS NULL AND idle_expires_at>now() AND absolute_expires_at>now())`,
			session.ID, session.User.ID, session.User.AuthVersion).Scan(&active); err != nil {
			return err
		}
		if !active {
			return fault.New("authentication_required")
		}
		var hash, result []byte
		err := tx.QueryRow(ctx, `
			SELECT request_hash,safe_result,result_status FROM app.idempotency_records
			WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3 AND (expires_at>now() OR state='PENDING')`,
			session.User.ID, c.Scope, key[:]).Scan(&hash, &result, &out.Status)
		if err == nil {
			if !bytes.Equal(hash, c.Hash) {
				return fault.New("idempotency_conflict")
			}
			return json.Unmarshal(result, &out)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out, err = fn(tx)
		if err != nil {
			return err
		}
		result, err = json.Marshal(out)
		if err != nil {
			return err
		}
		state := "SUCCEEDED"
		if out.OperationID != "" {
			state = "PENDING"
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO app.idempotency_records
			(actor_id,route_scope,key_hash,request_hash,resource_id,result_status,safe_result,state)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT(actor_id,route_scope,key_hash) DO UPDATE SET request_hash=excluded.request_hash,
			resource_id=excluded.resource_id,result_status=excluded.result_status,safe_result=excluded.safe_result,
			state=excluded.state,created_at=now(),expires_at=now()+interval '24 hours'`,
			session.User.ID, c.Scope, key[:], c.Hash, out.ID, out.Status, result, state)
		return err
	})
	return out, err
}

func audit(ctx context.Context, tx pgx.Tx, owner, action, kind, id string, version int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,entity_version)
		VALUES($1,$1,$2,$3,$4,$5)`, owner, action, kind, id, version)
	return err
}
