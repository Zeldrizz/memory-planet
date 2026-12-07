package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// Commands run inside an already authenticated request scope. Idempotency and
// business effects share that transaction; responses are sent after its commit.
func (s *Store) command(ctx context.Context, c memory.Command,
	fn func(pgx.Tx) (memory.Mutation, error)) (out memory.Mutation, err error) {
	if s.Actor == "" || c.Actor != s.Actor || len(c.Key) < 1 || len(c.Key) > 128 ||
		strings.ContainsAny(
			c.Key,
			"\r\n",
		) || len(c.Hash) != 32 || !strings.HasPrefix(c.Scope, "/api/v1/") && !strings.Contains(c.Scope, " /api/v1/") {
		return out, fault.New("invalid_request")
	}
	key := sha256.Sum256([]byte(c.Key))
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		users := append([]string{c.Actor}, c.LockUsers...)
		users = append(users, c.LockParticipants...)
		slices.Sort(users)
		users = slices.Compact(users)
		for _, id := range users {
			var active bool
			if err := tx.QueryRow(ctx, `SELECT state='ACTIVE' AND app.live_subject(id)
    FROM app.subjects WHERE id=$1 FOR UPDATE`, id).Scan(&active); err != nil {
				return err
			}
			if !active && (id == c.Actor || slices.Contains(c.LockUsers, id)) {
				if id == c.Actor {
					return fault.New("authentication_required")
				}
				return fault.New("resource_not_found")
			}
		}
		var previous, result []byte
		err := tx.QueryRow(ctx, `SELECT request_hash,safe_result,result_status FROM app.idempotency_records
   WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3 AND (expires_at>now() OR state='PENDING')`,
			c.Actor, c.Scope, key[:]).Scan(&previous, &result, &out.Status)
		if err == nil {
			if !bytes.Equal(previous, c.Hash) {
				return fault.New("idempotency_conflict")
			}
			if err := json.Unmarshal(result, &out); err != nil {
				return err
			}
			out.Replayed = true
			return nil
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
		if out.OperationID != "" || out.Pending {
			state = "PENDING"
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.idempotency_records
   (actor_id,route_scope,key_hash,request_hash,resource_id,result_status,safe_result,state)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8)
   ON CONFLICT(actor_id,route_scope,key_hash) DO UPDATE SET request_hash=excluded.request_hash,
    resource_id=excluded.resource_id,result_status=excluded.result_status,safe_result=excluded.safe_result,
    state=excluded.state,created_at=now(),expires_at=now()+interval '24 hours'`,
			c.Actor, c.Scope, key[:], c.Hash, out.ID, out.Status, result, state)
		return err
	})
	return out, err
}
