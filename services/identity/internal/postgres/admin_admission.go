package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/administration"
	eventwire "memoryplanet/contracts/events"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
)

func validateAdminCommand(c wire.Command) error {
	for _, value := range []string{c.ActorID, c.SessionID} {
		if id, err := uuid.Parse(value); err != nil || id == uuid.Nil || id.String() != value {
			return fault.New("invalid_request")
		}
	}
	if c.Action != "quota.default" {
		if id, err := uuid.Parse(c.TargetID); err != nil || id == uuid.Nil || id.String() != c.TargetID {
			return fault.New("invalid_request")
		}
	} else if c.TargetID != "" {
		return fault.New("invalid_request")
	}
	expected := map[string]string{
		"quota.default":           "PUT /api/v1/admin/storage-policy",
		"quota.override":          "PUT /api/v1/admin/users/" + c.TargetID + "/quota",
		"account.block":           "PUT /api/v1/admin/users/" + c.TargetID + "/block",
		"account.revoke_sessions": "POST /api/v1/admin/users/" + c.TargetID + "/revoke-sessions",
	}
	if expected[c.Action] == "" || c.RouteScope != expected[c.Action] || c.ExpectedVersion < 1 ||
		c.AuthVersion < 1 ||
		len(c.RequestHash) != 32 ||
		len(c.IdempotencyKey) < 1 ||
		len(c.IdempotencyKey) > 128 ||
		strings.ContainsAny(c.IdempotencyKey, "\r\n") {
		return fault.New("invalid_request")
	}
	change := administration.Change(c.Change)
	return change.Validate()
}

// AdmitAdmin locks the actor before reading its current role. Revocation and
// admission therefore have a definite order, including idempotent retries.
func (s *Store) AdmitAdmin(ctx context.Context, c wire.Command) (wire.Admission, error) {
	var out wire.Admission
	if err := validateAdminCommand(c); err != nil {
		return out, err
	}
	encoded, err := json.Marshal(c)
	if err != nil {
		return out, err
	}
	// Session identity authorizes admission, but retry after a fresh sign-in must
	// bind the same immutable operation rather than a particular cookie/session.
	binding := c
	binding.SessionID = ""
	binding.AuthVersion = 0
	canonical, err := json.Marshal(binding)
	if err != nil {
		return out, err
	}
	digest := sha256.Sum256(canonical)
	key := sha256.Sum256([]byte(c.IdempotencyKey))
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(713534321)`); err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT state='ACTIVE' AND blocked_at IS NULL AND auth_version=$2 FROM app.users WHERE id=$1 FOR UPDATE`, c.ActorID, c.AuthVersion).
			Scan(&active); err != nil {
			return err
		}
		if !active {
			return fault.New("authentication_required")
		}
		var authorized bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.account_administrators WHERE user_id=$1)
   AND EXISTS(SELECT 1 FROM app.sessions WHERE id=$2 AND user_id=$1 AND auth_version=$3 AND revoked_at IS NULL AND idle_expires_at>now() AND absolute_expires_at>now())`, c.ActorID, c.SessionID, c.AuthVersion).Scan(&authorized); err != nil {
			return err
		}
		if !authorized {
			return fault.New("operation_not_allowed")
		}
		var previous, result []byte
		err := tx.QueryRow(ctx, `SELECT request_hash,safe_result FROM app.idempotency_records
            WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3 AND (expires_at>now() OR state='PENDING')`, c.ActorID, c.RouteScope, key[:]).Scan(&previous, &result)
		if err == nil {
			if !bytes.Equal(previous, c.RequestHash) {
				return fault.New("idempotency_conflict")
			}
			var reference struct {
				ID string `json:"admission_id"`
			}
			if json.Unmarshal(result, &reference) != nil {
				return errors.New("invalid admin idempotency result")
			}
			if reference.ID == "" {
				// A cutover preserves successful legacy command receipts unchanged.
				out = wire.Admission{State: "SUCCEEDED", Command: c, Result: result, BindingHash: digest[:]}
				return nil
			}
			err = tx.QueryRow(ctx, `SELECT id::text,binding_hash,state,parameters,result FROM app.admin_commands WHERE id=$1`, reference.ID).
				Scan(&out.ID, &previous, &out.State, &encoded, &out.Result)
			if err != nil {
				return err
			}
			if !bytes.Equal(previous, digest[:]) {
				return fault.New("idempotency_conflict")
			}
			out.BindingHash = previous
			return json.Unmarshal(encoded, &out.Command)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out = wire.Admission{ID: uuid.NewString(), BindingHash: digest[:], State: "ACCEPTED", Command: c}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.admin_commands(id,actor_id,session_id,route_scope,key_hash,request_hash,binding_hash,action,target_id,expected_version,parameters)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,NULLIF($9,'')::uuid,$10,$11)`,
			out.ID,
			c.ActorID,
			c.SessionID,
			c.RouteScope,
			key[:],
			c.RequestHash,
			digest[:],
			c.Action,
			c.TargetID,
			c.ExpectedVersion,
			encoded,
		)
		if err != nil {
			return err
		}
		if c.Action == "account.block" || c.Action == "account.revoke_sessions" {
			if err := s.applyAccountAdmin(ctx, tx, &out); err != nil {
				return err
			}
		}
		if c.Action == "quota.default" || c.Action == "quota.override" {
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
                VALUES($3,'ADMIN_QUOTA','admin_command',$1,$2,2147483647)`,
				out.ID,
				"admin-quota:"+out.ID,
				c.ActorID,
			); err != nil {
				return err
			}
		}
		state := "PENDING"
		if out.State != "ACCEPTED" {
			state = out.State
		}
		reference, _ := json.Marshal(map[string]string{"admission_id": out.ID})
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.idempotency_records(actor_id,route_scope,key_hash,request_hash,state,resource_id,result_status,safe_result)
            VALUES($1,$2,$3,$4,$5,$6,200,$7)
            ON CONFLICT(actor_id,route_scope,key_hash) DO UPDATE SET request_hash=EXCLUDED.request_hash,state=EXCLUDED.state,
              resource_id=EXCLUDED.resource_id,result_status=200,safe_result=EXCLUDED.safe_result,created_at=now(),expires_at=now()+interval '24 hours'`,
			c.ActorID,
			c.RouteScope,
			key[:],
			c.RequestHash,
			state,
			out.ID,
			reference,
		)
		return err
	})
	return out, err
}

func (s *Store) applyAccountAdmin(ctx context.Context, tx pgx.Tx, out *wire.Admission) error {
	c := out.Command
	var state string
	var version int64
	if err := tx.QueryRow(ctx, `SELECT state,version FROM app.users WHERE id=$1 FOR UPDATE`, c.TargetID).
		Scan(&state, &version); err != nil {
		return err
	}
	var administrator bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.account_administrators WHERE user_id=$1)`, c.TargetID).
		Scan(&administrator); err != nil {
		return err
	}
	if c.TargetID == c.ActorID || administrator {
		return fault.New("operation_not_allowed")
	}
	if state != "ACTIVE" && state != "PENDING_VERIFICATION" {
		return fault.New("state_conflict")
	}
	if version != c.ExpectedVersion {
		return fault.New("version_conflict")
	}
	action := c.Action
	if action == "account.block" {
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.users SET blocked_at=CASE WHEN $2 THEN coalesce(blocked_at,now()) ELSE NULL END WHERE id=$1`,
			c.TargetID,
			c.Change.Blocked,
		); err != nil {
			return err
		}
		if !c.Change.Blocked {
			action = "account.unblock"
		}
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.users SET auth_version=auth_version+1,version=version+1,updated_at=now() WHERE id=$1`,
		c.TargetID,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL`,
		c.TargetID,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.email_tokens SET invalidated_at=now() WHERE user_id=$1 AND consumed_at IS NULL AND invalidated_at IS NULL`,
		c.TargetID,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO app.account_admin_audit(actor_id,target_id,action,reason) VALUES($1,$2,$3,$4)`,
		c.ActorID,
		c.TargetID,
		action,
		strings.TrimSpace(c.Change.Reason),
	); err != nil {
		return err
	}
	out.State = "SUCCEEDED"
	out.Result, _ = json.Marshal(map[string]string{"id": c.TargetID})
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.admin_commands SET state='SUCCEEDED',result=$2,completed_at=now() WHERE id=$1`,
		out.ID,
		out.Result,
	); err != nil {
		return err
	}
	return s.adminCompletedEvent(ctx, tx, *out)
}

func (s *Store) AdminAdmission(ctx context.Context, id string) (wire.Admission, error) {
	var result wire.Admission
	var command []byte
	err := s.Pool.QueryRow(ctx, `SELECT id::text,binding_hash,state,parameters,result FROM app.admin_commands WHERE id=$1`, id).
		Scan(&result.ID, &result.BindingHash, &result.State, &command, &result.Result)
	if err != nil {
		return result, Translate(err)
	}
	err = json.Unmarshal(command, &result.Command)
	return result, err
}

func (s *Store) AdminReceipt(ctx context.Context, receipt wire.Receipt) error {
	body, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var admission wire.Admission
		var source, oldReceipt []byte
		if err := tx.QueryRow(ctx, `SELECT id::text,binding_hash,state,parameters,receipt_hash FROM app.admin_commands WHERE id=$1 FOR UPDATE`, receipt.CommandID).
			Scan(&admission.ID, &admission.BindingHash, &admission.State, &source, &oldReceipt); err != nil {
			return err
		}
		if !bytes.Equal(receipt.BindingHash, admission.BindingHash) {
			return fault.New("idempotency_conflict")
		}
		if json.Unmarshal(source, &admission.Command) != nil {
			return errors.New("corrupt admitted command")
		}
		if admission.Command.Action != "quota.default" && admission.Command.Action != "quota.override" {
			return fault.New("operation_not_allowed")
		}
		if admission.State != "ACCEPTED" {
			if bytes.Equal(oldReceipt, digest[:]) {
				return nil
			}
			return fault.New("idempotency_conflict")
		}
		if receipt.ErrorCode != "" {
			if receipt.ErrorCode != "version_conflict" && receipt.ErrorCode != "resource_not_found" &&
				receipt.ErrorCode != "state_conflict" {
				return fault.New("invalid_request")
			}
			admission.State = "FAILED"
			admission.Result, _ = json.Marshal(map[string]string{"code": receipt.ErrorCode})
		} else {
			if receipt.PreviousLimitBytes == nil || receipt.LimitBytes == nil ||
				*receipt.PreviousLimitBytes < 0 ||
				*receipt.PreviousLimitBytes > administration.MaxQuota ||
				*receipt.LimitBytes < 0 ||
				*receipt.LimitBytes > administration.MaxQuota {
				return fault.New("invalid_request")
			}
			change := admission.Command.Change
			if !change.UseDefault && *receipt.LimitBytes != change.LimitBytes {
				return fault.New("state_conflict")
			}
			action := admission.Command.Action
			if action == "quota.default" && change.ApplyToAll {
				action = "quota.all"
			}
			if action == "quota.override" && change.UseDefault {
				action = "quota.inherit"
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.account_admin_audit(actor_id,target_id,action,reason,previous_limit_bytes,limit_bytes)
    VALUES($1,NULLIF($2,'')::uuid,$3,$4,$5,$6)`,
				admission.Command.ActorID,
				admission.Command.TargetID,
				action,
				strings.TrimSpace(change.Reason),
				receipt.PreviousLimitBytes,
				receipt.LimitBytes,
			); err != nil {
				return err
			}
			resource := admission.Command.TargetID
			if resource == "" {
				resource = administration.PolicyID
			}
			admission.State = "SUCCEEDED"
			admission.Result, _ = json.Marshal(map[string]string{"id": resource})
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.admin_commands SET state=$2,result=$3,receipt_hash=$4,completed_at=now() WHERE id=$1`,
			admission.ID,
			admission.State,
			admission.Result,
			digest[:],
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.idempotency_records SET state=$2 WHERE resource_id=$1 AND state='PENDING'`,
			admission.ID,
			admission.State,
		); err != nil {
			return err
		}
		return s.adminCompletedEvent(ctx, tx, admission)
	})
}

func (s *Store) adminCompletedEvent(ctx context.Context, tx pgx.Tx, admission wire.Admission) error {
	return events.Append(
		ctx,
		tx,
		eventwire.Envelope{
			ID:               uuid.NewString(),
			Type:             "identity.admin.command_completed.v1",
			SchemaVersion:    1,
			Producer:         "identity",
			AggregateType:    "admin",
			AggregateID:      admission.ID,
			AggregateVersion: 1,
			Generation:       1,
			OwnerID:          admission.Command.ActorID,
			RecoveryEpoch:    s.Epoch,
			OccurredAt:       time.Now(),
			Data:             []byte(`{}`),
		},
	)
}
