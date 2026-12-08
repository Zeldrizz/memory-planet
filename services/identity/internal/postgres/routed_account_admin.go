package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/fault"
)

type adminOwnerScope func(context.Context, string, func(context.Context, *Store) error) error

// This capability is created only after the author's root transaction commits.
// It never enters an HTTP request. One trusted Identity process addresses both
// primaries sequentially; no SQL transaction spans the two owners.
type acceptedAccountCommand struct {
	admission wire.Admission
	epoch     string
}

type accountTargetReceipt struct {
	id, actor, target, epoch, code string
	hash                           []byte
}

func (s *RoutedRepository) adminOwner(ctx context.Context, owner string, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.owned(ctx, owner, fn)
}

func (s *RoutedRepository) AdmitAdmin(ctx context.Context, c wire.Command) (wire.Admission, error) {
	if err := validateAdminCommand(c); err != nil {
		return wire.Admission{}, err
	}
	var out wire.Admission
	err := s.adminOwner(ctx, c.ActorID, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.admitAdmin(ctx, c, queuedAccountAdmin)
		return err
	})
	if err != nil {
		return wire.Admission{}, err
	}
	if out.State == "ACCEPTED" && accountAdminAction(out.Command.Action) {
		if err := s.ExecuteAccountAdmin(ctx, c.ActorID, out.ID); err != nil {
			return wire.Admission{}, err
		}
		err = s.adminOwner(ctx, c.ActorID, func(ctx context.Context, store *Store) error {
			var err error
			out, err = store.AdminAdmissionFor(ctx, c.ActorID, out.ID)
			return err
		})
		if err != nil {
			return wire.Admission{}, err
		}
	}
	return out, nil
}

func (s *RoutedRepository) ExecuteAccountAdmin(ctx context.Context, actor, id string) error {
	return executeAccountAdmin(ctx, actor, id, s.RecoveryEpoch(), s.adminOwner)
}

// The explicit single-database mode follows the same persisted protocol when
// resuming accepted work, including work rearmed by the restore operator.
func (s *Store) ExecuteAccountAdmin(ctx context.Context, actor, id string) error {
	scope := func(ctx context.Context, _ string, fn func(context.Context, *Store) error) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return s.InTx(ctx, func(tx pgx.Tx) error { return fn(ctx, &Store{Pool: tx, Epoch: s.Epoch}) })
	}
	return executeAccountAdmin(ctx, actor, id, s.Epoch, scope)
}

func executeAccountAdmin(ctx context.Context, actor, id, epoch string, scope adminOwnerScope) error {
	for _, value := range []string{actor, id, epoch} {
		parsed, err := uuid.Parse(value)
		if err != nil || parsed == uuid.Nil || parsed.String() != value {
			return fault.New("invalid_request")
		}
	}
	var admission wire.Admission
	if err := scope(ctx, actor, func(ctx context.Context, store *Store) error {
		var err error
		admission, err = store.AdminAdmissionFor(ctx, actor, id)
		return err
	}); err != nil {
		return err
	}
	if !accountAdminAction(admission.Command.Action) {
		return fault.New("operation_not_allowed")
	}
	if admission.ID != id || admission.Command.ActorID != actor ||
		(admission.State != "ACCEPTED" && admission.State != "SUCCEEDED" && admission.State != "FAILED") {
		return fault.New("state_conflict")
	}
	if err := validateAdminCommand(admission.Command); err != nil {
		return fault.New("state_conflict")
	}
	digest, err := adminBindingDigest(admission.Command)
	if err != nil {
		return err
	}
	if !bytes.Equal(digest[:], admission.BindingHash) {
		return fault.New("idempotency_conflict")
	}
	if admission.State != "ACCEPTED" {
		return nil
	}
	accepted := acceptedAccountCommand{admission: admission, epoch: epoch}
	var receipt accountTargetReceipt
	if err := scope(ctx, admission.Command.TargetID, func(ctx context.Context, store *Store) error {
		var err error
		receipt, err = store.applyAcceptedAccount(ctx, accepted)
		return err
	}); err != nil {
		return err
	}
	return scope(ctx, actor, func(ctx context.Context, store *Store) error {
		return store.ackAccountTarget(ctx, admission, receipt)
	})
}

func (s *Store) applyAcceptedAccount(ctx context.Context, accepted acceptedAccountCommand) (accountTargetReceipt, error) {
	a := accepted.admission
	c := a.Command
	out := accountTargetReceipt{id: a.ID, actor: c.ActorID, target: c.TargetID, epoch: accepted.epoch, hash: a.BindingHash}
	if accepted.epoch != s.Epoch {
		return accountTargetReceipt{}, fault.New("dependency_unavailable")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(713534321)`); err != nil {
			return err
		}
		var previous accountTargetReceipt
		err := tx.QueryRow(ctx, `SELECT id::text,actor_id::text,target_id::text,binding_hash,recovery_epoch::text,error_code
            FROM app.admin_target_receipts WHERE id=$1 FOR UPDATE`, a.ID).
			Scan(&previous.id, &previous.actor, &previous.target, &previous.hash, &previous.epoch, &previous.code)
		if err == nil {
			if previous.actor != out.actor || previous.target != out.target || !bytes.Equal(previous.hash, out.hash) {
				return fault.New("idempotency_conflict")
			}
			if previous.epoch != s.Epoch {
				return fault.New("dependency_unavailable")
			}
			out = previous
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if _, err = s.changeAccountTarget(ctx, tx, c); err != nil {
			switch fault.Code(err) {
			case "resource_not_found", "operation_not_allowed", "state_conflict", "version_conflict":
				out.code = fault.Code(err)
			default:
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.admin_target_receipts(id,actor_id,target_id,binding_hash,recovery_epoch,error_code)
            VALUES($1,$2,$3,$4,$5,$6)`, out.id, out.actor, out.target, out.hash, out.epoch, out.code)
		return err
	})
	if err != nil {
		return accountTargetReceipt{}, err
	}
	return out, nil
}

func accountReceiptHash(receipt accountTargetReceipt) ([32]byte, error) {
	raw, err := json.Marshal([]any{"memory-planet/account-admin-receipt/v1", receipt.id, receipt.actor, receipt.target, receipt.hash, receipt.epoch, receipt.code})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

func (s *Store) ackAccountTarget(ctx context.Context, original wire.Admission, receipt accountTargetReceipt) error {
	if receipt.id != original.ID || receipt.actor != original.Command.ActorID || receipt.target != original.Command.TargetID ||
		receipt.epoch != s.Epoch || !bytes.Equal(receipt.hash, original.BindingHash) {
		return fault.New("idempotency_conflict")
	}
	digest, err := accountReceiptHash(receipt)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAdminAuthor(ctx, &Store{Pool: tx, Epoch: s.Epoch}, receipt.actor, receipt.id); err != nil {
			return err
		}
		var state string
		var hash, previous []byte
		if err := tx.QueryRow(ctx, `SELECT state,binding_hash,receipt_hash FROM app.admin_commands WHERE id=$1`, receipt.id).Scan(&state, &hash, &previous); err != nil {
			return err
		}
		if !bytes.Equal(hash, receipt.hash) {
			return fault.New("idempotency_conflict")
		}
		if state != "ACCEPTED" {
			if (state == "SUCCEEDED" || state == "FAILED") && bytes.Equal(previous, digest[:]) {
				return nil
			}
			return fault.New("idempotency_conflict")
		}
		out := original
		out.State = "SUCCEEDED"
		result := map[string]string{"id": receipt.target}
		if receipt.code != "" {
			switch receipt.code {
			case "resource_not_found", "operation_not_allowed", "state_conflict", "version_conflict":
			default:
				return fault.New("invalid_request")
			}
			out.State = "FAILED"
			result = map[string]string{"code": receipt.code}
		} else {
			action := out.Command.Action
			if action == "account.block" && !out.Command.Change.Blocked {
				action = "account.unblock"
			}
			if err := appendAccountAdminAudit(ctx, tx, out.Command, action); err != nil {
				return err
			}
		}
		out.Result, err = json.Marshal(result)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE app.admin_commands SET state=$2,result=$3,receipt_hash=$4,completed_at=now() WHERE id=$1`, out.ID, out.State, out.Result, digest[:]); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE app.idempotency_records SET state=$2 WHERE resource_id=$1 AND state='PENDING'`, out.ID, out.State); err != nil {
			return err
		}
		return s.adminCompletedEvent(ctx, tx, out)
	})
}
