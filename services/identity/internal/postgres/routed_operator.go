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

type operatorWorkflow struct {
	command            wire.RoleCommand
	hash               []byte
	epoch, state, code string
	result             wire.RoleResult
	receiptHash        []byte
}

type acceptedOperatorCommand struct{ workflow operatorWorkflow }
type operatorTargetReceipt struct {
	id, target, epoch, code string
	hash                    []byte
	result                  wire.RoleResult
}

// The command UUID selects its durable coordinator, independently of the
// target account. Reusing an ID with another target conflicts before any effect.
func (s *RoutedRepository) OperatorRole(ctx context.Context, c wire.RoleCommand) (wire.RoleResult, error) {
	if c.ExpectedVersion < 1 {
		return wire.RoleResult{}, fault.New("invalid_request")
	}
	if _, err := operatorRequest(c); err != nil {
		return wire.RoleResult{}, err
	}
	if err := s.adminOwner(ctx, c.CommandID, func(ctx context.Context, store *Store) error { return store.acceptOperatorRole(ctx, c) }); err != nil {
		return wire.RoleResult{}, err
	}
	if err := s.ExecuteOperatorRole(ctx, c.CommandID); err != nil {
		return wire.RoleResult{}, err
	}
	var result wire.RoleResult
	err := s.adminOwner(ctx, c.CommandID, func(ctx context.Context, store *Store) error {
		workflow, err := store.readOperatorWorkflow(ctx, c.CommandID)
		if err != nil {
			return err
		}
		if workflow.state == "FAILED" {
			return fault.New(workflow.code)
		}
		if workflow.state != "SUCCEEDED" {
			return fault.New("dependency_unavailable")
		}
		result = workflow.result
		return nil
	})
	if err != nil {
		return wire.RoleResult{}, err
	}
	return result, nil
}

func (s *Store) acceptOperatorRole(ctx context.Context, c wire.RoleCommand) error {
	request, err := operatorRequest(c)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(request)
	return s.InTx(ctx, func(tx pgx.Tx) error {
		raw, err := json.Marshal(c)
		if err != nil {
			return err
		}
		inserted, err := tx.Exec(ctx, `INSERT INTO app.operator_role_workflows(id,target_id,command,binding_hash,recovery_epoch)
            VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO NOTHING`, c.CommandID, c.OwnerID, raw, hash[:], s.Epoch)
		if err != nil {
			return err
		}
		local := &Store{Pool: tx, Epoch: s.Epoch}
		previous, err := local.readOperatorWorkflow(ctx, c.CommandID)
		if err != nil {
			return err
		}
		if !bytes.Equal(previous.hash, hash[:]) {
			return fault.New("idempotency_conflict")
		}
		if inserted.RowsAffected() == 0 {
			return nil
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
            VALUES($1,'OPERATOR_ROLE','operator_command',$1,$2,2147483647)`, c.CommandID, "operator-role:"+c.CommandID)
		return err
	})
}

func (s *Store) readOperatorWorkflow(ctx context.Context, id string) (operatorWorkflow, error) {
	var out operatorWorkflow
	var raw, result []byte
	err := s.Pool.QueryRow(ctx, `SELECT command,binding_hash,recovery_epoch::text,state,error_code,result,receipt_hash
        FROM app.operator_role_workflows WHERE id=$1 FOR UPDATE`, id).
		Scan(&raw, &out.hash, &out.epoch, &out.state, &out.code, &result, &out.receiptHash)
	if err != nil {
		return operatorWorkflow{}, err
	}
	if json.Unmarshal(raw, &out.command) != nil || out.command.CommandID != id {
		return operatorWorkflow{}, fault.New("state_conflict")
	}
	request, err := operatorRequest(out.command)
	if err != nil {
		return operatorWorkflow{}, fault.New("state_conflict")
	}
	hash := sha256.Sum256(request)
	if !bytes.Equal(out.hash, hash[:]) {
		return operatorWorkflow{}, fault.New("idempotency_conflict")
	}
	if out.epoch != s.Epoch {
		return operatorWorkflow{}, fault.New("dependency_unavailable")
	}
	if out.state == "SUCCEEDED" {
		if json.Unmarshal(result, &out.result) != nil || out.result.UserID != out.command.OwnerID || out.result.IsAdmin != (out.command.Action == "grant-admin") {
			return operatorWorkflow{}, fault.New("state_conflict")
		}
	}
	return out, nil
}

func (s *RoutedRepository) ExecuteOperatorRole(ctx context.Context, id string) error {
	return executeOperatorRole(ctx, id, s.adminOwner)
}
func (s *Store) ExecuteOperatorRole(ctx context.Context, id string) error {
	scope := func(ctx context.Context, _ string, fn func(context.Context, *Store) error) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return s.InTx(ctx, func(tx pgx.Tx) error { return fn(ctx, &Store{Pool: tx, Epoch: s.Epoch}) })
	}
	return executeOperatorRole(ctx, id, scope)
}

func executeOperatorRole(ctx context.Context, id string, scope adminOwnerScope) error {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id {
		return fault.New("invalid_request")
	}
	var workflow operatorWorkflow
	if err := scope(ctx, id, func(ctx context.Context, store *Store) error {
		var err error
		workflow, err = store.readOperatorWorkflow(ctx, id)
		return err
	}); err != nil {
		return err
	}
	if workflow.state == "SUCCEEDED" || workflow.state == "FAILED" {
		return nil
	}
	if workflow.state != "ACCEPTED" {
		return fault.New("state_conflict")
	}
	var receipt operatorTargetReceipt
	if err := scope(ctx, workflow.command.OwnerID, func(ctx context.Context, store *Store) error {
		var err error
		receipt, err = store.applyAcceptedOperator(ctx, acceptedOperatorCommand{workflow: workflow})
		return err
	}); err != nil {
		return err
	}
	return scope(ctx, id, func(ctx context.Context, store *Store) error { return store.ackOperatorRole(ctx, workflow, receipt) })
}

func (s *Store) applyAcceptedOperator(ctx context.Context, accepted acceptedOperatorCommand) (operatorTargetReceipt, error) {
	w := accepted.workflow
	c := w.command
	out := operatorTargetReceipt{id: c.CommandID, target: c.OwnerID, hash: w.hash, epoch: w.epoch}
	if w.epoch != s.Epoch {
		return operatorTargetReceipt{}, fault.New("dependency_unavailable")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(713534321)`); err != nil {
			return err
		}
		previous := operatorTargetReceipt{id: c.CommandID}
		var result []byte
		err := tx.QueryRow(ctx, `SELECT target_id::text,binding_hash,recovery_epoch::text,error_code,result
            FROM app.operator_role_receipts WHERE id=$1 FOR UPDATE`, c.CommandID).
			Scan(&previous.target, &previous.hash, &previous.epoch, &previous.code, &result)
		if err == nil {
			if previous.target != out.target || !bytes.Equal(previous.hash, out.hash) {
				return fault.New("idempotency_conflict")
			}
			if previous.epoch != s.Epoch {
				return fault.New("dependency_unavailable")
			}
			if previous.code == "" && json.Unmarshal(result, &previous.result) != nil {
				return fault.New("state_conflict")
			}
			out = previous
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out.result, err = s.changeOperatorRole(ctx, tx, c)
		if err != nil {
			if fault.Code(err) != "resource_not_found" && fault.Code(err) != "version_conflict" && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			out.code = fault.Code(err)
			if errors.Is(err, pgx.ErrNoRows) {
				out.code = "resource_not_found"
			}
		}
		result, err = json.Marshal(out.result)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.operator_role_receipts(id,target_id,binding_hash,recovery_epoch,error_code,result)
            VALUES($1,$2,$3,$4,$5,$6)`, out.id, out.target, out.hash, out.epoch, out.code, result)
		return err
	})
	if err != nil {
		return operatorTargetReceipt{}, err
	}
	return out, nil
}

func operatorReceiptHash(receipt operatorTargetReceipt) ([32]byte, error) {
	raw, err := json.Marshal([]any{"memory-planet/operator-role-receipt/v1", receipt.id, receipt.target, receipt.hash, receipt.epoch, receipt.code, receipt.result})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}
func (s *Store) ackOperatorRole(ctx context.Context, original operatorWorkflow, receipt operatorTargetReceipt) error {
	if receipt.id != original.command.CommandID || receipt.target != original.command.OwnerID || receipt.epoch != s.Epoch || !bytes.Equal(receipt.hash, original.hash) {
		return fault.New("idempotency_conflict")
	}
	if receipt.code != "" && receipt.code != "resource_not_found" && receipt.code != "version_conflict" {
		return fault.New("invalid_request")
	}
	if receipt.code == "" && (receipt.result.UserID != receipt.target || receipt.result.IsAdmin != (original.command.Action == "grant-admin")) {
		return fault.New("state_conflict")
	}
	hash, err := operatorReceiptHash(receipt)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		local := &Store{Pool: tx, Epoch: s.Epoch}
		w, err := local.readOperatorWorkflow(ctx, receipt.id)
		if err != nil {
			return err
		}
		if !bytes.Equal(w.hash, receipt.hash) {
			return fault.New("idempotency_conflict")
		}
		if w.state != "ACCEPTED" {
			if (w.state == "SUCCEEDED" || w.state == "FAILED") && bytes.Equal(w.receiptHash, hash[:]) {
				return nil
			}
			return fault.New("idempotency_conflict")
		}
		result, err := json.Marshal(receipt.result)
		if err != nil {
			return err
		}
		state := "SUCCEEDED"
		if receipt.code != "" {
			state = "FAILED"
		}
		_, err = tx.Exec(ctx, `UPDATE app.operator_role_workflows SET state=$2,error_code=$3,result=$4,receipt_hash=$5,completed_at=now() WHERE id=$1`,
			receipt.id, state, receipt.code, result, hash[:])
		return err
	})
}
