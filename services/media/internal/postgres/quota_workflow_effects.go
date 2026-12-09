package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	event "memoryplanet/contracts/events"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/quota"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
)

func (r *RoutedRepository) quotaWorkSnapshot(ctx context.Context, w quota.Work, state string) (quota.Work, error) {
	if w.State != state {
		return quota.Work{}, fault.New("state_conflict")
	}
	var retained quota.Work
	err := r.withQuotaWork(ctx, w, func(_ context.Context, _ *Store, current *quota.Work) error { retained = *current; return nil })
	return retained, err
}
func sameQuotaReceipt(a, b wire.Receipt) bool {
	return a.Valid() && b.Valid() && reflect.DeepEqual(a, b)
}

// A retained effect can be recovered while Identity is unavailable. Its
// immutable binding takes precedence over any later target lifecycle change.
func readQuotaOverride(ctx context.Context, tx pgx.Tx, in wire.Admission, epoch string) (*wire.Receipt, error) {
	parameters, err := json.Marshal(in.Command)
	if err != nil {
		return nil, err
	}
	var same bool
	var raw []byte
	err = tx.QueryRow(ctx, `SELECT actor_id=$2 AND owner_id=$3 AND binding_hash=$4 AND parameters=$5::jsonb AND recovery_epoch=$6,receipt
    FROM app.quota_override_receipts WHERE command_id=$1`, in.ID, in.Command.ActorID, in.Command.TargetID, in.BindingHash, parameters, epoch).Scan(&same, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !same {
		return nil, fault.New("idempotency_conflict")
	}
	var out wire.Receipt
	if err = json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if !out.Valid() || out.CommandID != in.ID || !bytes.Equal(out.BindingHash, in.BindingHash) {
		return nil, fault.New("state_conflict")
	}
	return &out, nil
}
func (r *RoutedRepository) QuotaOverrideReceipt(ctx context.Context, requested quota.Work) (*wire.Receipt, error) {
	w, err := r.quotaWorkSnapshot(ctx, requested, "TARGET")
	if err != nil {
		return nil, err
	}
	return quotaOwnedResult(ctx, r, w.Admission.Command.TargetID, func(ctx context.Context, s *Store) (*wire.Receipt, error) {
		var out *wire.Receipt
		err := s.InTx(ctx, func(tx pgx.Tx) error {
			var err error
			out, err = readQuotaOverride(ctx, tx, w.Admission, s.Epoch)
			return err
		})
		return out, err
	})
}

// Target receipts make the account effect replayable even after the control
// acknowledgement is lost or the target's Identity status changes later.
func (r *RoutedRepository) ApplyQuotaOverride(ctx context.Context, requested quota.Work, status *identity.AccountStatus) (wire.Receipt, error) {
	w, err := r.quotaWorkSnapshot(ctx, requested, "TARGET")
	if err != nil {
		return wire.Receipt{}, err
	}
	in, c := w.Admission, w.Admission.Command
	if c.Action != "quota.override" || status != nil && status.ID != c.TargetID {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	return quotaOwnedResult(ctx, r, c.TargetID, func(ctx context.Context, s *Store) (wire.Receipt, error) {
		var out wire.Receipt
		err := s.InTx(ctx, func(tx pgx.Tx) error {
			// Serialize duplicate command effects before looking for a retained result.
			// Account locking below follows the ordinary policy -> account order.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('media-quota-override:'||$1,0))`, in.ID); err != nil {
				return err
			}
			parameters, err := json.Marshal(c)
			if err != nil {
				return err
			}
			retained, err := readQuotaOverride(ctx, tx, in, s.Epoch)
			if err != nil {
				return err
			}
			if retained != nil {
				out = *retained
				return nil
			}
			var raw []byte
			var policy wire.Policy
			var genesis *int64
			if err = tx.QueryRow(ctx, `SELECT * FROM app.current_quota_policy()`).Scan(&policy.DefaultLimitBytes, &policy.Version, &genesis); err != nil {
				return err
			}
			if genesis == nil || policy != w.Policy {
				return fault.New("dependency_unavailable")
			}
			out = wire.Receipt{CommandID: in.ID, BindingHash: in.BindingHash}
			switch {
			case status == nil:
				out.ErrorCode = "resource_not_found"
			case status.State != "ACTIVE" && status.State != "PENDING_VERIFICATION":
				out.ErrorCode = "state_conflict"
			default:
				if err = lockAccount(ctx, tx, *status); err != nil {
					switch {
					case errors.Is(err, pgx.ErrNoRows):
						out.ErrorCode = "resource_not_found"
					case fault.Code(err) == "state_conflict":
						out.ErrorCode = "state_conflict"
					default:
						return err
					}
				} else {
					var current, version int64
					if err = tx.QueryRow(ctx, `SELECT limit_bytes,version FROM app.storage_accounts WHERE owner_id=$1`, c.TargetID).Scan(&current, &version); err != nil {
						return err
					}
					if version != c.ExpectedVersion {
						out.ErrorCode = "version_conflict"
					} else {
						limit := c.Change.LimitBytes
						if c.Change.UseDefault {
							limit = policy.DefaultLimitBytes
						}
						if _, err = tx.Exec(ctx, `UPDATE app.storage_accounts SET limit_bytes=$2,
       override_bytes=CASE WHEN $3 THEN NULL ELSE $2::bigint END,version=version+1,
       policy_applied_version=$4,updated_at=now() WHERE owner_id=$1`, c.TargetID, limit, c.Change.UseDefault, policy.Version); err != nil {
							return err
						}
						out.PreviousLimitBytes, out.LimitBytes = &current, &limit
					}
				}
			}
			raw, err = json.Marshal(out)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `INSERT INTO app.quota_override_receipts
    (command_id,actor_id,owner_id,binding_hash,parameters,recovery_epoch,policy_version,receipt)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, in.ID, c.ActorID, c.TargetID, in.BindingHash, parameters, s.Epoch, policy.Version, raw)
			return err
		})
		if err != nil {
			return wire.Receipt{}, err
		}
		return out, nil
	})
}
func (r *RoutedRepository) RememberQuotaEffect(ctx context.Context, w quota.Work, receipt wire.Receipt) error {
	if w.State != "TARGET" || !receipt.Valid() || receipt.CommandID != w.Admission.ID || !bytes.Equal(receipt.BindingHash, w.Admission.BindingHash) {
		return fault.New("invalid_request")
	}
	return r.withQuotaWork(ctx, w, func(ctx context.Context, s *Store, current *quota.Work) error {
		raw, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		_, err = s.Pool.Exec(ctx, `UPDATE app.quota_workflows SET state='ACTOR',receipt=$2 WHERE id=$1`, current.Admission.ID, raw)
		return err
	})
}

// The final result, delivery job and event commit together on the author's
// primary. An administrator changing someone else's quota does not move that
// audit result or charge into the target's storage account.
func (r *RoutedRepository) StoreActorQuotaReceipt(ctx context.Context, requested quota.Work) (wire.Receipt, error) {
	w, err := r.quotaWorkSnapshot(ctx, requested, "ACTOR")
	if err != nil {
		return wire.Receipt{}, err
	}
	if w.Receipt == nil || !w.Receipt.Valid() {
		return wire.Receipt{}, fault.New("state_conflict")
	}
	return quotaOwnedResult(ctx, r, w.Admission.Command.ActorID, func(ctx context.Context, s *Store) (wire.Receipt, error) {
		out := *w.Receipt
		err := s.InTx(ctx, func(tx pgx.Tx) error {
			var owner string
			if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, w.Admission.Command.ActorID).Scan(&owner); err != nil {
				return err
			}
			var hash, raw []byte
			var actor *string
			err := tx.QueryRow(ctx, `SELECT actor_id::text,binding_hash,receipt FROM app.quota_commands WHERE id=$1 AND recovery_epoch=$2`, out.CommandID, s.Epoch).Scan(&actor, &hash, &raw)
			if err == nil {
				var old wire.Receipt
				if json.Unmarshal(raw, &old) != nil || actor == nil || *actor != owner || !bytes.Equal(hash, out.BindingHash) || !sameQuotaReceipt(old, out) {
					return fault.New("idempotency_conflict")
				}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			raw, err = json.Marshal(out)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO app.quota_commands(id,actor_id,binding_hash,receipt,recovery_epoch) VALUES($1,$2,$3,$4,$5)`, out.CommandID, owner, out.BindingHash, raw, s.Epoch); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
     VALUES($1,'QUOTA_RECEIPT','quota_command',$2,$3,2147483647)`, owner, out.CommandID, "quota-receipt:"+out.CommandID); err != nil {
				return err
			}
			return events.Append(ctx, tx, event.Envelope{ID: uuid.NewString(), Type: "media.quota_command.completed.v1", SchemaVersion: 1, Producer: "media", AggregateType: "quota_command", AggregateID: out.CommandID, AggregateVersion: 1, Generation: 1, OwnerID: owner, RecoveryEpoch: s.Epoch, OccurredAt: time.Now(), CorrelationID: correlation.From(ctx), Data: []byte(`{}`)})
		})
		if err != nil {
			return wire.Receipt{}, err
		}
		return out, nil
	})
}
func (r *RoutedRepository) CompleteQuota(ctx context.Context, w quota.Work, receipt wire.Receipt) error {
	if w.State != "ACTOR" {
		return fault.New("state_conflict")
	}
	return r.withQuotaWork(ctx, w, func(ctx context.Context, s *Store, current *quota.Work) error {
		if current.Receipt == nil || !sameQuotaReceipt(*current.Receipt, receipt) {
			return fault.New("idempotency_conflict")
		}
		if _, err := s.Pool.Exec(ctx, `UPDATE app.quota_workflows SET state='COMPLETE' WHERE id=$1`, current.Admission.ID); err != nil {
			return err
		}
		_, err := s.Pool.Exec(ctx, `UPDATE app.quota_coordinator_state SET active_id=NULL,lease_token=NULL,lease_until=NULL WHERE singleton`)
		return err
	})
}
func (r *RoutedRepository) QuotaDeliveryFor(ctx context.Context, actor, id string) (wire.CommandReference, wire.Receipt, error) {
	if !upload.ValidID(actor) || !upload.ValidID(id) {
		return wire.CommandReference{}, wire.Receipt{}, fault.New("invalid_request")
	}
	type delivery struct {
		ref     wire.CommandReference
		receipt wire.Receipt
	}
	result, err := ownedResult(ctx, r, actor, func(ctx context.Context, s *Store) (delivery, error) {
		ref, receipt, err := s.QuotaDelivery(ctx, id)
		if err == nil && (ref.ActorID != actor || !wire.CompletedQuota(ref, receipt).ValidFor(ref)) {
			return delivery{}, fault.New("state_conflict")
		}
		return delivery{ref, receipt}, err
	})
	if err != nil {
		return wire.CommandReference{}, wire.Receipt{}, err
	}
	return result.ref, result.receipt, nil
}

var _ quota.WorkflowRepository = (*RoutedRepository)(nil)
var _ quota.Repository = (*RoutedRepository)(nil)
