package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/administration"
	event "memoryplanet/contracts/events"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
)

func (s *Store) ApplyQuota(
	ctx context.Context,
	in wire.Admission,
	target *identity.AccountStatus,
) (wire.Receipt, error) {
	out := wire.Receipt{CommandID: in.ID, BindingHash: in.BindingHash}
	command := in.Command
	actor, actorErr := uuid.Parse(command.ActorID)
	id, idErr := uuid.Parse(in.ID)
	if actorErr != nil || actor == uuid.Nil || actor.String() != command.ActorID ||
		idErr != nil || id == uuid.Nil || id.String() != in.ID {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	if command.Action == "quota.default" && command.TargetID != "" {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	if command.Action == "quota.override" {
		targetID, err := uuid.Parse(command.TargetID)
		if err != nil || targetID == uuid.Nil || targetID.String() != command.TargetID {
			return wire.Receipt{}, fault.New("invalid_request")
		}
	}
	if command.ExpectedVersion < 1 || command.Change.LimitBytes < 0 || command.Change.LimitBytes > 1<<50 ||
		len(in.BindingHash) != 32 {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		// All quota/provisioning commands take policy before account locks.
		var policy wire.Policy
		if err := tx.QueryRow(ctx, `SELECT default_limit_bytes,version FROM app.storage_policy WHERE singleton FOR UPDATE`).
			Scan(&policy.DefaultLimitBytes, &policy.Version); err != nil {
			return err
		}
		var hash, receipt []byte
		var storedActor *string
		err := tx.QueryRow(ctx, `SELECT binding_hash,receipt,actor_id::text FROM app.quota_commands
            WHERE id=$1 AND recovery_epoch=$2 FOR UPDATE`, in.ID, s.Epoch).
			Scan(&hash, &receipt, &storedActor)
		if err == nil {
			if !bytes.Equal(hash, in.BindingHash) || storedActor != nil && *storedActor != command.ActorID {
				return fault.New("idempotency_conflict")
			}
			if storedActor == nil {
				// The caller loaded this admission from Identity, and its hash
				// binds the author. Resolve historical placement only on proof.
				if _, err := tx.Exec(ctx, `UPDATE app.quota_commands SET actor_id=$2 WHERE id=$1`, in.ID, command.ActorID); err != nil {
					return err
				}
			}
			return json.Unmarshal(receipt, &out)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// The retained receipt above remains readable after genesis. New
		// mutations must use the routed coordinator instead of a local bulk update.
		var projected bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_policy_genesis)`).Scan(&projected); err != nil {
			return err
		}
		if projected {
			return fault.New("operation_not_allowed")
		}
		if in.State != "ACCEPTED" {
			return fault.New("state_conflict")
		}
		if command.Action == "quota.default" {
			if policy.Version != command.ExpectedVersion {
				out.ErrorCode = "version_conflict"
			} else {
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.storage_policy SET default_limit_bytes=$1,version=version+1 WHERE singleton`,
					command.Change.LimitBytes,
				); err != nil {
					return err
				}
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.storage_accounts SET limit_bytes=$1,override_bytes=NULL,version=version+1,updated_at=now()
                    WHERE NOT tombstoned AND (override_bytes IS NULL OR $2)`,
					command.Change.LimitBytes,
					command.Change.ApplyToAll,
				); err != nil {
					return err
				}
				out.PreviousLimitBytes = &policy.DefaultLimitBytes
				out.LimitBytes = &command.Change.LimitBytes
			}
		} else if command.Action == "quota.override" {
			if target == nil {
				out.ErrorCode = "resource_not_found"
			} else if target.ID != command.TargetID {
				return fault.New("invalid_request")
			} else if target.State != "ACTIVE" && target.State != "PENDING_VERIFICATION" {
				out.ErrorCode = "state_conflict"
			} else {
				if err = lockAccount(ctx, tx, *target); err != nil {
					if errors.Is(err, pgx.ErrNoRows) {
						out.ErrorCode = "resource_not_found"
					} else if fault.Code(err) == "state_conflict" {
						out.ErrorCode = "state_conflict"
					} else {
						return err
					}
				} else {
					var current, version int64
					if err = tx.QueryRow(ctx, `SELECT limit_bytes,version FROM app.storage_accounts WHERE owner_id=$1`, target.ID).
						Scan(&current, &version); err != nil {
						return err
					}
					if version != command.ExpectedVersion {
						out.ErrorCode = "version_conflict"
					} else {
						limit := command.Change.LimitBytes
						if command.Change.UseDefault {
							limit = policy.DefaultLimitBytes
						}
						if _, err = tx.Exec(
							ctx,
							`UPDATE app.storage_accounts SET limit_bytes=$2,override_bytes=CASE WHEN $3 THEN NULL ELSE $2::bigint END,version=version+1,updated_at=now() WHERE owner_id=$1`,
							target.ID,
							limit,
							command.Change.UseDefault,
						); err != nil {
							return err
						}
						out.PreviousLimitBytes = &current
						out.LimitBytes = &limit
					}
				}
			}
		} else {
			return fault.New("operation_not_allowed")
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.quota_commands(id,binding_hash,receipt,recovery_epoch,actor_id) VALUES($1,$2,$3,$4,$5)`,
			in.ID,
			in.BindingHash,
			raw,
			s.Epoch,
			command.ActorID,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(kind,aggregate_type,aggregate_id,dedupe_key,max_attempts) VALUES('QUOTA_RECEIPT','quota_command',$1,$2,2147483647)`,
			in.ID,
			"quota-receipt:"+in.ID,
		); err != nil {
			return err
		}
		return events.Append(
			ctx,
			tx,
			event.Envelope{
				ID:               uuid.NewString(),
				Type:             "media.quota_command.completed.v1",
				SchemaVersion:    1,
				Producer:         "media",
				AggregateType:    "quota_command",
				AggregateID:      in.ID,
				AggregateVersion: 1,
				Generation:       1,
				OwnerID:          command.ActorID,
				RecoveryEpoch:    s.Epoch,
				OccurredAt:       time.Now(),
				CorrelationID:    correlation.From(ctx),
				Data:             []byte(`{}`),
			},
		)
	})
	if err != nil {
		return wire.Receipt{}, err
	}
	return out, nil
}

// QuotaDelivery loads the result and its Identity placement in one snapshot.
// Missing historical authors remain pending until an authenticated replay or
// a verified migration can resolve them; there is no all-shard lookup fallback.
func (s *Store) QuotaDelivery(ctx context.Context, id string) (wire.CommandReference, wire.Receipt, error) {
	var ref wire.CommandReference
	var out wire.Receipt
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var actor *string
		var raw []byte
		if err := tx.QueryRow(ctx, `SELECT actor_id::text,binding_hash,receipt FROM app.quota_commands
            WHERE id=$1 AND recovery_epoch=$2`, id, s.Epoch).Scan(&actor, &ref.BindingHash, &raw); err != nil {
			return err
		}
		if actor == nil {
			return fault.New("state_conflict")
		}
		ref.ActorID, ref.ID = *actor, id
		if err := json.Unmarshal(raw, &out); err != nil {
			return err
		}
		if out.CommandID != ref.ID || !bytes.Equal(out.BindingHash, ref.BindingHash) {
			return fault.New("state_conflict")
		}
		return nil
	})
	if err != nil {
		return wire.CommandReference{}, wire.Receipt{}, err
	}
	return ref, out, nil
}
func (s *Store) Quotas(ctx context.Context, ids []string) ([]wire.Quota, error) {
	out := []wire.Quota{}
	if len(ids) < 1 || len(ids) > 50 {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT app.materialize_quota_accounts($1::uuid[])`, ids); err != nil {
			return err
		}
		rows, err := tx.Query(
			ctx,
			`SELECT owner_id::text,limit_bytes,committed_bytes,reserved_bytes,override_bytes IS NULL,version FROM app.storage_accounts WHERE owner_id=ANY($1::uuid[]) ORDER BY owner_id`,
			ids,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item wire.Quota
			if err = rows.Scan(
				&item.OwnerID,
				&item.LimitBytes,
				&item.CommittedBytes,
				&item.ReservedBytes,
				&item.UsesDefault,
				&item.Version,
			); err != nil {
				return err
			}
			out = append(out, item)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
func (s *Store) StoragePolicy(ctx context.Context) (wire.Policy, error) {
	var out wire.Policy
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT default_limit_bytes,version FROM app.storage_policy WHERE singleton`).
			Scan(&out.DefaultLimitBytes, &out.Version)
	})
	return out, err
}
