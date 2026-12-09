package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/media/internal/quota"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func quotaTargets(catalog *shards.Catalog) []string {
	targets := []string{}
	for _, endpoint := range catalog.Endpoints() {
		if endpoint.ID != catalog.ControlShard() {
			targets = append(targets, endpoint.ID)
		}
	}
	slices.Sort(targets)
	return append(targets, catalog.ControlShard())
}

func validateQuotaAdmission(in wire.Admission) error {
	c := in.Command
	if !upload.ValidID(in.ID) || !upload.ValidID(c.ActorID) || len(in.BindingHash) != 32 || c.ExpectedVersion < 1 || c.ExpectedVersion == math.MaxInt64 || c.Change.LimitBytes < 0 || c.Change.LimitBytes > 1<<50 {
		return fault.New("invalid_request")
	}
	switch c.Action {
	case "quota.default":
		if c.TargetID != "" || c.Change.UseDefault {
			return fault.New("invalid_request")
		}
	case "quota.override":
		if !upload.ValidID(c.TargetID) || c.Change.ApplyToAll {
			return fault.New("invalid_request")
		}
	default:
		return fault.New("operation_not_allowed")
	}
	if in.State != "ACCEPTED" && in.State != "SUCCEEDED" && in.State != "FAILED" {
		return fault.New("state_conflict")
	}
	return nil
}

func (r *RoutedRepository) quotaCoordinatorReady(ctx context.Context, s *Store) error {
	targets, _ := json.Marshal(quotaTargets(r.router.Catalog()))
	digest := r.router.Catalog().ControlCommitment()
	var ready bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_coordinator_genesis
   WHERE singleton AND recovery_epoch=$1 AND map_version=$2 AND catalogue_hash=$3 AND targets=$4::jsonb)
   AND EXISTS(SELECT 1 FROM app.quota_coordinator_state WHERE singleton)
   AND EXISTS(SELECT 1 FROM app.quota_policy_genesis WHERE singleton AND ready AND shard_id=$5 AND control_shard=$5
     AND recovery_epoch=$1 AND map_version=$2 AND catalogue_hash=$3)`, s.Epoch, r.router.Catalog().Version(), digest[:], targets, r.router.Catalog().ControlShard()).Scan(&ready)
	if err == nil && !ready {
		return fault.New("dependency_unavailable")
	}
	return err
}

// A successful return transfers responsibility to Media's persistent queue.
// A lost COMMIT response returns no acknowledgement; replay finds the same ID.
func (r *RoutedRepository) SubmitQuota(ctx context.Context, in wire.Admission) (wire.QuotaSubmission, error) {
	if err := validateQuotaAdmission(in); err != nil {
		return wire.QuotaSubmission{}, err
	}
	ref := wire.CommandReference{ActorID: in.Command.ActorID, ID: in.ID, BindingHash: in.BindingHash}
	out := wire.AcceptedQuota(ref)
	err := r.withControl(ctx, func(ctx context.Context, s *Store) error {
		if err := r.quotaCoordinatorReady(ctx, s); err != nil {
			return err
		}
		// Queue insertion and selection use the same singleton. Ordinals therefore
		// follow committed admission order, rather than concurrent sequence allocation.
		if _, err := s.Pool.Exec(ctx, `SELECT 1 FROM app.quota_coordinator_state WHERE singleton FOR UPDATE`); err != nil {
			return err
		}
		var same bool
		var state string
		var raw []byte
		parameters, err := json.Marshal(in.Command)
		if err != nil {
			return err
		}
		err = s.Pool.QueryRow(ctx, `SELECT actor_id=$2 AND binding_hash=$3 AND parameters=$4::jsonb,state,receipt
    FROM app.quota_workflows WHERE id=$1`, in.ID, in.Command.ActorID, in.BindingHash, parameters).Scan(&same, &state, &raw)
		if err == nil {
			if !same {
				return fault.New("idempotency_conflict")
			}
			if state == "COMPLETE" {
				var receipt wire.Receipt
				if err = json.Unmarshal(raw, &receipt); err != nil {
					return err
				}
				out = wire.CompletedQuota(ref, receipt)
				if !out.ValidFor(ref) {
					return fault.New("state_conflict")
				}
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if in.State != "ACCEPTED" {
			return fault.New("state_conflict")
		}
		targets, _ := json.Marshal(quotaTargets(r.router.Catalog()))
		digest := r.router.Catalog().ControlCommitment()
		_, err = s.Pool.Exec(ctx, `INSERT INTO app.quota_workflows
   (id,actor_id,binding_hash,parameters,recovery_epoch,map_version,catalogue_hash,targets,state)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,'QUEUED')`, in.ID, in.Command.ActorID, in.BindingHash, parameters, s.Epoch, r.router.Catalog().Version(), digest[:], targets)
		return err
	})
	if err != nil {
		return wire.QuotaSubmission{}, err
	}
	return out, nil
}

func scanQuotaWork(row pgx.Row, token string) (*quota.Work, error) {
	var w quota.Work
	var parameters, targets, receipt []byte
	var version, limit *int64
	err := row.Scan(&w.Admission.ID, &w.Admission.Command.ActorID, &w.Admission.BindingHash, &parameters, &w.State, &targets, &w.Next, &version, &limit, &receipt)
	if err != nil {
		return nil, err
	}
	actor := w.Admission.Command.ActorID
	if err = json.Unmarshal(parameters, &w.Admission.Command); err != nil {
		return nil, err
	}
	if w.Admission.Command.ActorID != actor {
		return nil, fault.New("state_conflict")
	}
	if err = json.Unmarshal(targets, &w.Targets); err != nil {
		return nil, err
	}
	if receipt != nil {
		w.Receipt = &wire.Receipt{}
		if err = json.Unmarshal(receipt, w.Receipt); err != nil {
			return nil, err
		}
		if !w.Receipt.Valid() || w.Receipt.CommandID != w.Admission.ID || !bytes.Equal(w.Receipt.BindingHash, w.Admission.BindingHash) {
			return nil, fault.New("state_conflict")
		}
	}
	if version != nil && limit != nil {
		w.Policy = wire.Policy{Version: *version, DefaultLimitBytes: *limit}
	}
	w.Admission.State, w.Token = "ACCEPTED", token
	return &w, nil
}

const quotaWorkColumns = `id::text,actor_id::text,binding_hash,parameters,state,targets,next_target,policy_version,policy_limit,receipt`

// ReleaseQuota also serves as a visibility barrier after an uncertain claim:
// FOR UPDATE waits for that exact transaction before comparing lease tokens.
func (r *RoutedRepository) ReleaseQuota(ctx context.Context, token string) error {
	if !upload.ValidID(token) {
		return fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return shards.RetryAdmission(ctx, func(ctx context.Context) error {
		return r.withControl(ctx, func(ctx context.Context, s *Store) error {
			var current *string
			if err := s.Pool.QueryRow(ctx, `SELECT lease_token::text FROM app.quota_coordinator_state WHERE singleton FOR UPDATE`).Scan(&current); err != nil {
				return err
			}
			if current == nil || *current != token {
				return nil
			}
			_, err := s.Pool.Exec(ctx, `UPDATE app.quota_coordinator_state SET lease_token=NULL,lease_until=NULL WHERE singleton AND lease_token=$1`, token)
			return err
		})
	})
}
func (r *RoutedRepository) ClaimQuota(ctx context.Context, token string) (*quota.Work, error) {
	if !upload.ValidID(token) {
		return nil, fault.New("invalid_request")
	}
	var out *quota.Work
	err := r.withControl(ctx, func(ctx context.Context, s *Store) error {
		if err := r.quotaCoordinatorReady(ctx, s); err != nil {
			return err
		}
		var active *string
		var leased bool
		if err := s.Pool.QueryRow(ctx, `SELECT active_id::text,coalesce(lease_until>clock_timestamp(),false)
    FROM app.quota_coordinator_state WHERE singleton FOR UPDATE`).Scan(&active, &leased); err != nil {
			return err
		}
		if leased {
			return nil
		}
		if active == nil {
			var id string
			err := s.Pool.QueryRow(ctx, `SELECT id::text FROM app.quota_workflows WHERE state<>'COMPLETE' ORDER BY ordinal LIMIT 1`).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			active = &id
		}
		var err error
		out, err = scanQuotaWork(s.Pool.QueryRow(ctx, `SELECT `+quotaWorkColumns+` FROM app.quota_workflows WHERE id=$1 AND state<>'COMPLETE' FOR UPDATE`, *active), token)
		if err != nil {
			return err
		}
		// One step has an eight-second caller budget, including a four-second
		// projector. Fifteen seconds also cover bounded cancellation/cleanup.
		_, err = s.Pool.Exec(ctx, `UPDATE app.quota_coordinator_state SET active_id=$1,lease_token=$2,lease_until=clock_timestamp()+interval '15 seconds' WHERE singleton`, *active, token)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *RoutedRepository) withQuotaWork(ctx context.Context, requested quota.Work, fn func(context.Context, *Store, *quota.Work) error) error {
	if !upload.ValidID(requested.Admission.ID) || !upload.ValidID(requested.Token) {
		return fault.New("invalid_request")
	}
	return r.withControl(ctx, func(ctx context.Context, s *Store) error {
		if err := r.quotaCoordinatorReady(ctx, s); err != nil {
			return err
		}
		var live bool
		err := s.Pool.QueryRow(ctx, `SELECT coalesce(active_id=$1 AND lease_token=$2 AND lease_until>clock_timestamp(),false)
    FROM app.quota_coordinator_state WHERE singleton FOR UPDATE`, requested.Admission.ID, requested.Token).Scan(&live)
		if err != nil {
			return err
		}
		if !live {
			return fault.New("state_conflict")
		}
		retained, err := scanQuotaWork(s.Pool.QueryRow(ctx, `SELECT `+quotaWorkColumns+` FROM app.quota_workflows WHERE id=$1 FOR UPDATE`, requested.Admission.ID), requested.Token)
		if err != nil {
			return err
		}
		if retained.State != requested.State || retained.Next != requested.Next || retained.Admission.Command.ActorID != requested.Admission.Command.ActorID || !bytes.Equal(retained.Admission.BindingHash, requested.Admission.BindingHash) {
			return fault.New("state_conflict")
		}
		return fn(ctx, s, retained)
	})
}
func (r *RoutedRepository) PrepareQuota(ctx context.Context, w quota.Work) error {
	if w.State != "QUEUED" {
		return fault.New("state_conflict")
	}
	return r.withQuotaWork(ctx, w, func(ctx context.Context, s *Store, w *quota.Work) error {
		var policy wire.Policy
		if err := s.Pool.QueryRow(ctx, `SELECT default_limit_bytes,version FROM app.current_quota_policy()`).Scan(&policy.DefaultLimitBytes, &policy.Version); err != nil {
			return err
		}
		state := "TARGET"
		var receipt []byte
		if w.Admission.Command.Action == "quota.default" {
			state = "PROJECTING"
			if policy.Version != w.Admission.Command.ExpectedVersion {
				state = "ACTOR"
				receipt, _ = json.Marshal(wire.Receipt{CommandID: w.Admission.ID, BindingHash: w.Admission.BindingHash, ErrorCode: "version_conflict"})
			}
		}
		_, err := s.Pool.Exec(ctx, `UPDATE app.quota_workflows SET state=$2,policy_version=$3,policy_limit=$4,receipt=$5 WHERE id=$1`, w.Admission.ID, state, policy.Version, policy.DefaultLimitBytes, receipt)
		return err
	})
}
func (r *RoutedRepository) AcknowledgeQuotaProjection(ctx context.Context, w quota.Work, target string, policy wire.Policy) error {
	if w.State != "PROJECTING" {
		return fault.New("state_conflict")
	}
	return r.withQuotaWork(ctx, w, func(ctx context.Context, s *Store, w *quota.Work) error {
		if w.Next >= len(w.Targets) || w.Targets[w.Next] != target || policy.Version != w.Policy.Version+1 || policy.DefaultLimitBytes != w.Admission.Command.Change.LimitBytes {
			return fault.New("state_conflict")
		}
		if _, err := s.Pool.Exec(ctx, `INSERT INTO app.quota_projection_receipts(command_id,shard_id,version,limit_bytes) VALUES($1,$2,$3,$4)`, w.Admission.ID, target, policy.Version, policy.DefaultLimitBytes); err != nil {
			return err
		}
		state := "PROJECTING"
		var receipt []byte
		if w.Next+1 == len(w.Targets) {
			state = "ACTOR"
			receipt, _ = json.Marshal(wire.Receipt{CommandID: w.Admission.ID, BindingHash: w.Admission.BindingHash, PreviousLimitBytes: &w.Policy.DefaultLimitBytes, LimitBytes: &policy.DefaultLimitBytes})
		}
		_, err := s.Pool.Exec(ctx, `UPDATE app.quota_workflows SET next_target=next_target+1,state=$2,receipt=$3 WHERE id=$1`, w.Admission.ID, state, receipt)
		return err
	})
}
