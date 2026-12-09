package postgres

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func validateQuotaPolicyAdmission(in wire.Admission) error {
	c := in.Command
	if !upload.ValidID(in.ID) || !upload.ValidID(c.ActorID) || len(in.BindingHash) != 32 ||
		c.Action != "quota.default" || c.TargetID != "" || c.ExpectedVersion < 1 ||
		c.ExpectedVersion == math.MaxInt64 || c.Change.UseDefault ||
		c.Change.LimitBytes < 0 || c.Change.LimitBytes > 1<<50 {
		return fault.New("invalid_request")
	}
	if in.State != "ACCEPTED" && in.State != "SUCCEEDED" && in.State != "FAILED" {
		return fault.New("state_conflict")
	}
	return nil
}

// ProjectQuotaPolicy is one background stage, not a public mutation endpoint.
// Its admission must come from the canonical Identity command, verified by the
// application service. The coordinator retains progress and final receipts.
// No control connection remains held while the target primary is entered.
func (r *RoutedRepository) ProjectQuotaPolicy(ctx context.Context, shardID string, in wire.Admission) (wire.Policy, error) {
	if err := validateQuotaPolicyAdmission(in); err != nil {
		return wire.Policy{}, err
	}
	known := false
	for _, endpoint := range r.router.Catalog().Endpoints() {
		known = known || endpoint.ID == shardID
	}
	if !known {
		return wire.Policy{}, fault.New("invalid_request")
	}
	if err := r.quotaPolicyReady(ctx); err != nil {
		return wire.Policy{}, err
	}

	// Owned roots use at most two seconds. Four seconds allow their existing
	// shared pins to drain before this short, account-free projection commits.
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	err := shards.RetryAdmission(ctx, func(ctx context.Context) error {
		return r.router.WithShard(ctx, shardID, func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `SELECT app.apply_quota_policy_projection($1,$2,$3,$4,$5,$6)`,
				in.Command.ExpectedVersion+1, in.ID, in.BindingHash, in.Command.Change.LimitBytes,
				in.Command.Change.ApplyToAll, in.State == "ACCEPTED")
			return err
		})
	})
	if err != nil {
		return wire.Policy{}, routedError(err)
	}
	return wire.Policy{DefaultLimitBytes: in.Command.Change.LimitBytes, Version: in.Command.ExpectedVersion + 1}, nil
}

func (r *RoutedRepository) quotaPolicyReady(ctx context.Context) error {
	digest := r.router.Catalog().ControlCommitment()
	return r.withQuotaControl(ctx, func(ctx context.Context, store *Store) error {
		var ready bool
		err := store.Pool.QueryRow(ctx, `SELECT ready FROM app.quota_policy_genesis
            WHERE singleton AND shard_id=$1 AND control_shard=$1 AND recovery_epoch=$2
              AND map_version=$3 AND catalogue_hash=$4`, r.router.Catalog().ControlShard(),
			r.router.Catalog().Epoch(), r.router.Catalog().Version(), digest[:]).Scan(&ready)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && !ready {
			return fault.New("dependency_unavailable")
		}
		return err
	})
}
