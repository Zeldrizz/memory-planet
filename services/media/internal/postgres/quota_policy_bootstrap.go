package postgres

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/shards"
)

type quotaPolicySeed struct {
	shard, control, epoch string
	mapVersion            int64
	digest                []byte
	policy                wire.Policy
	ready                 bool
}
type quotaPolicySource struct {
	id     string
	conn   *pgx.Conn
	tx     pgx.Tx
	policy wire.Policy
	seed   *quotaPolicySeed
}

// InitializeQuotaPolicy is an explicit operator capability. It pins every
// physical primary before freezing the small policy rows, validates a common
// nonempty baseline and commits each local genesis before control READY.
// It never scans or updates accounts, resets usage or reactivates old history.
func InitializeQuotaPolicy(ctx context.Context, catalog *shards.Catalog, dsns map[string]string) error {
	if catalog == nil || catalog.Service() != "media" || catalog.ControlShard() == "" || len(dsns) != len(catalog.Endpoints()) {
		return errors.New("complete Media quota policy bootstrap required")
	}
	for _, endpoint := range catalog.Endpoints() {
		if dsns[endpoint.ID] == "" {
			return errors.New("missing Media quota migration endpoint")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	sources := []quotaPolicySource{}
	defer func() {
		for i := len(sources) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_ = sources[i].tx.Rollback(cleanup)
			_ = sources[i].conn.Close(cleanup)
			stop()
		}
	}()
	var control int
	for _, endpoint := range catalog.Endpoints() {
		source, err := openQuotaPolicySource(ctx, catalog, endpoint.ID, dsns[endpoint.ID])
		if err != nil {
			return err
		}
		if endpoint.ID == catalog.ControlShard() {
			control = len(sources)
		}
		sources = append(sources, source)
	}
	active := sources[control].seed != nil && sources[control].seed.ready
	baseline := sources[control].policy
	for _, source := range sources {
		if source.seed != nil {
			baseline = source.seed.policy
			break
		}
	}
	for _, source := range sources {
		if source.seed != nil && !quotaSeedMatches(*source.seed, catalog, source.id, baseline) {
			return errors.New("quota policy genesis binding differs")
		}
		if active {
			if source.seed == nil || source.seed.ready != (source.id == catalog.ControlShard()) {
				return errors.New("active quota policy lost a local genesis")
			}
			if err := verifyQuotaPolicyHistory(ctx, source.tx, *source.seed, source.policy); err != nil {
				return err
			}
		} else {
			if source.policy != baseline || source.seed != nil && source.seed.ready {
				return errors.New("initial quota policy differs across primaries")
			}
			var revisions int64
			if err := source.tx.QueryRow(ctx, `SELECT count(*) FROM app.quota_policy_revisions`).Scan(&revisions); err != nil {
				return err
			}
			if revisions != 0 {
				return errors.New("unactivated quota policy contains projection history")
			}
		}
	}
	if !active {
		digest := catalog.ControlCommitment()
		for _, source := range sources {
			if source.seed != nil {
				continue
			}
			if _, err := source.tx.Exec(ctx, `INSERT INTO app.quota_policy_genesis
                (singleton,shard_id,control_shard,recovery_epoch,map_version,catalogue_hash,version,default_limit_bytes)
                VALUES(true,$1,$2,$3,$4,$5,$6,$7)`, source.id, catalog.ControlShard(), catalog.Epoch(),
				catalog.Version(), digest[:], baseline.Version, baseline.DefaultLimitBytes); err != nil {
				return err
			}
		}
	}
	// Any unknown COMMIT leaves the control readiness flag false. Retrying
	// verifies the same durable genesis; it does not guess whether to reset it.
	for _, source := range sources {
		if err := source.tx.Commit(ctx); err != nil {
			return err
		}
	}
	if active {
		return nil
	}
	tx, err := sources[control].conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(ctx, `SET LOCAL ROLE mp_media_owner`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),runtime.require_shard('media',$2,$1::uuid)`, catalog.Epoch(), catalog.ControlShard()); err != nil {
		return err
	}
	// A competing identical initializer may already have activated this seed.
	var ready bool
	digest := catalog.ControlCommitment()
	if err := tx.QueryRow(ctx, `SELECT ready FROM app.quota_policy_genesis WHERE singleton
        AND shard_id=$1 AND control_shard=$1 AND recovery_epoch=$2 AND map_version=$3
        AND catalogue_hash=$4 AND version=$5 AND default_limit_bytes=$6 FOR UPDATE`, catalog.ControlShard(),
		catalog.Epoch(), catalog.Version(), digest[:], baseline.Version, baseline.DefaultLimitBytes).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		if _, err := tx.Exec(ctx, `UPDATE app.quota_policy_genesis SET ready=true WHERE singleton`); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func openQuotaPolicySource(ctx context.Context, catalog *shards.Catalog, id, dsn string) (out quotaPolicySource, err error) {
	conn, err := shards.OpenMigration(ctx, dsn, "media")
	if err != nil {
		return out, err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		_ = conn.Close(ctx)
		return out, err
	}
	complete := false
	defer func() {
		if !complete {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer stop()
			_ = tx.Rollback(cleanup)
			_ = conn.Close(cleanup)
		}
	}()
	if _, err = tx.Exec(ctx, `SET LOCAL ROLE mp_media_owner`); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),runtime.require_shard('media',$2,$1::uuid)`, catalog.Epoch(), id); err != nil {
		return out, err
	}
	var admitted bool
	if err = tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('memoryplanet/media-quota-policy',0))`).Scan(&admitted); err != nil {
		return out, err
	}
	if !admitted {
		return out, errors.New("quota policy initialization already in progress")
	}
	if _, err = tx.Exec(ctx, `SELECT 1 FROM runtime.shard_identity WHERE singleton FOR UPDATE`); err != nil {
		return out, err
	}
	digest := catalog.ControlCommitment()
	var matches bool
	if err = tx.QueryRow(ctx, `SELECT service='media' AND control_shard=$1 AND recovery_epoch=$2
        AND map_version=$3 AND catalogue_hash=$4 FROM runtime.control_placement WHERE singleton FOR SHARE`,
		catalog.ControlShard(), catalog.Epoch(), catalog.Version(), digest[:]).Scan(&matches); err != nil {
		return out, err
	}
	if !matches {
		return out, errors.New("quota policy control declaration differs")
	}
	out = quotaPolicySource{id: id, conn: conn, tx: tx}
	if err = tx.QueryRow(ctx, `SELECT default_limit_bytes,version FROM app.storage_policy WHERE singleton FOR UPDATE`).Scan(&out.policy.DefaultLimitBytes, &out.policy.Version); err != nil {
		return out, err
	}
	if out.policy.DefaultLimitBytes < 0 || out.policy.DefaultLimitBytes > 1<<50 || out.policy.Version < 1 {
		return out, errors.New("invalid existing quota policy")
	}
	var seed quotaPolicySeed
	err = tx.QueryRow(ctx, `SELECT shard_id,control_shard,recovery_epoch::text,map_version,catalogue_hash,
        version,default_limit_bytes,ready FROM app.quota_policy_genesis WHERE singleton`).Scan(&seed.shard, &seed.control,
		&seed.epoch, &seed.mapVersion, &seed.digest, &seed.policy.Version, &seed.policy.DefaultLimitBytes, &seed.ready)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err == nil {
		out.seed = &seed
	}
	complete = true
	return out, nil
}

func quotaSeedMatches(seed quotaPolicySeed, catalog *shards.Catalog, id string, baseline wire.Policy) bool {
	digest := catalog.ControlCommitment()
	return seed.shard == id && seed.control == catalog.ControlShard() && seed.epoch == catalog.Epoch() &&
		seed.mapVersion == catalog.Version() && bytes.Equal(seed.digest, digest[:]) && seed.policy == baseline
}

func verifyQuotaPolicyHistory(ctx context.Context, tx pgx.Tx, seed quotaPolicySeed, head wire.Policy) error {
	var count int64
	var first, last *int64
	var sameEpoch bool
	if err := tx.QueryRow(ctx, `SELECT count(*),min(version),max(version),coalesce(bool_and(recovery_epoch=$1),true)
        FROM app.quota_policy_revisions`, seed.epoch).Scan(&count, &first, &last, &sameEpoch); err != nil {
		return err
	}
	if !sameEpoch || head.Version < seed.policy.Version || count != head.Version-seed.policy.Version {
		return errors.New("quota policy history is incomplete")
	}
	if count == 0 {
		if head != seed.policy {
			return errors.New("quota policy baseline changed")
		}
		return nil
	}
	if first == nil || last == nil || *first != seed.policy.Version+1 || *last != head.Version {
		return errors.New("quota policy history has a gap")
	}
	var limit int64
	if err := tx.QueryRow(ctx, `SELECT default_limit_bytes FROM app.quota_policy_revisions WHERE version=$1`, head.Version).Scan(&limit); err != nil {
		return err
	}
	if limit != head.DefaultLimitBytes {
		return errors.New("quota policy head differs from its history")
	}
	return nil
}
