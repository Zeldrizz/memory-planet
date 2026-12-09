package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/shards"
)

// InitializeRuntime seals local proofs only after the control ledgers and every
// local policy genesis have been verified. Repeating a complete seal is a read,
// not a cluster-wide exclusive migration. Partial COMMITs retain their proofs.
func InitializeRuntime(ctx context.Context, catalog *shards.Catalog, dsns map[string]string) error {
	if catalog == nil || catalog.Service() != "media" || catalog.ControlShard() == "" || len(dsns) != len(catalog.Endpoints()) {
		return errors.New("complete Media runtime bootstrap required")
	}
	for _, endpoint := range catalog.Endpoints() {
		if dsns[endpoint.ID] == "" {
			return errors.New("missing Media runtime migration endpoint")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	complete, err := runtimeAlreadySealed(ctx, catalog, dsns)
	if err != nil || complete {
		return err
	}
	// Bind an empty application epoch before taking the identity EXCLUSIVE
	// locks below. No later stage updates a row held by an old request.
	for _, endpoint := range catalog.Endpoints() {
		if err := bindMediaApplicationEpoch(ctx, catalog, endpoint.ID, dsns[endpoint.ID]); err != nil {
			return err
		}
	}
	sources := []quotaPolicySource{}
	defer func() {
		for i := len(sources) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_ = sources[i].tx.Rollback(cleanup)
			_ = sources[i].conn.Close(cleanup)
			stop()
		}
	}()
	control := -1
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
	if control < 0 || sources[control].seed == nil || !sources[control].seed.ready {
		return errors.New("Media quota policy must be initialized before runtime")
	}
	primary := sources[control]
	var capacity int64
	if err := primary.tx.QueryRow(ctx, `SELECT limit_bytes FROM app.archive_global_capacity WHERE singleton`).Scan(&capacity); err != nil {
		return err
	}
	if err := checkExistingArchiveCapacity(ctx, primary.tx, capacity); err != nil {
		return err
	}
	if err := verifyRuntimeControl(ctx, primary.tx, catalog, capacity); err != nil {
		return err
	}
	digest := catalog.ControlCommitment()
	baseline := primary.seed.policy
	for _, source := range sources {
		if source.seed == nil || !quotaSeedMatches(*source.seed, catalog, source.id, baseline) || source.seed.ready != (source.id == catalog.ControlShard()) {
			return errors.New("Media local policy genesis incomplete")
		}
		if err := verifyQuotaPolicyHistory(ctx, source.tx, *source.seed, source.policy); err != nil {
			return err
		}
		if _, err := source.tx.Exec(ctx, `INSERT INTO app.media_runtime_genesis
            (singleton,shard_id,control_shard,recovery_epoch,map_version,catalogue_hash,policy_version,policy_limit,archive_capacity)
            VALUES(true,$1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(singleton) DO NOTHING`, source.id, catalog.ControlShard(), catalog.Epoch(), catalog.Version(), digest[:], baseline.Version, baseline.DefaultLimitBytes, capacity); err != nil {
			return err
		}
		var identical bool
		if err := source.tx.QueryRow(ctx, `SELECT (shard_id,control_shard,recovery_epoch,map_version,catalogue_hash,policy_version,policy_limit,archive_capacity)
            IS NOT DISTINCT FROM ($1::text,$2::text,$3::uuid,$4::bigint,$5::bytea,$6::bigint,$7::bigint,$8::bigint)
            FROM app.media_runtime_genesis WHERE singleton FOR SHARE`, source.id, catalog.ControlShard(), catalog.Epoch(), catalog.Version(), digest[:], baseline.Version, baseline.DefaultLimitBytes, capacity).Scan(&identical); err != nil {
			return err
		}
		if !identical {
			return errors.New("Media runtime genesis differs; verified adoption required")
		}
		if _, err := source.tx.Exec(ctx, `SELECT app.require_media_runtime($1,$2,$3,$4,$5)`, source.id, catalog.ControlShard(), catalog.Epoch(), catalog.Version(), digest[:]); err != nil {
			return err
		}
	}
	// Control is last; an unknown non-control COMMIT is resolved by replaying
	// the same verified initializer, never by erasing its local proof.
	for _, source := range sources {
		if source.id != catalog.ControlShard() {
			if err := source.tx.Commit(ctx); err != nil {
				return err
			}
		}
	}
	return sources[control].tx.Commit(ctx)
}

func runtimeAlreadySealed(ctx context.Context, catalog *shards.Catalog, dsns map[string]string) (bool, error) {
	guard, err := RuntimeGuard(catalog)
	if err != nil {
		return false, err
	}
	complete := true
	for _, endpoint := range catalog.Endpoints() {
		conn, err := shards.OpenMigration(ctx, dsns[endpoint.ID], "media")
		if err != nil {
			return false, err
		}
		checkErr := func() error {
			tx, err := conn.Begin(ctx)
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
			if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),runtime.require_shard('media',$2,$1::uuid)`, catalog.Epoch(), endpoint.ID); err != nil {
				return err
			}
			var present bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.media_runtime_genesis WHERE singleton)`).Scan(&present); err != nil {
				return err
			}
			if !present {
				complete = false
				return tx.Commit(ctx)
			}
			if err := guard(ctx, tx, shards.Route{ShardID: endpoint.ID, Bucket: -1}); err != nil {
				return err
			}
			if endpoint.ID == catalog.ControlShard() {
				var capacity int64
				if err := tx.QueryRow(ctx, `SELECT archive_capacity FROM app.media_runtime_genesis WHERE singleton`).Scan(&capacity); err != nil {
					return err
				}
				if err := checkExistingArchiveCapacity(ctx, tx, capacity); err != nil {
					return err
				}
				if err := verifyRuntimeControl(ctx, tx, catalog, capacity); err != nil {
					return err
				}
			}
			return tx.Commit(ctx)
		}()
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		_ = conn.Close(cleanup)
		stop()
		if checkErr != nil {
			return false, checkErr
		}
	}
	return complete, nil
}

func bindMediaApplicationEpoch(ctx context.Context, catalog *shards.Catalog, id, dsn string) error {
	conn, err := shards.OpenMigration(ctx, dsn, "media")
	if err != nil {
		return err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		_ = conn.Close(cleanup)
	}()
	tx, err := conn.Begin(ctx)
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
	if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$2,true),runtime.require_shard('media',$1,$2::uuid)`, id, catalog.Epoch()); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE app.runtime_control SET recovery_epoch=$1 WHERE singleton AND recovery_epoch IS NULL AND NOT restore_required`, catalog.Epoch()); err != nil {
		return err
	}
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT recovery_epoch=$1 AND NOT restore_required FROM app.runtime_control WHERE singleton FOR SHARE`, catalog.Epoch()).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return errors.New("Media application epoch requires verified recovery")
	}
	return tx.Commit(ctx)
}

func verifyRuntimeControl(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, capacity int64) error {
	digest := catalog.ControlCommitment()
	targets, _ := json.Marshal(quotaTargets(catalog))
	var epoch string
	var version int64
	var commitment []byte
	var identical bool
	if err := tx.QueryRow(ctx, `SELECT recovery_epoch::text,map_version,catalogue_hash,targets=$1::jsonb FROM app.quota_coordinator_genesis WHERE singleton`, targets).Scan(&epoch, &version, &commitment, &identical); err != nil {
		return err
	}
	if epoch != catalog.Epoch() || version != catalog.Version() || !bytes.Equal(commitment, digest[:]) || !identical {
		return errors.New("Media quota coordinator binding differs")
	}
	if _, err := tx.Exec(ctx, `SELECT runtime.require_control('media',$1,$2,$3,$4)`, catalog.ControlShard(), catalog.Epoch(), catalog.Version(), digest[:]); err != nil {
		return err
	}
	var ready bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_coordinator_state WHERE singleton)
        AND EXISTS(SELECT 1 FROM app.archive_capacity_reconciliation WHERE singleton)
        AND EXISTS(SELECT 1 FROM app.archive_global_capacity WHERE singleton AND limit_bytes=$1)`, capacity).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("Media control feature state missing")
	}
	return nil
}
