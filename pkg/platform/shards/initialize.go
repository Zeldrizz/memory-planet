package shards

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
)

// Initialize installs a shard's first placement after schema migrations. It is
// an explicit deployment capability, never part of API startup. Later bucket
// moves require fencing and copying data; rerunning bootstrap cannot move them.
func Initialize(ctx context.Context, dsn string, catalog *Catalog, shardID string) error {
	if catalog == nil || catalog.version != 1 {
		return errors.New("initial shard catalogue required")
	}
	buckets := []int{}
	for _, route := range catalog.routes {
		if route.Generation != 1 {
			return errors.New("bootstrap cannot install moved bucket generations")
		}
		if route.ShardID == shardID {
			buckets = append(buckets, route.Bucket)
		}
	}
	if len(buckets) == 0 {
		return errors.New("bootstrap shard has no assigned buckets")
	}
	configuration, err := database.DedicatedConfig(dsn, catalog.service, "migration")
	if err != nil {
		return err
	}
	config := configuration.ConnConfig
	config.ConnectTimeout = 5 * time.Second
	config.RuntimeParams["statement_timeout"] = "30000"
	config.RuntimeParams["lock_timeout"] = "5000"
	config.RuntimeParams["idle_in_transaction_session_timeout"] = "30000"
	connection, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return errors.New("shard bootstrap connection unavailable")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = connection.Close(cleanup)
	}()
	var permitted bool
	if err := connection.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND EXISTS(
      SELECT FROM pg_roles WHERE rolname=session_user AND NOT rolsuper
      AND NOT rolcreatedb AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls
      AND pg_has_role(session_user,$1,'MEMBER'))`, "mp_"+catalog.service+"_owner").Scan(&permitted); err != nil || !permitted {
		return errors.New("shard bootstrap requires its unprivileged migration login on the primary")
	}
	tx, err := connection.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err = tx.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{"mp_" + catalog.service + "_owner"}.Sanitize()); err != nil {
		return errors.New("shard bootstrap owner unavailable")
	}
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('memoryplanet/shard-bootstrap',0))`); err != nil {
		return err
	}
	var ready bool
	if err = tx.QueryRow(ctx, `SELECT NOT c.restore_required AND b.phase NOT IN ('FROZEN','RESTORING')
      AND (c.recovery_epoch=$1 OR (c.recovery_epoch IS NULL AND b.restore_id IS NULL))
      FROM app.runtime_control c CROSS JOIN runtime.recovery_barrier b
      WHERE c.singleton AND b.singleton FOR UPDATE OF c,b`, catalog.epoch).Scan(&ready); err != nil || !ready {
		return errors.New("shard bootstrap recovery lineage is not ready")
	}
	var identities, routes int
	if err = tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime.shard_identity),
      (SELECT count(*) FROM runtime.bucket_routes)`).Scan(&identities, &routes); err != nil {
		return err
	}
	if identities == 0 && routes == 0 {
		if _, err = tx.Exec(ctx, `INSERT INTO runtime.shard_identity(singleton,service,shard_id,recovery_epoch)
          VALUES(true,$1,$2,$3)`, catalog.service, shardID, catalog.epoch); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO runtime.bucket_routes(bucket,shard_id,generation,recovery_epoch,state)
          SELECT unnest($1::integer[]),$2,1,$3,'ACTIVE'`, buckets, shardID, catalog.epoch); err != nil {
			return err
		}
	} else {
		var identical bool
		if err = tx.QueryRow(ctx, `SELECT
          (SELECT count(*)=1 AND bool_and(singleton AND service=$1 AND shard_id=$2 AND recovery_epoch=$3)
           FROM runtime.shard_identity)
          AND (SELECT count(*)=$4 AND bool_and(bucket=ANY($5::integer[]) AND shard_id=$2
           AND generation=1 AND recovery_epoch=$3 AND state='ACTIVE') FROM runtime.bucket_routes)`,
			catalog.service, shardID, catalog.epoch, len(buckets), buckets).Scan(&identical); err != nil {
			return err
		}
		if !identical {
			return errors.New("existing shard placement differs; explicit recovery or bucket move required")
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE app.runtime_control SET recovery_epoch=$1
      WHERE singleton AND recovery_epoch IS NULL AND NOT restore_required`, catalog.epoch); err != nil {
		return err
	}
	if catalog.control != "" {
		if err = declareControl(ctx, tx, catalog); err != nil {
			return err
		}
	}
	// Bulk placement has no planner statistics on a fresh primary. Waiting
	// for autovacuum can make a cached queue plan compare every route with
	// every bucket in its window before the first user request arrives.
	if _, err = tx.Exec(ctx, `ANALYZE runtime.shard_identity, runtime.bucket_routes`); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
