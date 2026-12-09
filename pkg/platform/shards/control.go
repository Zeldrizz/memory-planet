package shards

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// WithControl enters only the declared, activated physical control primary.
// Like owner transactions it never replays an unknown write outcome.
func (r *Router) WithControl(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	if r.catalog == nil || r.catalog.control == "" || fn == nil {
		return ErrRouteUnavailable
	}
	digest := r.catalog.ControlCommitment()
	return r.withRoute(ctx, Route{Bucket: -1, ShardID: r.catalog.control}, func(ctx context.Context, tx pgx.Tx, _ Route) error {
		if _, err := tx.Exec(ctx, `SELECT runtime.require_control($1,$2,$3,$4,$5)`,
			r.catalog.service, r.catalog.control, r.catalog.epoch, r.catalog.version, digest[:]); err != nil {
			return routeError(err)
		}
		return fn(ctx, tx)
	})
}

// declareControl runs in the explicit shard-bootstrap transaction. Repeating
// the same declaration is safe; a changed placement requires a real migration.
func declareControl(ctx context.Context, tx pgx.Tx, catalog *Catalog) error {
	digest := catalog.ControlCommitment()
	if _, err := tx.Exec(ctx, `INSERT INTO runtime.control_placement(singleton,service,control_shard,recovery_epoch,map_version,catalogue_hash)
        VALUES(true,$1,$2,$3,$4,$5) ON CONFLICT(singleton) DO NOTHING`,
		catalog.service, catalog.control, catalog.epoch, catalog.version, digest[:]); err != nil {
		return err
	}
	var identical bool
	err := tx.QueryRow(ctx, `SELECT service=$1 AND control_shard=$2 AND recovery_epoch=$3
        AND map_version=$4 AND catalogue_hash=$5 FROM runtime.control_placement WHERE singleton FOR SHARE`,
		catalog.service, catalog.control, catalog.epoch, catalog.version, digest[:]).Scan(&identical)
	if err != nil {
		return err
	}
	if !identical {
		return errors.New("control placement differs; explicit data migration required")
	}
	return nil
}

// InitializeControl verifies every declared primary before activating a global
// service ledger. The service callback must establish its own durable genesis
// or verified backfill in the final control transaction. It runs once, before
// READY; a retry after a confirmed activation does not reset service data.
// Migration credentials never enter the application runtime.
func InitializeControl(ctx context.Context, catalog *Catalog, dsns map[string]string, initialize func(context.Context, pgx.Tx) error) error {
	if catalog == nil || catalog.control == "" || catalog.version != 1 || initialize == nil || len(dsns) != len(catalog.endpoints) {
		return errors.New("complete initial control placement and initializer required")
	}
	for _, endpoint := range catalog.endpoints {
		if dsn, ok := dsns[endpoint.ID]; !ok || dsn == "" {
			return errors.New("missing control bootstrap endpoint")
		}
	}
	for _, endpoint := range catalog.endpoints {
		if err := verifyControlDeclaration(ctx, catalog, endpoint.ID, dsns[endpoint.ID]); err != nil {
			return err
		}
	}
	conn, err := OpenMigration(ctx, dsns[catalog.control], catalog.service)
	if err != nil {
		return err
	}
	defer closeMigration(ctx, conn)
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackControl(ctx, tx)
	if _, err = tx.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{"mp_" + catalog.service + "_owner"}.Sanitize()); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `SELECT runtime.require_shard($1,$2,$3)`, catalog.service, catalog.control, catalog.epoch); err != nil {
		return err
	}
	digest := catalog.ControlCommitment()
	var ready bool
	err = tx.QueryRow(ctx, `SELECT ready FROM runtime.control_placement
        WHERE singleton AND service=$1 AND control_shard=$2 AND recovery_epoch=$3 AND map_version=$4 AND catalogue_hash=$5
        FOR UPDATE`, catalog.service, catalog.control, catalog.epoch, catalog.version, digest[:]).Scan(&ready)
	if err != nil {
		return errors.New("control activation declaration changed")
	}
	if ready {
		return tx.Commit(ctx)
	}
	if err = initialize(ctx, tx); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE runtime.control_placement SET ready=true WHERE singleton`); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func verifyControlDeclaration(ctx context.Context, catalog *Catalog, id, dsn string) error {
	conn, err := OpenMigration(ctx, dsn, catalog.service)
	if err != nil {
		return err
	}
	defer closeMigration(ctx, conn)
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackControl(ctx, tx)
	if _, err = tx.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{"mp_" + catalog.service + "_owner"}.Sanitize()); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `SELECT runtime.require_shard($1,$2,$3)`, catalog.service, id, catalog.epoch); err != nil {
		return err
	}
	digest := catalog.ControlCommitment()
	var identical bool
	err = tx.QueryRow(ctx, `SELECT service=$1 AND control_shard=$2 AND recovery_epoch=$3 AND map_version=$4 AND catalogue_hash=$5
        FROM runtime.control_placement WHERE singleton FOR SHARE`, catalog.service, catalog.control, catalog.epoch, catalog.version, digest[:]).Scan(&identical)
	if err != nil || !identical {
		return errors.New("not every primary declared the same control placement")
	}
	return tx.Commit(ctx)
}

func closeMigration(ctx context.Context, conn *pgx.Conn) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = conn.Close(cleanup)
}
func rollbackControl(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}
