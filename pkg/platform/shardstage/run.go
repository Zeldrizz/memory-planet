package shardstage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
)

type Projection struct {
	Table               Table
	Source              string
	OptionalSourceTable bool
	Parameters          []any
	Transform           func(json.RawMessage) (json.RawMessage, error)
}

type Plan struct {
	Service string
	// SourceService is set only when a derived catalogue is rebuilt from its owner.
	SourceService string
	Projections   []Projection
	ExtraLocks    []Table
	BeforeCopy    func(context.Context, pgx.Tx, map[string]pgx.Tx) error
	AfterCopy     func(context.Context, map[string]pgx.Tx) error
}

// Copy runs an offline transfer. Each target must be initialized and closed
// to the service's runtime login. All participants are verified before any
// commit. A retry compares existing rows and adds rows still missing.
func Copy(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string, plan Plan) (map[string]uint64, error) {
	return run(ctx, sourceDSN, sourceSet, catalog, directory, plan, false)
}

// Verify compares the projection of a frozen source with staged primaries.
// Both sides use read-only snapshots. Keep staging and runtime writers stopped
// until all participants have been verified and the cutover begins.
func Verify(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string, plan Plan) (map[string]uint64, error) {
	return run(ctx, sourceDSN, sourceSet, catalog, directory, plan, true)
}

func run(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string, plan Plan, readOnly bool) (map[string]uint64, error) {
	set, err := uuid.Parse(sourceSet)
	if err != nil || set == uuid.Nil || set.String() != sourceSet || catalog == nil ||
		catalog.Service() != plan.Service || catalog.Version() != 1 || len(plan.Projections) == 0 {
		return nil, errors.New("frozen source set and matching initial catalogue required")
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("staging deadline required")
	}
	placement := make([]string, shards.BucketCount)
	buckets := make(map[string][]int32)
	for i := range placement {
		route, _ := catalog.Bucket(i)
		if route.Generation != 1 {
			return nil, errors.New("staging requires initial bucket generations")
		}
		placement[i] = route.ShardID
		buckets[route.ShardID] = append(buckets[route.ShardID], int32(i))
	}

	sourceService := plan.SourceService
	if sourceService == "" {
		sourceService = plan.Service
	}
	source, err := shards.OpenMigration(ctx, sourceDSN, sourceService)
	if err != nil {
		return nil, err
	}
	defer closeConnection(ctx, source)
	sourceTx, err := source.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, errors.New("read-only source snapshot unavailable")
	}
	if err := settings(ctx, sourceTx, sourceService); err != nil {
		return nil, err
	}
	frozen, err := readFrozenSource(ctx, sourceTx, sourceSet, catalog.Epoch())
	if err != nil {
		return nil, err
	}

	primaries := make(map[string]pgx.Tx, len(buckets))
	for _, endpoint := range catalog.Endpoints() {
		dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return nil, err
		}
		target, err := shards.OpenMigration(ctx, dsn, plan.Service)
		if err != nil {
			return nil, fmt.Errorf("cannot connect to target %s", endpoint.ID)
		}
		defer closeConnection(ctx, target)
		var options pgx.TxOptions
		if readOnly {
			options = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
		}
		tx, err := target.BeginTx(ctx, options)
		if err != nil {
			return nil, fmt.Errorf("cannot start staging on target %s", endpoint.ID)
		}
		if err := settings(ctx, tx, plan.Service); err != nil {
			return nil, err
		}
		if readOnly {
			err = verifyClosedPlacement(ctx, tx, catalog.Epoch(), endpoint.ID, plan.Service, buckets[endpoint.ID], false)
		} else {
			err = checkTarget(ctx, tx, catalog.Epoch(), endpoint.ID, buckets[endpoint.ID], plan)
		}
		if err != nil {
			return nil, fmt.Errorf("target %s: %w", endpoint.ID, err)
		}
		primaries[endpoint.ID] = tx
	}

	if plan.BeforeCopy != nil {
		if err := plan.BeforeCopy(ctx, sourceTx, primaries); err != nil {
			return nil, err
		}
	}
	for _, endpoint := range catalog.Endpoints() {
		if err := bindSource(ctx, primaries[endpoint.ID], frozen, readOnly); err != nil {
			return nil, fmt.Errorf("target %s: %w", endpoint.ID, err)
		}
	}
	counts := make(map[string]uint64, len(plan.Projections))
	for _, projection := range plan.Projections {
		writer := newWriter(projection.Table, primaries, readOnly)
		if err := copyProjection(ctx, sourceTx, projection, placement, writer); err != nil {
			return nil, err
		}
		n, err := writer.Finish(ctx)
		if err != nil {
			return nil, err
		}
		counts[projection.Table.Name] = n
	}
	if plan.AfterCopy != nil {
		if err := plan.AfterCopy(ctx, primaries); err != nil {
			return nil, err
		}
	}
	if !readOnly {
		for _, endpoint := range catalog.Endpoints() {
			if _, err := primaries[endpoint.ID].Exec(ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
				return nil, fmt.Errorf("target %s failed deferred constraints", endpoint.ID)
			}
		}
	}
	if err := sourceTx.Commit(ctx); err != nil {
		return nil, errors.New("source snapshot did not complete")
	}
	// A control-primary admission must be durable before its owner-side
	// receipt. A partially committed transfer can retain a conservative charge.
	control := catalog.ControlShard()
	if control != "" {
		if err := commitPrimary(ctx, primaries[control], control); err != nil {
			return nil, err
		}
	}
	for _, endpoint := range catalog.Endpoints() {
		if endpoint.ID == control {
			continue
		}
		if err := commitPrimary(ctx, primaries[endpoint.ID], endpoint.ID); err != nil {
			return nil, err
		}
	}
	return counts, nil
}

func commitPrimary(ctx context.Context, tx pgx.Tx, id string) error {
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("target %s commit unconfirmed; retry against the same frozen source set", id)
	}
	return nil
}

func closeConnection(ctx context.Context, conn *pgx.Conn) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = conn.Close(cleanup)
}

func settings(ctx context.Context, tx pgx.Tx, service string) error {
	for _, stmt := range []string{
		"SET LOCAL ROLE " + pgx.Identifier{"mp_" + service + "_owner"}.Sanitize(),
		"SET LOCAL TIME ZONE 'UTC'",
		"SET LOCAL bytea_output TO 'hex'",
		"SET LOCAL idle_in_transaction_session_timeout TO 0",
		"SET LOCAL statement_timeout TO 0",
		"SET LOCAL search_path TO pg_catalog, public",
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return errors.New("cannot establish staging session")
		}
	}
	return nil
}

func readFrozenSource(ctx context.Context, tx pgx.Tx, set, epoch string) (frozenSource, error) {
	binding := frozenSource{setID: set}
	err := tx.QueryRow(ctx, `SELECT b.database_id::text, b.epoch
		FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c
		WHERE b.singleton AND c.singleton AND b.phase='FROZEN' AND b.recovery_set_id=$1
			AND c.recovery_epoch IS DISTINCT FROM $2::uuid`, set, epoch).Scan(&binding.databaseID, &binding.epoch)
	if err != nil {
		return frozenSource{}, errors.New("source must match the frozen set and use a different epoch")
	}
	var sharded bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('runtime.shard_identity') IS NOT NULL`).Scan(&sharded); err != nil {
		return frozenSource{}, errors.New("cannot inspect source layout")
	}
	if sharded {
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime.shard_identity)`).Scan(&sharded); err != nil || sharded {
			return frozenSource{}, errors.New("source must contain the complete unsharded database")
		}
	}
	return binding, nil
}

func checkTarget(ctx context.Context, tx pgx.Tx, epoch, id string, buckets []int32, plan Plan) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('memoryplanet/shard-bootstrap',0))`); err != nil {
		return errors.New("cannot lock target placement")
	}
	if err := verifyClosedPlacement(ctx, tx, epoch, id, plan.Service, buckets, true); err != nil {
		return err
	}
	tables := make([]string, 0, len(plan.Projections)+len(plan.ExtraLocks))
	for _, p := range plan.Projections {
		tables = append(tables, p.Table.Qualified())
	}
	for _, t := range plan.ExtraLocks {
		tables = append(tables, t.Qualified())
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE "+strings.Join(tables, ",")+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return errors.New("staging tables are in use")
	}
	return nil
}

func verifyClosedPlacement(ctx context.Context, tx pgx.Tx, epoch, id, service string, buckets []int32, lock bool) error {
	var closed bool
	query := `SELECT s.service=$5 AND s.shard_id=$1 AND s.recovery_epoch=$2
		AND c.recovery_epoch=$2 AND b.phase='OPEN' AND b.restore_id IS NULL
		AND NOT has_database_privilege($6,current_database(),'CONNECT')
		AND NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND usename=$6)
		AND (SELECT count(*)=$3 AND bool_and(bucket=ANY($4) AND shard_id=$1 AND recovery_epoch=$2
			AND generation=1 AND state='ACTIVE') FROM runtime.bucket_routes)
		FROM runtime.shard_identity s CROSS JOIN app.runtime_control c CROSS JOIN runtime.recovery_barrier b
		WHERE s.singleton AND c.singleton AND b.singleton`
	if lock {
		query += " FOR SHARE OF s,c,b"
	}
	err := tx.QueryRow(ctx, query, id, epoch, len(buckets), buckets, service, "mp_"+service+"_runtime").Scan(&closed)
	if err != nil || !closed {
		return errors.New("staging requires the expected placement with runtime sessions and CONNECT closed")
	}
	return nil
}

func copyProjection(ctx context.Context, tx pgx.Tx, p Projection, placement []string, writer *Writer) error {
	if p.OptionalSourceTable {
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", p.Table.Qualified()).Scan(&exists); err != nil {
			return fmt.Errorf("cannot inspect source %s", p.Table.Name)
		}
		if !exists {
			return nil
		}
	}
	parameters := append([]any{placement}, p.Parameters...)
	rows, err := tx.Query(ctx, p.Source, parameters...)
	if err != nil {
		return fmt.Errorf("source %s projection unavailable", p.Table.Name)
	}
	defer rows.Close()
	for rows.Next() {
		var shard string
		var row json.RawMessage
		if err := rows.Scan(&shard, &row); err != nil {
			return fmt.Errorf("invalid source %s row", p.Table.Name)
		}
		if p.Transform != nil {
			row, err = p.Transform(row)
			if err != nil {
				return fmt.Errorf("source %s row: %w", p.Table.Name, err)
			}
		}
		if err := writer.Add(ctx, shard, row); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return fmt.Errorf("source %s scan did not complete", p.Table.Name)
	}
	return nil
}

func Destination(owner string) string {
	// Same formula as runtime.owner_bucket. The legacy database has no shard
	// functions, so bind the entire validated map to the read-only projection.
	digest := "sha256(uuid_send(" + owner + "))"
	return "($1::text[])[1+get_byte(" + digest + ",0)*16+get_byte(" + digest + ",1)/16]"
}
