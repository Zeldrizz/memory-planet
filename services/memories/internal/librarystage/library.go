// Package librarystage copies library data from an isolated, frozen Memories
// database to initialized primaries with runtime access closed.
package librarystage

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
	"memoryplanet/platform/shardstage"
)

// Copy preserves object identities and participant records. Media payloads,
// workflow admission and reopening runtime access are separate operations.
func Copy(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string) (map[string]uint64, error) {
	set, err := uuid.Parse(sourceSet)
	if err != nil || set == uuid.Nil || set.String() != sourceSet || catalog == nil ||
		catalog.Service() != "memories" || catalog.Version() != 1 {
		return nil, errors.New("frozen source set and initial Memories catalogue required")
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("library staging deadline required")
	}
	placement := make([]string, shards.BucketCount)
	buckets := make(map[string][]int32)
	for i := range placement {
		route, _ := catalog.Bucket(i)
		if route.Generation != 1 {
			return nil, errors.New("library staging requires initial bucket generations")
		}
		placement[i] = route.ShardID
		buckets[route.ShardID] = append(buckets[route.ShardID], int32(i))
	}

	source, err := shards.OpenMigration(ctx, sourceDSN, "memories")
	if err != nil {
		return nil, err
	}
	defer closeConnection(ctx, source)
	sourceTx, err := source.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, errors.New("read-only Memories snapshot unavailable")
	}
	if err := settings(ctx, sourceTx); err != nil {
		return nil, err
	}
	if err := checkSource(ctx, sourceTx, sourceSet, catalog.Epoch()); err != nil {
		return nil, err
	}

	primaries := make(map[string]pgx.Tx, len(buckets))
	for _, endpoint := range catalog.Endpoints() {
		dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return nil, err
		}
		target, err := shards.OpenMigration(ctx, dsn, "memories")
		if err != nil {
			return nil, fmt.Errorf("cannot connect to Memories target %s", endpoint.ID)
		}
		defer closeConnection(ctx, target)
		tx, err := target.Begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("cannot start staging on Memories target %s", endpoint.ID)
		}
		if err := settings(ctx, tx); err != nil {
			return nil, err
		}
		if err := checkTarget(ctx, tx, catalog.Epoch(), endpoint.ID, buckets[endpoint.ID]); err != nil {
			return nil, fmt.Errorf("target %s: %w", endpoint.ID, err)
		}
		primaries[endpoint.ID] = tx
	}

	counts := make(map[string]uint64, len(projections))
	for _, projection := range projections {
		writer := shardstage.NewWriter(projection.table, primaries)
		if err := copyProjection(ctx, sourceTx, projection, placement, writer); err != nil {
			return nil, err
		}
		n, err := writer.Finish(ctx)
		if err != nil {
			return nil, err
		}
		counts[projection.table.Name] = n
	}
	for _, endpoint := range catalog.Endpoints() {
		if _, err := primaries[endpoint.ID].Exec(ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
			return nil, fmt.Errorf("target %s failed deferred library constraints", endpoint.ID)
		}
	}
	if err := sourceTx.Commit(ctx); err != nil {
		return nil, errors.New("source snapshot did not complete")
	}
	for _, endpoint := range catalog.Endpoints() {
		if err := primaries[endpoint.ID].Commit(ctx); err != nil {
			return nil, fmt.Errorf("target %s commit unconfirmed; retry against the same frozen source set", endpoint.ID)
		}
	}
	return counts, nil
}

func closeConnection(ctx context.Context, conn *pgx.Conn) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = conn.Close(cleanup)
}

func settings(ctx context.Context, tx pgx.Tx) error {
	for _, stmt := range []string{
		"SET LOCAL ROLE mp_memories_owner",
		"SET LOCAL TIME ZONE 'UTC'",
		"SET LOCAL bytea_output TO 'hex'",
		"SET LOCAL idle_in_transaction_session_timeout TO 0",
		"SET LOCAL statement_timeout TO 0",
		"SET LOCAL search_path TO pg_catalog, public",
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return errors.New("cannot establish Memories staging session")
		}
	}
	return nil
}

func checkSource(ctx context.Context, tx pgx.Tx, set, epoch string) error {
	var frozen bool
	err := tx.QueryRow(ctx, `SELECT b.phase='FROZEN' AND b.recovery_set_id=$1
		AND c.recovery_epoch IS DISTINCT FROM $2::uuid
		FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c
		WHERE b.singleton AND c.singleton`, set, epoch).Scan(&frozen)
	if err != nil || !frozen {
		return errors.New("Memories source must match the frozen set and use a different epoch")
	}
	var sharded bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('runtime.shard_identity') IS NOT NULL`).Scan(&sharded); err != nil {
		return errors.New("cannot inspect source layout")
	}
	if sharded {
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime.shard_identity)`).Scan(&sharded); err != nil || sharded {
			return errors.New("source must contain the complete unsharded Memories database")
		}
	}
	var crossOwner bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM app.collection_memories m JOIN app.collections c ON c.id=m.collection_id
		WHERE m.owner_id<>c.owner_id)`).Scan(&crossOwner); err != nil {
		return errors.New("cannot verify album ownership")
	}
	if crossOwner {
		return errors.New("source includes cross-owner album links that need a verified reconciliation")
	}
	return nil
}

func checkTarget(ctx context.Context, tx pgx.Tx, epoch, id string, buckets []int32) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('memoryplanet/shard-bootstrap',0))`); err != nil {
		return errors.New("cannot lock target placement")
	}
	var closed bool
	err := tx.QueryRow(ctx, `SELECT s.service='memories' AND s.shard_id=$1 AND s.recovery_epoch=$2
		AND c.recovery_epoch=$2 AND b.phase='OPEN' AND b.restore_id IS NULL
		AND NOT has_database_privilege('mp_memories_runtime',current_database(),'CONNECT')
		AND NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND usename='mp_memories_runtime')
		AND (SELECT count(*)=$3 AND bool_and(bucket=ANY($4) AND shard_id=$1 AND recovery_epoch=$2
			AND generation=1 AND state='ACTIVE') FROM runtime.bucket_routes)
		FROM runtime.shard_identity s CROSS JOIN app.runtime_control c CROSS JOIN runtime.recovery_barrier b
		WHERE s.singleton AND c.singleton AND b.singleton FOR SHARE OF s,c,b`, id, epoch, len(buckets), buckets).Scan(&closed)
	if err != nil || !closed {
		return errors.New("library staging requires the expected placement with runtime sessions and CONNECT closed")
	}
	tables := make([]string, len(projections))
	for i, p := range projections {
		tables[i] = p.table.Qualified()
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE "+strings.Join(tables, ",")+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return errors.New("library staging tables are in use")
	}
	return nil
}

func copyProjection(ctx context.Context, tx pgx.Tx, p projection, placement []string, writer *shardstage.Writer) error {
	rows, err := tx.Query(ctx, p.source, placement)
	if err != nil {
		return fmt.Errorf("source %s projection unavailable", p.table.Name)
	}
	defer rows.Close()
	for rows.Next() {
		var shard string
		var row json.RawMessage
		if err := rows.Scan(&shard, &row); err != nil {
			return fmt.Errorf("invalid source %s row", p.table.Name)
		}
		if err := writer.Add(ctx, shard, row); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return fmt.Errorf("source %s scan did not complete", p.table.Name)
	}
	return nil
}
