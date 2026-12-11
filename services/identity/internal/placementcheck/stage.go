package placementcheck

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
)

const (
	importBatchSize  = 128
	importBatchBytes = 512 << 10
)

type stagingPrimary struct {
	conn *pgx.Conn
	tx   pgx.Tx
}

type batchWriter struct {
	table      importTable
	batches    map[string][]json.RawMessage
	batchBytes map[string]int
	expected   map[string]uint64
	primaries  map[string]stagingPrimary
}

// Stage copies an authentication snapshot into an unsealed first placement.
// Existing rows on a retry must match all imported values. This operation
// never creates the READY seal, enables a role or changes a bucket assignment.
func Stage(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string, inboxEvidence io.Reader) (Result, error) {
	set, err := uuid.Parse(sourceSet)
	if err != nil || set == uuid.Nil || set.String() != sourceSet || catalog == nil ||
		catalog.Service() != "identity" || catalog.Version() != 1 {
		return Result{}, errors.New("frozen source set and initial Identity catalogue required")
	}
	if _, ok := ctx.Deadline(); !ok {
		return Result{}, errors.New("legacy staging deadline required")
	}
	for i := range shards.BucketCount {
		route, _ := catalog.Bucket(i)
		if route.Generation != 1 {
			return Result{}, errors.New("cannot stage historical rows in moved buckets")
		}
	}
	primaries := make(map[string]stagingPrimary)
	defer func() {
		for _, primary := range primaries {
			closeStagingConnection(ctx, primary.conn)
		}
	}()
	counts := make(map[string]uint64)
	err = snapshot(ctx, sourceDSN, func(source pgx.Tx) error {
		if err := verifySingleStore(ctx, source); err != nil {
			return err
		}
		var frozen bool
		err := source.QueryRow(ctx, `SELECT b.phase='FROZEN' AND b.recovery_set_id=$1
			AND c.recovery_epoch IS DISTINCT FROM $2::uuid
			FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c
			WHERE b.singleton AND c.singleton`, sourceSet, catalog.Epoch()).Scan(&frozen)
		if err != nil || !frozen {
			return errors.New("source snapshot is outside the selected frozen set")
		}
		if _, err := source.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout TO 0"); err != nil {
			return errors.New("cannot establish streaming snapshot session")
		}
		for _, endpoint := range catalog.Endpoints() {
			dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
			if err != nil {
				return err
			}
			primary, err := stagingConnection(ctx, dsn, catalog, endpoint.ID)
			if err != nil {
				return fmt.Errorf("target %s: %w", endpoint.ID, err)
			}
			primaries[endpoint.ID] = primary
		}
		for _, table := range legacyTables() {
			writer := stagingWriter(table, primaries)
			if err := stageAccounts(ctx, source, catalog, writer); err != nil {
				return err
			}
			n, err := writer.finish(ctx)
			if err != nil {
				return err
			}
			counts[table.name] = n
		}
		if err := stageRegistration(ctx, source, catalog, set, primaries, counts); err != nil {
			return err
		}
		writer := stagingWriter(tokenLocator, primaries)
		if err := stageTokenLocators(ctx, source, catalog, writer); err != nil {
			return err
		}
		n, err := writer.finish(ctx)
		if err != nil {
			return err
		}
		counts[tokenLocator.name] = n
		if err := stageTransport(ctx, source, catalog, primaries, counts, inboxEvidence); err != nil {
			return err
		}
		return restartAuditSequences(ctx, primaries)
	})
	if err != nil {
		return Result{}, err
	}
	for _, endpoint := range catalog.Endpoints() {
		if err := primaries[endpoint.ID].tx.Commit(ctx); err != nil {
			return Result{}, fmt.Errorf("target %s commit unconfirmed; retry against the same frozen source set", endpoint.ID)
		}
	}
	return Result{Shards: len(primaries), Rows: counts}, nil
}

func stagingConnection(ctx context.Context, dsn string, catalog *shards.Catalog, id string) (stagingPrimary, error) {
	conn, err := shards.OpenMigration(ctx, dsn, "identity")
	if err != nil {
		return stagingPrimary{}, err
	}
	ready := false
	defer func() {
		if !ready {
			closeStagingConnection(ctx, conn)
		}
	}()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return stagingPrimary{}, errors.New("staging transaction unavailable")
	}
	for _, statement := range []string{
		"SET LOCAL ROLE mp_identity_owner",
		"SET LOCAL TIME ZONE 'UTC'",
		"SET LOCAL bytea_output TO 'hex'",
		"SET LOCAL idle_in_transaction_session_timeout TO 0",
		"SET LOCAL search_path TO pg_catalog",
		"SELECT pg_advisory_xact_lock(hashtextextended('memoryplanet/shard-bootstrap',0))",
	} {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return stagingPrimary{}, errors.New("cannot establish staging session")
		}
	}
	if err := verifyPlacement(ctx, tx, catalog, id); err != nil {
		return stagingPrimary{}, err
	}
	var openForStaging bool
	err = tx.QueryRow(ctx, `SELECT NOT c.restore_required AND c.recovery_epoch=$1
		AND b.phase='OPEN' AND b.restore_id IS NULL
		AND NOT EXISTS (SELECT FROM runtime.identity_bootstrap)
		AND NOT EXISTS (SELECT FROM runtime.bucket_routes WHERE state<>'ACTIVE')
		FROM app.runtime_control c CROSS JOIN runtime.recovery_barrier b
		WHERE c.singleton AND b.singleton FOR SHARE OF c,b`, catalog.Epoch()).Scan(&openForStaging)
	if err != nil || !openForStaging {
		return stagingPrimary{}, errors.New("target must be initialized and unsealed")
	}
	tables := append(legacyTables(),
		principalLocator, ownerReceipt, registrationParticipant, registrationWorkflow, tokenLocator,
		outboxHistory, inboxHistory, quarantineHistory, rejectedHistory, privacyReplayHistory)
	names := make([]string, len(tables))
	for i, table := range tables {
		names[i] = table.qualified()
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE "+strings.Join(names, ",")+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return stagingPrimary{}, errors.New("staging tables are in use")
	}
	ready = true
	return stagingPrimary{conn: conn, tx: tx}, nil
}

func closeStagingConnection(ctx context.Context, conn *pgx.Conn) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = conn.Close(cleanup)
}

func stagingWriter(table importTable, primaries map[string]stagingPrimary) *batchWriter {
	return &batchWriter{
		table: table, primaries: primaries, batches: make(map[string][]json.RawMessage),
		expected: make(map[string]uint64), batchBytes: make(map[string]int),
	}
}

func (w *batchWriter) add(ctx context.Context, id string, row json.RawMessage) error {
	w.batches[id] = append(w.batches[id], row)
	w.expected[id]++
	w.batchBytes[id] += len(row)
	if len(w.batches[id]) == importBatchSize || w.batchBytes[id] >= importBatchBytes {
		return w.flush(ctx, id)
	}
	return nil
}

func (w *batchWriter) flush(ctx context.Context, id string) error {
	rows := w.batches[id]
	if len(rows) == 0 {
		return nil
	}
	tx := w.primaries[id].tx
	insert, compare := w.table.statements()
	if _, err := tx.Exec(ctx, insert, rows); err != nil {
		return fmt.Errorf("target %s rejected %s staging rows", id, w.table.name)
	}
	var count int
	if err := tx.QueryRow(ctx, compare, rows).Scan(&count); err != nil || count != len(rows) {
		return fmt.Errorf("target %s changed historical %s rows", id, w.table.name)
	}
	delete(w.batches, id)
	delete(w.batchBytes, id)
	return nil
}

func (w *batchWriter) finish(ctx context.Context) (uint64, error) {
	var count uint64
	for id, primary := range w.primaries {
		if err := w.flush(ctx, id); err != nil {
			return 0, err
		}
		var actual uint64
		if err := primary.tx.QueryRow(ctx, "SELECT count(*) FROM "+w.table.qualified()).Scan(&actual); err != nil || actual != w.expected[id] {
			return 0, fmt.Errorf("target %s has unmatched %s rows", id, w.table.name)
		}
		count += actual
	}
	return count, nil
}

func stageAccounts(ctx context.Context, source pgx.Tx, catalog *shards.Catalog, writer *batchWriter) error {
	table := writer.table
	query := table.projection
	if query == "" {
		query = "SELECT r." + table.owner + "::text,to_jsonb(r) FROM (SELECT " +
			strings.Join(table.columns, ",") + " FROM " + table.qualified() + ") AS r"
	}
	rows, err := source.Query(ctx, query)
	if err != nil {
		return fmt.Errorf("source %s rows unavailable", table.name)
	}
	defer rows.Close()
	for rows.Next() {
		var owner string
		var raw json.RawMessage
		if err := rows.Scan(&owner, &raw); err != nil {
			return fmt.Errorf("invalid source %s row", table.name)
		}
		route, err := legacyRoute(catalog, table, owner)
		if err != nil {
			return fmt.Errorf("invalid routing key for source %s row", table.name)
		}
		if err := writer.add(ctx, route.ShardID, raw); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return fmt.Errorf("source %s scan did not complete", table.name)
	}
	return nil
}

func legacyRoute(catalog *shards.Catalog, table importTable, key string) (shards.Route, error) {
	if !table.bucket {
		return catalog.Owner(key)
	}
	digest, err := hex.DecodeString(key)
	if err != nil || len(digest) != 32 {
		return shards.Route{}, errors.New("invalid routing digest")
	}
	return catalog.Bucket(int(digest[0])<<4 | int(digest[1])>>4)
}
