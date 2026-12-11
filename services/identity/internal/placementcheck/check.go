// Package placementcheck compares offline Identity snapshots before a routing change.
package placementcheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/platform/shards"
)

type Result struct {
	Shards int               `json:"shards"`
	Rows   map[string]uint64 `json:"rows"`
}

type digest struct {
	rows     uint64
	rowsHash hash.Hash
}

func (d *digest) add(row []byte) {
	if d.rowsHash == nil {
		d.rowsHash = sha256.New()
	}
	d.rows++
	_, _ = d.rowsHash.Write(row)
}

func (d digest) equal(other digest) bool {
	return d.rows == other.rows && (d.rows == 0 || bytes.Equal(d.rowsHash.Sum(nil), other.rowsHash.Sum(nil)))
}

var ErrSourceCut = errors.New("source snapshot is outside the selected frozen set")
var ErrTargetPlacement = errors.New("Identity target must be initialized and unsealed with active initial bucket routes")

// Compare never changes data or opens a shard. Both inputs must stay quiescent
// for the entire check because PostgreSQL snapshots span one database at a time.
func Compare(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string) (Result, error) {
	set, err := uuid.Parse(sourceSet)
	if err != nil || set == uuid.Nil || set.String() != sourceSet || catalog == nil || catalog.Service() != "identity" || catalog.Version() != 1 {
		return Result{}, errors.New("frozen source set and initial Identity catalogue required")
	}
	if _, ok := ctx.Deadline(); !ok {
		return Result{}, errors.New("placement verification deadline required")
	}
	endpoints := catalog.Endpoints()
	shardIndex := make(map[string]int, len(endpoints))
	for i, endpoint := range endpoints {
		shardIndex[endpoint.ID] = i
	}
	expected := make([][len(checks)]digest, len(endpoints))
	err = snapshot(ctx, sourceDSN, func(tx pgx.Tx) error {
		if err := verifyFrozenSource(ctx, tx, sourceSet, catalog.Epoch()); err != nil {
			return err
		}
		for i, check := range checks {
			err := scan(ctx, tx, catalog, check, true, func(shard string, row []byte) error {
				expected[shardIndex[shard]][i].add(row)
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return Result{}, fmt.Errorf("source snapshot: %w", err)
	}

	result := Result{Shards: len(endpoints), Rows: make(map[string]uint64, len(checks))}
	for i, endpoint := range endpoints {
		dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return Result{}, err
		}
		err = snapshot(ctx, dsn, func(tx pgx.Tx) error {
			if err := verifyPlacement(ctx, tx, catalog, endpoint.ID); err != nil {
				return err
			}
			var staged bool
			if err := tx.QueryRow(ctx, unsealedPlacement, catalog.Epoch()).Scan(&staged); err != nil || !staged {
				return ErrTargetPlacement
			}
			for j, check := range checks {
				var actual digest
				err := scan(ctx, tx, catalog, check, false, func(shard string, row []byte) error {
					if shard != endpoint.ID {
						return errors.New("row belongs to a different shard")
					}
					actual.add(row)
					return nil
				})
				if err != nil {
					return err
				}
				if !actual.equal(expected[i][j]) {
					return fmt.Errorf("%s differs from source snapshot", check.name)
				}
				result.Rows[check.name] += actual.rows
			}
			return nil
		})
		if err != nil {
			return Result{}, fmt.Errorf("shard %s: %w", endpoint.ID, err)
		}
	}
	return result, nil
}

func snapshot(ctx context.Context, dsn string, read func(pgx.Tx) error) error {
	conn, err := shards.OpenMigration(ctx, dsn, "identity")
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	}()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return errors.New("read-only snapshot unavailable")
	}
	for _, statement := range []string{
		"SET LOCAL ROLE mp_identity_owner",
		"SET LOCAL TIME ZONE 'UTC'",
		"SET LOCAL bytea_output TO 'hex'",
		"SET LOCAL statement_timeout TO 0",
		"SET LOCAL search_path TO pg_catalog",
	} {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return errors.New("cannot establish snapshot settings")
		}
	}
	if err := read(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("snapshot did not complete")
	}
	return nil
}

func verifyFrozenSource(ctx context.Context, tx pgx.Tx, sourceSet, targetEpoch string) error {
	if err := verifySingleStore(ctx, tx); err != nil {
		return err
	}
	var frozen bool
	err := tx.QueryRow(ctx, `SELECT b.phase='FROZEN' AND b.recovery_set_id=$1
		AND c.recovery_epoch IS DISTINCT FROM $2::uuid
		FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c
		WHERE b.singleton AND c.singleton`, sourceSet, targetEpoch).Scan(&frozen)
	if err != nil || !frozen {
		return ErrSourceCut
	}
	return nil
}

const unsealedPlacement = `SELECT NOT c.restore_required AND c.recovery_epoch=$1
	AND b.phase='OPEN' AND b.restore_id IS NULL
	AND NOT EXISTS (SELECT FROM runtime.identity_bootstrap)
	AND NOT EXISTS (SELECT FROM runtime.bucket_routes WHERE state<>'ACTIVE')
	FROM app.runtime_control c CROSS JOIN runtime.recovery_barrier b
	WHERE c.singleton AND b.singleton`

func verifySingleStore(ctx context.Context, tx pgx.Tx) error {
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass('runtime.shard_identity') IS NOT NULL").Scan(&exists); err != nil {
		return errors.New("cannot inspect source layout")
	}
	if exists {
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM runtime.shard_identity)").Scan(&exists); err != nil || exists {
			return errors.New("source must contain the complete unsharded Identity store")
		}
	}
	return nil
}

func verifyPlacement(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, id string) error {
	var matches bool
	if err := tx.QueryRow(ctx, `SELECT service='identity' AND shard_id=$1 AND recovery_epoch=$2
		FROM runtime.shard_identity WHERE singleton`, id, catalog.Epoch()).Scan(&matches); err != nil || !matches {
		return errors.New("primary identity differs from catalogue")
	}
	want := 0
	for bucket := range shards.BucketCount {
		route, _ := catalog.Bucket(bucket)
		if route.ShardID == id {
			want++
		}
	}
	rows, err := tx.Query(ctx, `SELECT bucket,generation,shard_id=$1 AND recovery_epoch=$2
		FROM runtime.bucket_routes`, id, catalog.Epoch())
	if err != nil {
		return errors.New("primary routes unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var bucket int
		var generation int64
		var primaryMatch bool
		if err := rows.Scan(&bucket, &generation, &primaryMatch); err != nil {
			return errors.New("invalid primary route")
		}
		route, err := catalog.Bucket(bucket)
		if err != nil || !primaryMatch || route.ShardID != id || route.Generation != generation {
			return errors.New("primary routes differ from catalogue")
		}
		want--
	}
	if rows.Err() != nil || want != 0 {
		return errors.New("incomplete primary routes")
	}
	return nil
}

func scan(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, check query, source bool, collect func(string, []byte) error) error {
	statement := check.target
	if source {
		statement = check.source
	}
	rows, err := tx.Query(ctx, statement)
	if err != nil {
		return fmt.Errorf("%s snapshot unavailable", check.name)
	}
	defer rows.Close()
	for rows.Next() {
		var kind, key string
		var tokenHash, rowHash []byte
		if err := rows.Scan(&kind, &key, &tokenHash, &rowHash); err != nil || len(rowHash) != sha256.Size {
			return fmt.Errorf("invalid %s snapshot row", check.name)
		}
		route, err := routeRow(catalog, kind, key, tokenHash)
		if err != nil {
			return fmt.Errorf("invalid %s routing key", check.name)
		}
		if err := collect(route.ShardID, rowHash); err != nil {
			return fmt.Errorf("%s: %w", check.name, err)
		}
	}
	if rows.Err() != nil {
		return fmt.Errorf("%s snapshot did not complete", check.name)
	}
	return nil
}

func routeRow(catalog *shards.Catalog, kind, key string, tokenHash []byte) (shards.Route, error) {
	switch kind {
	case "owner":
		return catalog.Owner(key)
	case "email", "handle":
		bucket, err := registration.PrincipalBucket(kind, key)
		if err != nil {
			return shards.Route{}, err
		}
		return catalog.Bucket(bucket)
	default:
		token := identity.TokenLookup{Bucket: -1, Hash: tokenHash, Purpose: kind, Legacy: true}
		bucket, err := token.LegacyLocatorBucket()
		if err != nil {
			return shards.Route{}, err
		}
		return catalog.Bucket(bucket)
	}
}

func ownerRows(table, key, order, projection string) query {
	statement := fmt.Sprintf(`SELECT 'owner',t.%s::text,NULL::bytea,
		sha256(convert_to((%s)::text,'UTF8'))
		FROM app.%s AS t ORDER BY %s`, key, projection, table, order)
	return query{name: strings.ReplaceAll(table, "_", " "), source: statement, target: statement}
}
