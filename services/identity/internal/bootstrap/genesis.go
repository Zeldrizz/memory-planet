// Package bootstrap seals a verified, empty first Identity placement. It never
// guesses ownership, imports historical tokens or overwrites nonempty data.
package bootstrap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/shards"
)

const protocol = 1

type Node struct{ ID, DSN string }
type Result struct {
	ID     string
	Shards int
}
type seal struct {
	id, state         string
	catalog, manifest []byte
}
type participant struct {
	id       string
	conn     *pgx.Conn
	tx       pgx.Tx
	previous *seal
}

// Genesis has two durable phases. PREPARED blocks runtime traffic. READY is
// written only after every primary has the same committed preparation proof.
// A retry resumes those proofs; READY databases are never reclassified as empty.
func Genesis(ctx context.Context, catalog *shards.Catalog, nodes []Node) (Result, error) {
	digest, ids, err := routingDigest(catalog)
	if err != nil {
		return Result{}, err
	}
	if len(nodes) != len(ids) {
		return Result{}, errors.New("complete identity migration endpoints required")
	}
	nodes = append([]Node(nil), nodes...)
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	for i, node := range nodes {
		if node.ID != ids[i] || node.DSN == "" {
			return Result{}, errors.New("identity migration endpoints differ from catalogue")
		}
	}
	peers := make([]*participant, 0, len(nodes))
	defer func() {
		for _, peer := range peers {
			closeParticipant(ctx, peer)
		}
	}()
	for _, node := range nodes {
		conn, err := shards.OpenMigration(ctx, node.DSN, "identity")
		if err != nil {
			return Result{}, err
		}
		p := &participant{id: node.ID, conn: conn}
		peers = append(peers, p)
		tx, err := conn.Begin(ctx)
		if err != nil {
			return Result{}, errors.New("identity bootstrap transaction unavailable")
		}
		p.tx = tx
		if _, err := tx.Exec(ctx, `SET LOCAL ROLE mp_identity_owner`); err != nil {
			return Result{}, err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('memoryplanet/shard-bootstrap',0))`); err != nil {
			return Result{}, err
		}
		var ready bool
		if err := tx.QueryRow(ctx, `SELECT NOT c.restore_required AND c.recovery_epoch=$1 AND b.restore_id IS NULL
            AND b.phase NOT IN ('FROZEN','RESTORING') AND i.service='identity' AND i.shard_id=$2 AND i.recovery_epoch=$1
            FROM app.runtime_control c CROSS JOIN runtime.recovery_barrier b CROSS JOIN runtime.shard_identity i
            WHERE c.singleton AND b.singleton AND i.singleton FOR SHARE OF c,b,i`, catalog.Epoch(), node.ID).Scan(&ready); err != nil || !ready {
			return Result{}, errors.New("identity genesis requires its original open recovery lineage")
		}
		if err := verifyRoutes(ctx, tx, catalog, node.ID); err != nil {
			return Result{}, err
		}
		p.previous, err = readSeal(ctx, tx, catalog.Epoch())
		if err != nil {
			return Result{}, err
		}
		if p.previous == nil || p.previous.state != "READY" {
			if err := lockData(ctx, tx); err != nil {
				return Result{}, err
			}
		}
	}
	var bootstrapID string
	anyReady, missing := false, false
	for _, peer := range peers {
		if peer.previous == nil {
			missing = true
			continue
		}
		previous := peer.previous
		if !bytes.Equal(previous.catalog, digest[:]) {
			return Result{}, errors.New("identity bootstrap catalogue changed")
		}
		if bootstrapID != "" && bootstrapID != previous.id {
			return Result{}, errors.New("identity bootstrap proofs disagree")
		}
		bootstrapID = previous.id
		anyReady = anyReady || previous.state == "READY"
	}
	if anyReady && missing {
		return Result{}, errors.New("ready identity placement has a missing primary proof; recovery required")
	}
	if bootstrapID == "" {
		bootstrapID = uuid.NewString()
	}
	manifest := manifestDigest(catalog.Epoch(), bootstrapID, digest, ids)
	for _, peer := range peers {
		if peer.previous != nil && !bytes.Equal(peer.previous.manifest, manifest[:]) {
			return Result{}, errors.New("identity bootstrap manifest changed")
		}
		if peer.previous != nil && peer.previous.state == "READY" {
			continue
		}
		if err := verifyEmpty(ctx, peer.tx); err != nil {
			return Result{}, err
		}
		if peer.previous == nil {
			if _, err := peer.tx.Exec(ctx, `INSERT INTO runtime.identity_bootstrap(recovery_epoch,bootstrap_id,protocol,catalog_digest,manifest_digest,state)
                VALUES($1,$2,1,$3,$4,'PREPARED')`, catalog.Epoch(), bootstrapID, digest[:], manifest[:]); err != nil {
				return Result{}, err
			}
		}
	}
	// A failed/uncertain commit leaves only PREPARED records. No API may use
	// them. Retrying retains the same ID and verifies every remaining primary.
	for _, peer := range peers {
		if err := peer.tx.Commit(ctx); err != nil {
			return Result{}, errors.New("identity genesis preparation commit unconfirmed")
		}
		peer.tx = nil
	}
	for _, peer := range peers {
		tx, err := peer.conn.Begin(ctx)
		if err != nil {
			return Result{}, err
		}
		peer.tx = tx
		if _, err := tx.Exec(ctx, `SET LOCAL ROLE mp_identity_owner`); err != nil {
			return Result{}, err
		}
		previous, err := readSeal(ctx, tx, catalog.Epoch())
		if err != nil || previous == nil || previous.id != bootstrapID || !bytes.Equal(previous.catalog, digest[:]) || !bytes.Equal(previous.manifest, manifest[:]) {
			return Result{}, errors.New("identity genesis preparation is not complete")
		}
		if err := tx.Commit(ctx); err != nil {
			return Result{}, err
		}
		peer.tx = nil
	}
	for _, peer := range peers {
		tx, err := peer.conn.Begin(ctx)
		if err != nil {
			return Result{}, err
		}
		peer.tx = tx
		if _, err := tx.Exec(ctx, `SET LOCAL ROLE mp_identity_owner`); err != nil {
			return Result{}, err
		}
		if _, err := tx.Exec(ctx, `UPDATE runtime.identity_bootstrap SET state='READY',ready_at=clock_timestamp()
            WHERE recovery_epoch=$1 AND bootstrap_id=$2 AND manifest_digest=$3 AND state='PREPARED'`, catalog.Epoch(), bootstrapID, manifest[:]); err != nil {
			return Result{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return Result{}, errors.New("identity genesis readiness commit unconfirmed")
		}
		peer.tx = nil
	}
	return Result{ID: bootstrapID, Shards: len(peers)}, nil
}

type queryRow interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func readSeal(ctx context.Context, q queryRow, epoch string) (*seal, error) {
	var out seal
	err := q.QueryRow(ctx, `SELECT bootstrap_id::text,state,catalog_digest,manifest_digest
        FROM runtime.identity_bootstrap WHERE recovery_epoch=$1 AND protocol=1`, epoch).Scan(&out.id, &out.state, &out.catalog, &out.manifest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &out, err
}
func closeParticipant(parent context.Context, p *participant) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	if p.tx != nil {
		_ = p.tx.Rollback(ctx)
	}
	_ = p.conn.Close(ctx)
}
func routingDigest(catalog *shards.Catalog) ([32]byte, []string, error) {
	if catalog == nil || catalog.Service() != "identity" || catalog.Version() != 1 {
		return [32]byte{}, nil, errors.New("first identity catalogue required")
	}
	routes := make([]shards.Route, shards.BucketCount)
	for bucket := range shards.BucketCount {
		route, err := catalog.Bucket(bucket)
		if err != nil || route.Generation != 1 {
			return [32]byte{}, nil, errors.New("genesis cannot replace moved buckets")
		}
		routes[bucket] = route
	}
	ids := []string{}
	for _, endpoint := range catalog.Endpoints() {
		ids = append(ids, endpoint.ID)
	}
	raw, err := json.Marshal([]any{protocol, catalog.Epoch(), catalog.Version(), ids, routes})
	return sha256.Sum256(raw), ids, err
}
func manifestDigest(epoch, id string, catalog [32]byte, ids []string) [32]byte {
	raw, _ := json.Marshal([]any{"memory-planet/identity-genesis/v1", epoch, id, catalog, ids})
	return sha256.Sum256(raw)
}
func verifyRoutes(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, id string) error {
	expected := []int32{}
	for bucket := range shards.BucketCount {
		route, _ := catalog.Bucket(bucket)
		if route.ShardID == id {
			expected = append(expected, int32(bucket))
		}
	}
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT count(*)=$1 AND bool_and(bucket=ANY($2) AND shard_id=$3 AND generation=1 AND recovery_epoch=$4 AND state='ACTIVE')
        FROM (SELECT * FROM runtime.bucket_routes FOR SHARE) AS routes`, len(expected), expected, id, catalog.Epoch()).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return errors.New("identity genesis placement differs from catalogue")
	}
	return nil
}

var allowedMetadata = map[string]bool{
	"runtime.schema_migrations": true, "runtime.recovery_barrier": true, "runtime.shard_identity": true,
	"runtime.bucket_routes": true, "runtime.identity_bootstrap": true,
}

func dataTables(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname IN ('app','runtime') AND c.relkind IN ('r','p') ORDER BY n.nspname,c.relname`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tables := []string{}
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			return nil, err
		}
		if schema == "app" && name == "runtime_control" {
			continue
		}
		if !allowedMetadata[schema+"."+name] {
			tables = append(tables, pgx.Identifier{schema, name}.Sanitize())
		}
	}
	return tables, rows.Err()
}
func lockData(ctx context.Context, tx pgx.Tx) error {
	tables, err := dataTables(ctx, tx)
	if err != nil {
		return err
	}
	if len(tables) == 0 {
		return errors.New("identity genesis schema incomplete")
	}
	_, err = tx.Exec(ctx, "LOCK TABLE "+strings.Join(tables, ",")+" IN ACCESS EXCLUSIVE MODE")
	return err
}
func verifyEmpty(ctx context.Context, tx pgx.Tx) error {
	tables, err := dataTables(ctx, tx)
	if err != nil {
		return err
	}
	expressions := make([]string, len(tables))
	for i, table := range tables {
		expressions[i] = "EXISTS(SELECT 1 FROM " + table + ")"
	}
	var nonempty bool
	if err := tx.QueryRow(ctx, "SELECT "+strings.Join(expressions, " OR ")).Scan(&nonempty); err != nil {
		return err
	}
	if nonempty {
		return errors.New("identity genesis refuses existing data; verified import or recovery required")
	}
	return nil
}

// String exposes only nonsecret deployment identity, never credentials.
func (r Result) String() string {
	return fmt.Sprintf("Identity genesis ready: %d shards (%s)", r.Shards, r.ID)
}
