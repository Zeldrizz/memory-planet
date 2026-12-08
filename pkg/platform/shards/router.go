package shards

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"memoryplanet/platform/correlation"
)

var ErrBusy = errors.New("database shard admission is full")
var ErrRouteUnavailable = errors.New("database bucket route is unavailable")

type Options struct {
	MaxConnsPerShard int32
	MaxInFlight      int
	MaxPending       int
	QueueWait        time.Duration
	ConnectTimeout   time.Duration
}

func DefaultOptions() Options {
	return Options{
		MaxConnsPerShard: 4,
		MaxInFlight:      32,
		MaxPending:       64,
		QueueWait:        20 * time.Millisecond,
		ConnectTimeout:   500 * time.Millisecond,
	}
}

type shard struct {
	pool   *pgxpool.Pool
	active chan struct{}
}

type Router struct {
	catalog *Catalog
	shards  map[string]*shard
	active  chan struct{}
	pending chan struct{}
	wait    time.Duration
	closed  atomic.Bool
	metrics *routerMetrics
}

// Open validates every endpoint but does not eagerly connect to every shard.
// A caller can use a healthy shard when an unrelated primary is unavailable.
func Open(ctx context.Context, catalog *Catalog, directory string, options Options) (*Router, error) {
	if catalog == nil || options.MaxConnsPerShard < 1 || options.MaxConnsPerShard > 200 || options.MaxInFlight < 1 || options.MaxPending < 0 || options.QueueWait <= 0 || options.ConnectTimeout <= 0 {
		return nil, errors.New("invalid database shard pool or admission limits")
	}
	r := &Router{
		catalog: catalog,
		shards:  make(map[string]*shard),
		active:  make(chan struct{}, options.MaxInFlight),
		pending: make(chan struct{}, options.MaxPending),
		wait:    options.QueueWait,
		metrics: newRouterMetrics(),
	}
	complete := false
	defer func() {
		if !complete {
			r.Close()
		}
	}()
	for _, endpoint := range catalog.endpoints {
		dsn, err := readDSN(filepath.Join(directory, endpoint.DSNFile))
		if err != nil {
			return nil, err
		}
		configuration, err := connectionConfiguration(dsn, catalog.service, "runtime")
		if err != nil {
			return nil, err
		}
		connection := configuration.ConnConfig
		connection.ConnectTimeout = options.ConnectTimeout
		connection.RuntimeParams["application_name"] = "memoryplanet/" + catalog.service + "/" + endpoint.ID
		connection.RuntimeParams["timezone"] = "UTC"
		connection.RuntimeParams["statement_timeout"] = "5000"
		connection.RuntimeParams["idle_in_transaction_session_timeout"] = "10000"
		configuration.MaxConns = options.MaxConnsPerShard
		configuration.MinConns = 0
		configuration.MaxConnLifetime = 30 * time.Minute
		configuration.MaxConnLifetimeJitter = 5 * time.Minute
		configuration.MaxConnIdleTime = time.Minute
		configuration.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
			var standby, unprivileged bool
			if err := connection.QueryRow(ctx, `SELECT pg_is_in_recovery(),EXISTS(
              SELECT 1 FROM pg_roles WHERE rolname=current_user
              AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole
              AND NOT rolreplication AND NOT rolbypassrls
              AND NOT pg_has_role(current_user,$1,'MEMBER'))`, "mp_"+catalog.service+"_owner").Scan(&standby, &unprivileged); err != nil {
				return errors.New("database primary or privilege check failed")
			}
			if standby || !unprivileged {
				return errors.New("authoritative shard requires a primary and an unprivileged runtime role")
			}
			return nil
		}
		pool, err := pgxpool.NewWithConfig(ctx, configuration)
		if err != nil {
			return nil, errors.New("database shard pool initialization failed")
		}
		r.shards[endpoint.ID] = &shard{pool: pool, active: make(chan struct{}, int(options.MaxConnsPerShard))}
	}
	complete = true
	return r, nil
}

func readDSN(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", errors.New("database shard credential file unavailable")
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, (32<<10)+1))
	if err != nil || len(raw) > 32<<10 || strings.ContainsRune(string(raw), 0) {
		return "", errors.New("invalid database shard credential file")
	}
	return strings.TrimSpace(string(raw)), nil
}

func (r *Router) Catalog() *Catalog { return r.catalog }

// CheckOpen validates local router state. It performs no SQL; a transaction's
// own bucket guard decides whether its particular primary can serve work.
func (r *Router) CheckOpen(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.closed.Load() {
		return ErrRouteUnavailable
	}
	return nil
}

func (r *Router) Close() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}
	for _, shard := range r.shards {
		shard.pool.Close()
	}
}

func (r *Router) acquire(ctx context.Context, target *shard) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Per-shard admission happens first. One stalled primary cannot occupy the
	// entire service-wide budget while every request waits for the same pool.
	select {
	case target.active <- struct{}{}:
	default:
		return nil, ErrBusy
	}
	acquired := false
	defer func() {
		if !acquired {
			<-target.active
		}
	}()
	select {
	case r.active <- struct{}{}:
		acquired = true
		return func() { <-r.active; <-target.active }, nil
	default:
	}
	select {
	case r.pending <- struct{}{}:
	default:
		return nil, ErrBusy
	}
	defer func() { <-r.pending }()
	timer := time.NewTimer(r.wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, ErrBusy
	case r.active <- struct{}{}:
		acquired = true
		return func() { <-r.active; <-target.active }, nil
	}
}

// WithOwner routes from the canonical UUID, never from a resource's unverified
// ID. SQL must still check its owner/resource pair and the current access rules.
func (r *Router) WithOwner(ctx context.Context, owner string, fn func(context.Context, pgx.Tx, Route) error) error {
	route, err := r.catalog.Owner(owner)
	if err != nil {
		return err
	}
	return r.withRoute(ctx, route, fn)
}

// WithShard is restricted to public reference data and technical scheduling.
// Owner-scoped effects and private reads must always use WithOwner instead.
func (r *Router) WithShard(ctx context.Context, id string, fn func(context.Context, pgx.Tx) error) error {
	if r.shards[id] == nil || fn == nil {
		return ErrRouteUnavailable
	}
	return r.withRoute(ctx, Route{Bucket: -1, ShardID: id}, func(ctx context.Context, tx pgx.Tx, _ Route) error { return fn(ctx, tx) })
}

// WithBucket is for verified session hints, login indices and assigned workers.
// The caller authenticates the hint before it reaches this routing primitive.
func (r *Router) WithBucket(ctx context.Context, bucket int, fn func(context.Context, pgx.Tx, Route) error) error {
	route, err := r.catalog.Bucket(bucket)
	if err != nil {
		return err
	}
	return r.withRoute(ctx, route, fn)
}

func (r *Router) withRoute(ctx context.Context, route Route, fn func(context.Context, pgx.Tx, Route) error) (err error) {
	started := time.Now()
	committed := false
	defer func() {
		observed := err
		if observed == nil && !committed {
			// A panic still runs deferred rollback. It must not count as a
			// successful transaction merely because no error was returned.
			observed = errors.New("transaction did not commit")
		}
		r.metrics.observe(route.ShardID, started, observed)
	}()
	if fn == nil || r.closed.Load() {
		return ErrRouteUnavailable
	}
	target := r.shards[route.ShardID]
	release, err := r.acquire(ctx, target)
	if err != nil {
		return err
	}
	defer release()
	tx, err := target.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err = tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),set_config('app.correlation_id',$2,true)`, r.catalog.epoch, correlation.From(ctx)); err != nil {
		return err
	}
	if route.Bucket < 0 {
		_, err = tx.Exec(ctx, `SELECT runtime.require_shard($1,$2,$3)`, r.catalog.service, route.ShardID, r.catalog.epoch)
	} else {
		_, err = tx.Exec(ctx, `SELECT runtime.require_bucket($1,$2,$3,$4,$5)`, route.Bucket, r.catalog.service, route.ShardID, route.Generation, r.catalog.epoch)
	}
	if err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "55000" {
			return ErrRouteUnavailable
		}
		return err
	}
	if err = fn(ctx, tx, route); err != nil {
		return err
	}
	// Never replay a transaction after an uncertain COMMIT. The service owner
	// resolves the original idempotency key before attempting that command again.
	err = tx.Commit(ctx)
	committed = err == nil
	return err
}
