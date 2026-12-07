// Package database provides connection and transaction mechanics, not domain SQL.
package database

import (
	"context"
	"errors"
	"os"
	"strconv"
	"time"

	"memoryplanet/platform/correlation"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Open(ctx context.Context, dsn, service string, maxConnections int32) (*pgxpool.Pool, error) {
	if value := os.Getenv("MP_DB_MAX_CONNS"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 32)
		if err != nil || parsed < 1 || parsed > 200 {
			return nil, errors.New("invalid MP_DB_MAX_CONNS")
		}
		maxConnections = int32(parsed)
	}
	if service == "" || maxConnections < 1 || maxConnections > 200 {
		return nil, errors.New("invalid database pool limits or service")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	cfg.MaxConns = maxConnections
	cfg.MinConns = 0
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnLifetimeJitter = 5 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.ConnConfig.ConnectTimeout = 3 * time.Second
	cfg.ConnConfig.RuntimeParams["application_name"] = "memoryplanet/" + service
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "5000"
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "10000"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("create database pool")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("database unavailable")
	}
	return pool, nil
}

// Beginner permits a request transaction to provide a nested savepoint while
// retaining the same commit/rollback mechanics as a pooled transaction.
type Beginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

func InTx(ctx context.Context, pool Beginner, fn func(pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if id := correlation.From(ctx); id != "" {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.correlation_id',$1,true)", id); err != nil {
			return err
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
