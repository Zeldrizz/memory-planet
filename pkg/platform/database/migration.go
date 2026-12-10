package database

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// OpenMigration verifies the owned primary and its unprivileged migration login
// before any schema change. It uses the actual strict pgx configuration.
func OpenMigration(ctx context.Context, dsn, service string) (*pgx.Conn, error) {
	configuration, err := DedicatedConfig(dsn, service, "migration")
	if err != nil {
		return nil, err
	}
	config := configuration.ConnConfig
	config.ConnectTimeout = 5 * time.Second
	config.RuntimeParams["statement_timeout"] = "30000"
	config.RuntimeParams["lock_timeout"] = "5000"
	config.RuntimeParams["idle_in_transaction_session_timeout"] = "60000"
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, errors.New("migration connection unavailable")
	}
	var permitted bool
	err = conn.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
        AND (SELECT pg_get_userbyid(datdba)=$1 FROM pg_database WHERE datname=current_database())
        AND EXISTS(SELECT FROM pg_roles WHERE rolname=session_user AND NOT rolsuper
          AND NOT rolcreatedb AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls
          AND pg_has_role(session_user,$1,'MEMBER'))`, "mp_"+service+"_owner").Scan(&permitted)
	if err != nil || !permitted {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
		return nil, errors.New("migration requires its dedicated unprivileged login on the owned primary")
	}
	return conn, nil
}
