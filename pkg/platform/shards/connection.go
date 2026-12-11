package shards

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/database"
)

// runtimeConnectionConfiguration never retries authentication using a weaker
// method. The catalogue explicitly selects a TLS-terminating transaction pooler;
// direct and migration connections retain mandatory channel binding.
func runtimeConnectionConfiguration(dsn, service string, mode ConnectionMode) (*pgxpool.Config, error) {
	configuration, err := database.DedicatedConfig(dsn, service, "runtime")
	if err != nil {
		return nil, err
	}
	switch mode {
	case "", DirectConnection:
		return configuration, nil
	case TransactionPool:
		configuration.ConnConfig.ChannelBinding = "prefer"
		// Cache only server type descriptions, not prepared statement names.
		// ExecParams sends SQL and parameter OIDs together on every execution;
		// another frontend can overwrite the backend's unnamed statement.
		// Inferring types from Go values (Exec) would encode JSON []byte as
		// bytea text. DescribeExec instead reuses an unnamed server statement
		// across round trips and is not safe with transaction poolers.
		configuration.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
		configuration.ConnConfig.StatementCacheCapacity = 0
		configuration.ConnConfig.DescriptionCacheCapacity = 512
		delete(configuration.ConnConfig.RuntimeParams, "statement_timeout")
		delete(configuration.ConnConfig.RuntimeParams, "idle_in_transaction_session_timeout")
		return configuration, nil
	default:
		return nil, errors.New("unsupported shard runtime connection mode")
	}
}

// Transaction-local settings follow the backend selected by a transaction
// pooler and cannot leak its correlation, epoch or timeouts to the next client.
func (r *Router) configureTransaction(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),
        set_config('app.correlation_id',$2,true),set_config('statement_timeout','5000',true),
        set_config('idle_in_transaction_session_timeout','10000',true)`, r.catalog.epoch, correlation.From(ctx))
	return err
}
