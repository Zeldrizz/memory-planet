package shards

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/platform/correlation"
)

func (r *Router) insertGate(ctx context.Context, conn *pgx.Conn, p Participant, state string) error {
	_, err := conn.Exec(ctx, `INSERT INTO runtime.prepared_gates(command_id,recovery_epoch,shard_id,binding_hash,state)
        VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, p.command, r.catalog.epoch, p.shard, p.binding[:], state)
	return err
}

func (r *Router) gateState(ctx context.Context, conn *pgx.Conn, p Participant, lock bool) (PreparedState, error) {
	statement := `SELECT binding_hash,shard_id,state FROM runtime.prepared_gates
        WHERE recovery_epoch=$1 AND command_id=$2`
	if lock {
		statement += " FOR UPDATE NOWAIT"
	}
	var binding []byte
	var shard, state string
	err := conn.QueryRow(ctx, statement, r.catalog.epoch, p.command).Scan(&binding, &shard, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return PreparedAbsent, nil
	}
	var databaseError *pgconn.PgError
	if errors.As(err, &databaseError) && databaseError.Code == "55P03" {
		return "", ErrBusy
	}
	if err != nil {
		return "", err
	}
	if len(binding) != len(p.binding) || [32]byte(binding) != p.binding || shard != p.shard {
		return "", ErrPreparedConflict
	}
	if state == "ABORTED" {
		return PreparedAborted, nil
	}
	if state != "OPEN" {
		return "", ErrPreparedConflict
	}
	return PreparedAbsent, nil
}

// A successful fence is stronger than an empty pg_prepared_xacts result: every
// future Prepare must lock and inspect this same immutable command binding.
// NOWAIT also avoids waiting on a participant that became prepared after the
// resolver's inspection. The coordinator retries this known ABORT; it must not
// acknowledge completion when admission or this row lock is busy.
func (r *Router) abortGate(ctx context.Context, conn *pgx.Conn, p Participant) (PreparedState, error) {
	if err := r.insertGate(ctx, conn, p, "ABORTED"); err != nil {
		return "", err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	state, err := r.gateState(ctx, conn, p, true)
	if err != nil {
		return "", err
	}
	if receipt, err := r.committedReceipt(ctx, conn, p); err != nil {
		return "", err
	} else if receipt == PreparedCommitted {
		return "", ErrPreparedConflict
	}
	if state != PreparedAborted {
		if _, err := tx.Exec(ctx, `UPDATE runtime.prepared_gates SET state='ABORTED'
            WHERE recovery_epoch=$1 AND command_id=$2 AND state='OPEN'`, r.catalog.epoch, p.command); err != nil {
			return "", err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return PreparedAborted, nil
}

// Gate creation is ordinary owner-scoped work, so it must finish before a
// bucket or regional freeze. Resolution alone uses the weaker identity guard.
func (r *Router) openGate(ctx context.Context, conn *pgx.Conn, p Participant) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if err := r.guardParticipant(ctx, tx, p); err != nil {
		return err
	}
	if err := r.insertGate(ctx, conn, p, "OPEN"); err != nil {
		return err
	}
	if state, err := r.gateState(ctx, conn, p, true); err != nil {
		return err
	} else if state == PreparedAborted {
		return ErrPreparedAborted
	}
	return tx.Commit(ctx)
}

func (r *Router) guardParticipant(ctx context.Context, tx pgx.Tx, p Participant) error {
	if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true),set_config('app.correlation_id',$2,true)`, r.catalog.epoch, correlation.From(ctx)); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `SELECT runtime.require_buckets($1,$2,$3,$4,$5)`, p.buckets, r.catalog.service, p.shard, p.generation, r.catalog.epoch)
	return routeError(err)
}
