package shardstage

import (
	"context"
	_ "embed"
	"errors"

	"github.com/jackc/pgx/v5"
)

// SourceSchema is installed by services that import a frozen database.
// The application runtime role has no access to the import provenance.
//
//go:embed source.sql
var SourceSchema string

// ErrSourceCut identifies a database outside the specified freeze.
var ErrSourceCut = errors.New("source must match the frozen set and use a different epoch")

// FrozenSource identifies an unsharded database opened at a specified freeze.
type FrozenSource struct {
	databaseID string
	setID      string
	epoch      int64
}

// ReadFrozenSource checks the selected freeze within the source snapshot.
func ReadFrozenSource(ctx context.Context, tx pgx.Tx, set, epoch string) (FrozenSource, error) {
	var sharded bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('runtime.shard_identity') IS NOT NULL`).Scan(&sharded); err != nil {
		return FrozenSource{}, errors.New("cannot inspect source layout")
	}
	if sharded {
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime.shard_identity)`).Scan(&sharded); err != nil || sharded {
			return FrozenSource{}, errors.New("source must contain the complete unsharded database")
		}
	}
	binding := FrozenSource{setID: set}
	err := tx.QueryRow(ctx, `SELECT b.database_id::text, b.epoch
		FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c
		WHERE b.singleton AND c.singleton AND b.phase='FROZEN' AND b.recovery_set_id=$1
			AND c.recovery_epoch IS DISTINCT FROM $2::uuid`, set, epoch).Scan(&binding.databaseID, &binding.epoch)
	if err != nil {
		return FrozenSource{}, ErrSourceCut
	}
	return binding, nil
}

// BindTarget runs within the existing per-primary staging transaction, so the
// origin and the staged rows become durable together. In a read-only snapshot,
// it only verifies the previously recorded binding.
func (source FrozenSource) BindTarget(ctx context.Context, tx pgx.Tx, readOnly bool) error {
	var current FrozenSource
	err := tx.QueryRow(ctx, `SELECT source_database_id::text, source_set_id::text, source_barrier_epoch
        FROM runtime.legacy_stage_source WHERE singleton`).Scan(&current.databaseID, &current.setID, &current.epoch)
	switch {
	case err == nil:
		if current != source {
			return errors.New("staging target is bound to a different frozen source")
		}
		return nil
	case !errors.Is(err, pgx.ErrNoRows):
		return errors.New("cannot read target staging source")
	case readOnly:
		return errors.New("target has no recorded staging source")
	}
	_, err = tx.Exec(ctx, `INSERT INTO runtime.legacy_stage_source
        (source_database_id,source_set_id,source_barrier_epoch) VALUES ($1,$2,$3)`, source.databaseID, source.setID, source.epoch)
	if err != nil {
		return errors.New("cannot record target staging source")
	}
	return nil
}
