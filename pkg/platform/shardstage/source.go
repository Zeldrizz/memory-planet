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

type frozenSource struct {
	databaseID string
	setID      string
	epoch      int64
}

// bindSource runs inside the existing per-primary staging transaction. The
// recorded origin and the imported rows become durable together, even if the
// client loses the COMMIT response. Verification can only read this binding.
func bindSource(ctx context.Context, tx pgx.Tx, source frozenSource, readOnly bool) error {
	var current frozenSource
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
