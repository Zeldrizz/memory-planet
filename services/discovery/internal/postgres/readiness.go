package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/fault"
)

func (s *Store) Ready(ctx context.Context) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var present bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM geodata.catalog_version WHERE city_count>0)`).
			Scan(&present); err != nil {
			return err
		}
		if !present {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
}
