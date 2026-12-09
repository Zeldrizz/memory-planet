package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (r *RoutedRepository) ClaimArchiveCapacity(ctx context.Context) (*archiveio.CapacityBatch, error) {
	var out *archiveio.CapacityBatch
	err := r.withControl(ctx, func(ctx context.Context, store *Store) error {
		return store.InTx(ctx, func(tx pgx.Tx) error {
			var after *string
			var busy bool
			err := tx.QueryRow(ctx, `SELECT cursor_id::text,lease_token IS NOT NULL AND lease_until>now()
                FROM app.archive_capacity_reconciliation WHERE singleton FOR UPDATE`).Scan(&after, &busy)
			if err != nil || busy {
				return err
			}
			items, err := pendingArchivePermits(ctx, tx, after, store.Epoch)
			if err != nil {
				return err
			}
			if len(items) == 0 && after != nil {
				items, err = pendingArchivePermits(ctx, tx, nil, store.Epoch)
				if err != nil {
					return err
				}
			}
			if len(items) == 0 {
				_, err = tx.Exec(ctx, `UPDATE app.archive_capacity_reconciliation SET cursor_id=NULL,
                    lease_token=NULL,lease_until=NULL,leased_through=NULL WHERE singleton`)
				return err
			}
			token := uuid.NewString()
			_, err = tx.Exec(ctx, `UPDATE app.archive_capacity_reconciliation SET lease_token=$1,
                lease_until=now()+interval '60 seconds',leased_through=$2 WHERE singleton`, token, items[len(items)-1].ID)
			if err == nil {
				out = &archiveio.CapacityBatch{Token: token, Workflows: items}
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func pendingArchivePermits(ctx context.Context, tx pgx.Tx, after *string, epoch string) ([]wire.Workflow, error) {
	rows, err := tx.Query(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text
        FROM app.archive_global_reservations WHERE state<>'RELEASED' AND ($1::uuid IS NULL OR id>$1)
        ORDER BY id LIMIT 8`, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []wire.Workflow{}
	for rows.Next() {
		var w wire.Workflow
		if err := rows.Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch); err != nil {
			return nil, err
		}
		if err := archiveio.Validate(w, epoch); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (r *RoutedRepository) AdvanceArchiveCapacity(ctx context.Context, token string) error {
	if !upload.ValidID(token) {
		return fault.New("invalid_request")
	}
	return r.withControl(ctx, func(ctx context.Context, store *Store) error {
		return store.InTx(ctx, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx, `UPDATE app.archive_capacity_reconciliation SET cursor_id=leased_through,
                lease_token=NULL,lease_until=NULL,leased_through=NULL
                WHERE singleton AND lease_token=$1 AND lease_until>now()`, token)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fault.New("state_conflict")
			}
			return nil
		})
	})
}

var _ archiveio.CapacityRepository = (*RoutedRepository)(nil)
