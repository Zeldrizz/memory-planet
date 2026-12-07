package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func (s *Store) ClaimInventory(ctx context.Context, kind string) (*storage.InventoryPage, error) {
	if kind != "OBJECTS" && kind != "MULTIPARTS" {
		return nil, fault.New("invalid_request")
	}
	out := storage.InventoryPage{Kind: kind, Epoch: s.Epoch, Lease: uuid.NewString()}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.inventory_cursors(kind,recovery_epoch) VALUES($1,$2) ON CONFLICT(kind) DO NOTHING`,
			kind,
			s.Epoch,
		); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `UPDATE app.inventory_cursors SET lease_token=$2,lease_until=clock_timestamp()+interval '90 seconds'
            WHERE kind=$1 AND recovery_epoch=$3 AND available_at<=clock_timestamp()
            AND (lease_until IS NULL OR lease_until<clock_timestamp()) RETURNING cursor`, kind, out.Lease, s.Epoch).
			Scan(&out.Cursor)
	})
	if fault.Code(err) == "resource_not_found" {
		return nil, nil
	}
	return &out, err
}
func (s *Store) AdvanceInventory(ctx context.Context, page storage.InventoryPage, next string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if page.Epoch != s.Epoch {
			return fault.New("state_conflict")
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.inventory_cursors SET cursor=$4,lease_token=NULL,lease_until=NULL,updated_at=now(),
            available_at=clock_timestamp()+CASE WHEN $4='' THEN interval '5 minutes' ELSE interval '0 seconds' END
            WHERE kind=$1 AND lease_token=$2 AND recovery_epoch=$3 AND lease_until>clock_timestamp()`,
			page.Kind,
			page.Lease,
			page.Epoch,
			next,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return nil
	})
}
func (s *Store) RetiredKey(ctx context.Context, key string) (*storage.DeleteClaim, error) {
	var id, owner string
	err := s.Pool.QueryRow(ctx, `SELECT id::text,owner_id::text FROM app.blob_objects WHERE object_key=$1
        AND state IN ('RETIRED','DELETE_CLAIMED','DELETED') AND recovery_epoch=$2`, key, s.Epoch).Scan(&id, &owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, Translate(err)
	}
	claim, err := s.ClaimBlobDelete(ctx, owner, id)
	// Pins or admitted writes retain the object until a later pass. A failed
	// dependency never grants deletion; only an exact persisted claim does.
	if fault.Code(err) == "state_conflict" {
		return nil, nil
	}
	return &claim, err
}
