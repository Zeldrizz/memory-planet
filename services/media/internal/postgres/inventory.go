package postgres

import (
	"context"
	"encoding/json"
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
	var manifest []byte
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
            AND (lease_until IS NULL OR lease_until<clock_timestamp()) RETURNING cursor,pending_page,next_cursor,page_position`, kind, out.Lease, s.Epoch).
			Scan(&out.Cursor, &manifest, &out.Next, &out.Position)
	})
	if fault.Code(err) == "resource_not_found" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if manifest != nil {
		out.Loaded = true
		if json.Unmarshal(manifest, &out.Items) != nil ||
			!out.ValidContents(out.Items, out.Next) || out.Position < 0 || out.Position > len(out.Items) {
			return nil, fault.New("state_conflict")
		}
	}
	return &out, nil
}

// A failed or uncertain COMMIT leaves the caller without permission to act on
// its unconfirmed manifest. A later lease reads the actual persisted position.
func (s *Store) StoreInventoryPage(ctx context.Context, page storage.InventoryPage, items []storage.InventoryItem, next string) error {
	if !page.ValidClaim(s.Epoch) || !page.ValidContents(items, next) {
		return fault.New("invalid_request")
	}
	if items == nil {
		items = []storage.InventoryItem{}
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE app.inventory_cursors
            SET pending_page=$4,next_cursor=$5,page_position=0,updated_at=now()
            WHERE kind=$1 AND lease_token=$2 AND recovery_epoch=$3
                AND lease_until>clock_timestamp() AND cursor=$6 AND pending_page IS NULL`,
			page.Kind, page.Lease, s.Epoch, raw, next, page.Cursor)
		return inventoryChanged(tag.RowsAffected(), err)
	})
}

func (s *Store) AdvanceInventoryItem(ctx context.Context, page storage.InventoryPage) error {
	if !page.ValidClaim(s.Epoch) || page.Position < 0 {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE app.inventory_cursors
            SET page_position=page_position+1,updated_at=now()
            WHERE kind=$1 AND lease_token=$2 AND recovery_epoch=$3
                AND lease_until>clock_timestamp() AND cursor=$4 AND page_position=$5
                AND pending_page IS NOT NULL AND page_position<jsonb_array_length(pending_page)`,
			page.Kind, page.Lease, s.Epoch, page.Cursor, page.Position)
		return inventoryChanged(tag.RowsAffected(), err)
	})
}

func (s *Store) AdvanceInventory(ctx context.Context, page storage.InventoryPage, next string) error {
	if !page.ValidClaim(s.Epoch) {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE app.inventory_cursors
            SET cursor=$4,pending_page=NULL,next_cursor='',page_position=0,
                lease_token=NULL,lease_until=NULL,updated_at=now(),
                available_at=clock_timestamp()+CASE WHEN $4='' THEN interval '5 minutes' ELSE interval '0 seconds' END
            WHERE kind=$1 AND lease_token=$2 AND recovery_epoch=$3 AND cursor=$5
                AND lease_until>clock_timestamp() AND pending_page IS NOT NULL
                AND page_position=jsonb_array_length(pending_page) AND next_cursor=$4`,
			page.Kind, page.Lease, s.Epoch, next, page.Cursor)
		return inventoryChanged(tag.RowsAffected(), err)
	})
}

func inventoryChanged(rows int64, err error) error {
	if err != nil {
		return err
	}
	if rows != 1 {
		return fault.New("state_conflict")
	}
	return nil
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
	if err != nil {
		return nil, err
	}
	if claim.Key != key {
		return nil, fault.New("state_conflict")
	}
	return &claim, nil
}
