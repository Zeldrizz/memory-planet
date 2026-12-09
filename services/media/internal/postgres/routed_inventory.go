package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// Physical object inventory has its own technical scan cursor. Metadata pages
// use the control primary; each deletion claim uses the explicit object owner.
type RoutedInventory struct {
	*RoutedRepository
	scanner *shards.QueueScanner
}

func NewRoutedInventory(router *shards.Router) (*RoutedInventory, error) {
	repository, err := NewRoutedRepository(router)
	if err != nil {
		return nil, err
	}
	scanner, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &RoutedInventory{RoutedRepository: repository, scanner: scanner}, nil
}

func (r *RoutedInventory) RetiredCandidates(ctx context.Context) ([]storage.RetiredObject, error) {
	var objects []storage.RetiredObject
	_, err := r.scanner.Scan(ctx, func(ctx context.Context, w shards.BucketWindow) (bool, error) {
		err := r.router.WithShard(ctx, w.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `SELECT head.owner_id::text,head.id::text,head.object_key
                FROM runtime.current_buckets('media',$1,$2,$3,$4) active CROSS JOIN LATERAL(
                    SELECT b.owner_id,b.id,b.object_key,b.inventory_due_at FROM app.blob_objects b
                    WHERE runtime.owner_bucket(b.owner_id)=active.bucket
                        AND b.state IN ('RETIRED','DELETE_CLAIMED','DELETED') AND b.recovery_epoch=$2
                        AND b.inventory_due_at<=statement_timestamp()
                    ORDER BY b.inventory_due_at,b.id LIMIT 32
                )head ORDER BY head.inventory_due_at,head.id LIMIT 32`, w.ShardID, r.router.Catalog().Epoch(), w.Buckets, w.Generations)
			if err != nil {
				return err
			}
			objects, err = scanRetiredObjects(rows)
			return err
		})
		return err == nil && len(objects) > 0, err
	})
	if err != nil {
		return nil, routedError(err)
	}
	return objects, nil
}

func (r *RoutedRepository) ClaimRetired(ctx context.Context, object storage.RetiredObject) (*storage.DeleteClaim, error) {
	if !object.Valid() {
		return nil, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, object.OwnerID, func(ctx context.Context, store *Store) (*storage.DeleteClaim, error) {
		return store.ClaimRetired(ctx, object)
	})
}

func (r *RoutedRepository) RetiredKey(ctx context.Context, key string) (*storage.DeleteClaim, error) {
	owner, known := storage.ListedObjectOwner(key)
	if !known {
		return nil, nil
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (*storage.DeleteClaim, error) {
		return store.retiredKeyFor(ctx, owner, key)
	})
}

var _ storage.InventoryRepository = (*RoutedInventory)(nil)
