package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func scanRetiredObjects(rows pgx.Rows) ([]storage.RetiredObject, error) {
	defer rows.Close()
	objects := []storage.RetiredObject{}
	for rows.Next() {
		var object storage.RetiredObject
		if err := rows.Scan(&object.OwnerID, &object.BlobID, &object.Key); err != nil {
			return nil, err
		}
		objects = append(objects, object)
	}
	return objects, rows.Err()
}

func (s *Store) RetiredCandidates(ctx context.Context) ([]storage.RetiredObject, error) {
	var objects []storage.RetiredObject
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT owner_id::text,id::text,object_key FROM app.blob_objects
            WHERE state IN ('RETIRED','DELETE_CLAIMED','DELETED') AND recovery_epoch=$1
                AND inventory_due_at<=statement_timestamp()
            ORDER BY inventory_due_at,id LIMIT 32`, s.Epoch)
		if err != nil {
			return err
		}
		objects, err = scanRetiredObjects(rows)
		return err
	})
	if err != nil {
		return nil, err
	}
	return objects, nil
}

func (s *Store) ClaimRetired(ctx context.Context, object storage.RetiredObject) (*storage.DeleteClaim, error) {
	if !object.Valid() {
		return nil, fault.New("invalid_request")
	}
	return s.claimRetiredObject(ctx, object, true)
}

// Schedule before external I/O so a blocked object or failed S3 request cannot
// monopolize the next batch. A lost COMMIT grants no returned physical claim.
func (s *Store) claimRetiredObject(ctx context.Context, object storage.RetiredObject, scheduled bool) (*storage.DeleteClaim, error) {
	var out *storage.DeleteClaim
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var owner string
		err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, object.OwnerID).Scan(&owner)
		if err != nil {
			return err
		}
		var due bool
		err = tx.QueryRow(ctx, `SELECT inventory_due_at<=clock_timestamp() FROM app.blob_objects
            WHERE id=$1 AND owner_id=$2 AND object_key=$3 AND recovery_epoch=$4
                AND state IN ('RETIRED','DELETE_CLAIMED','DELETED') FOR UPDATE`, object.BlobID, owner, object.Key, s.Epoch).Scan(&due)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if scheduled && !due {
			return nil
		}
		local := *s
		local.Pool = tx
		claim, err := local.ClaimBlobDelete(ctx, owner, object.BlobID)
		if err != nil && fault.Code(err) != "state_conflict" {
			return err
		}
		if scheduled {
			// Same cadence as the complete S3 inventory. This is not a lease,
			// a tombstone expiry, or an acknowledgement of physical deletion.
			if _, updateErr := tx.Exec(ctx, `UPDATE app.blob_objects SET inventory_due_at=clock_timestamp()+interval '5 minutes'
                WHERE id=$1 AND owner_id=$2 AND object_key=$3 AND recovery_epoch=$4`, object.BlobID, owner, object.Key, s.Epoch); updateErr != nil {
				return updateErr
			}
		}
		if err != nil {
			return nil
		}
		if claim.Key != object.Key {
			return fault.New("state_conflict")
		}
		out = &claim
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) retiredKeyFor(ctx context.Context, owner, key string) (*storage.DeleteClaim, error) {
	var object storage.RetiredObject
	err := s.Pool.QueryRow(ctx, `SELECT owner_id::text,id::text,object_key FROM app.blob_objects
        WHERE owner_id=$1 AND object_key=$2 AND recovery_epoch=$3
            AND state IN ('RETIRED','DELETE_CLAIMED','DELETED')`, owner, key, s.Epoch).Scan(&object.OwnerID, &object.BlobID, &object.Key)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, Translate(err)
	}
	return s.claimRetiredObject(ctx, object, false)
}
