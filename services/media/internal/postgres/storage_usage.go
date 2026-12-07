package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (s *Store) UsageSnapshot(ctx context.Context, status identity.AccountStatus) (wire.Snapshot, error) {
	var out wire.Snapshot
	if !upload.Active(status, status.ID) {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		u := &out.Usage
		return tx.QueryRow(ctx, `SELECT q.limit_bytes,q.committed_bytes,q.reserved_bytes,q.usage_revision,
            coalesce(sum(b.accounted_bytes) FILTER(WHERE b.purpose='ORIGINAL' AND b.state<>'DELETED'),0),
            coalesce(sum(b.accounted_bytes) FILTER(WHERE b.purpose='VARIANT' AND b.state<>'DELETED'),0),
            coalesce(sum(b.accounted_bytes) FILTER(WHERE b.state IN ('RETIRED','DELETE_CLAIMED')),0),
            (SELECT coalesce(sum(w.reserved_bytes),0) FROM app.archive_workflows w WHERE w.owner_id=q.owner_id AND NOT w.released)
            FROM app.storage_accounts q LEFT JOIN app.blob_objects b ON b.owner_id=q.owner_id
            WHERE q.owner_id=$1 GROUP BY q.owner_id`, status.ID).Scan(&u.LimitBytes, &u.CommittedBytes, &u.ReservedBytes, &out.Revision,
			&u.OriginalBytes, &u.DerivativeBytes, &u.PendingCleanupBytes, &u.TemporaryArchiveBytes)
	})
	return out, err
}

// A zero-length last batch seals the snapshot after the final remote page. No
// distributed SQL transaction is held while waiting for Memories.
func (s *Store) UsageForMemories(
	ctx context.Context,
	status identity.AccountStatus,
	revision int64,
	ids []string,
) (int64, error) {
	var total int64
	if !upload.Active(status, status.ID) || revision < 1 || len(ids) > wire.TrashPageSize {
		return 0, fault.New("invalid_request")
	}
	for _, id := range ids {
		if !upload.ValidID(id) {
			return 0, fault.New("invalid_request")
		}
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		var current int64
		if err := tx.QueryRow(ctx, `SELECT usage_revision FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
			Scan(&current); err != nil {
			return err
		}
		if current != revision {
			return fault.New("version_conflict")
		}
		if len(ids) == 0 {
			return nil
		}
		// Match baseline: existing original and published/historical variant
		// references count once, without counting unreferenced failed outputs.
		return tx.QueryRow(ctx, `SELECT coalesce(sum(b.accounted_bytes),0) FROM app.blob_objects b
            WHERE b.owner_id=$1 AND b.accounted_bytes>0 AND (
                EXISTS(SELECT 1 FROM app.physical_assets a WHERE a.owner_id=$1 AND a.memory_id=ANY($2::uuid[]) AND a.original_blob_id=b.id)
                OR EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.physical_assets a ON a.id=v.asset_id
                    WHERE v.blob_id=b.id AND a.owner_id=$1 AND a.memory_id=ANY($2::uuid[])))`, status.ID, ids).Scan(&total)
	})
	return total, err
}
