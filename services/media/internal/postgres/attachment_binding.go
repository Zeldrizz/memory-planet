package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/events"
	"memoryplanet/media/internal/binding"
	"memoryplanet/platform/events"
)

// AttachmentBoundEvent executes inside RoutedInbox's owner transaction. It
// confirms the existing immutable physical mapping, never grants access or
// changes lifecycle/manifest/quota state. Inbox and receipt commit together.
func (r *RoutedRepository) AttachmentBoundEvent(ctx context.Context, tx pgx.Tx, e wire.Envelope) error {
	data, err := binding.FromEvent(e)
	if err != nil {
		return err
	}
	if e.RecoveryEpoch != r.router.Catalog().Epoch() {
		return events.ErrUnsupportedEvent
	}

	var tombstoned bool
	var ownerGeneration int64
	if err = tx.QueryRow(ctx, `SELECT tombstoned,generation FROM app.storage_accounts
        WHERE owner_id=$1 FOR UPDATE`, e.OwnerID).Scan(&tombstoned, &ownerGeneration); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return events.ErrRevisionGap
		}
		return err
	}
	var memory, epoch, state string
	var generation, assetOwnerGeneration int64
	err = tx.QueryRow(ctx, `SELECT memory_id::text,recovery_epoch::text,state,generation,owner_generation
        FROM app.physical_assets WHERE id=$1 AND owner_id=$2 FOR UPDATE`, data.AssetID, e.OwnerID).
		Scan(&memory, &epoch, &state, &generation, &assetOwnerGeneration)
	if errors.Is(err, pgx.ErrNoRows) {
		return events.ErrRevisionGap
	}
	if err != nil {
		return err
	}
	if tombstoned || assetOwnerGeneration != ownerGeneration || generation > e.Generation ||
		state == "PURGING" || state == "PURGED" || state == "CANCELLED" {
		return nil // A delayed confirmation cannot revive an obsolete lineage.
	}
	if memory != data.MemoryID || epoch != e.RecoveryEpoch || generation < e.Generation {
		return events.ErrRevisionGap
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.binding_receipts
        (asset_id,memory_id,owner_id,generation,logical_revision,last_event_id,recovery_epoch)
        VALUES($1,$2,$3,$4,$5,$6,$7)
        ON CONFLICT(asset_id) DO UPDATE SET
            generation=excluded.generation,logical_revision=excluded.logical_revision,
            last_event_id=excluded.last_event_id,recovery_epoch=excluded.recovery_epoch,updated_at=clock_timestamp()
        WHERE binding_receipts.owner_id=excluded.owner_id AND binding_receipts.memory_id=excluded.memory_id
            AND (binding_receipts.recovery_epoch<>excluded.recovery_epoch
                OR (binding_receipts.generation,binding_receipts.logical_revision)<(excluded.generation,excluded.logical_revision))`,
		data.AssetID, data.MemoryID, e.OwnerID, e.Generation, e.AggregateVersion, e.ID, e.RecoveryEpoch)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 0 {
		return nil
	}
	// Zero changes are valid only for the same or a newer immutable binding.
	var same bool
	err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND memory_id=$3 AND recovery_epoch=$4
        AND (generation,logical_revision)>=($5,$6) FROM app.binding_receipts WHERE asset_id=$1`,
		data.AssetID, e.OwnerID, data.MemoryID, e.RecoveryEpoch, e.Generation, e.AggregateVersion).Scan(&same)
	if err != nil {
		return err
	}
	if !same {
		return events.ErrRevisionGap
	}
	return nil
}
