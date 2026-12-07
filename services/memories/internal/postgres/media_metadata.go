package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

// Recheck the logical snapshot under the same locks as deletion/reprocessing.
// The physical metadata was fetched outside SQL and cannot bypass publication.
func (s *Store) ApplyMediaMetadata(ctx context.Context, c memory.Command, id string, version int64,
	source wire.LogicalStatus, patch memory.Patch, keys securetoken.Keyring) (memory.Mutation, error) {
	var out memory.Mutation
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if source.Fence.OwnerID != c.Actor || source.Fence.MemoryID != id {
			return fault.New("resource_not_found")
		}
		if _, err := tx.Exec(ctx, `SELECT id FROM app.subjects WHERE id=$1 FOR UPDATE`, c.Actor); err != nil {
			return err
		}
		current, err := s.slotForCommand(ctx, tx, c.Actor, source.Fence.AssetID)
		if err != nil {
			return err
		}
		if current.Fence != source.Fence || current.Version != source.Version || current.State != "READY" {
			return fault.New("state_conflict")
		}
		out, err = s.PatchMemory(ctx, c, id, version, patch, keys)
		return err
	})
	return out, err
}
