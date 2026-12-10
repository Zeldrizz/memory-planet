package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) ReadReadyAsset(ctx context.Context, id string, in wire.ReadyRequest, status identity.AccountStatus) (wire.ReadyAsset, error) {
	var out wire.ReadyAsset
	if status.ID != in.OwnerID || status.State != "ACTIVE" || !status.Provisioned || status.Blocked || in.RecoveryEpoch != s.Epoch {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		result, err := (&Store{Pool: tx, Epoch: s.Epoch}).PhysicalResult(ctx, in.OwnerID, id)
		if err != nil {
			return err
		}
		f := result.Fence
		if f.AssetID != id || f.MemoryID != in.MemoryID || f.AssetGeneration != in.Generation || f.RecoveryEpoch != in.RecoveryEpoch || f.OwnerGeneration != status.Generation {
			return fault.New("state_conflict")
		}
		if result.State != "READY" {
			return fault.New("state_conflict")
		}
		out = wire.ReadyAsset{AssetID: id, Generation: f.AssetGeneration, Revision: result.Revision, Descriptor: wire.ReadyDescriptor{Descriptor: result.Descriptor}}
		return tx.QueryRow(ctx, `SELECT filename,kind FROM app.physical_assets
            WHERE id=$1 AND owner_id=$2`, id, in.OwnerID).Scan(&out.Descriptor.DisplayName, &out.Descriptor.Kind)
	})
	return out, err
}

func (r *RoutedRepository) ReadReadyAsset(ctx context.Context, id string, in wire.ReadyRequest, status identity.AccountStatus) (wire.ReadyAsset, error) {
	// The 13k SQL budget includes routing, acquisition and the whole snapshot.
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	return ownedResult(ctx, r, in.OwnerID, func(ctx context.Context, s *Store) (wire.ReadyAsset, error) {
		return s.ReadReadyAsset(ctx, id, in, status)
	})
}
