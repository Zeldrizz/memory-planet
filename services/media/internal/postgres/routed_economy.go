package postgres

import (
	"context"

	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (r *RoutedRepository) ApplyEconomyCommand(ctx context.Context, input wire.Admission, status identity.AccountStatus) (wire.Receipt, error) {
	if !upload.ValidID(input.ID) || status.ID != input.Fence.OwnerID {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, input.Fence.OwnerID, func(ctx context.Context, store *Store) (wire.Receipt, error) {
		return store.ApplyEconomyCommand(ctx, input, status)
	})
}

func (r *RoutedRepository) EconomyCommandReceipt(ctx context.Context, owner, id string) (wire.Receipt, error) {
	if !upload.ValidID(id) {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.Receipt, error) {
		return store.EconomyCommandReceipt(ctx, owner, id)
	})
}

func (r *RoutedRepository) EconomyApplication(ctx context.Context, owner, id string) (wire.Application, error) {
	if !upload.ValidID(id) {
		return wire.Application{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.Application, error) {
		return store.EconomyApplication(ctx, owner, id)
	})
}

func (r *RoutedRepository) EconomyPreview(ctx context.Context, status identity.AccountStatus, input wire.Query) (wire.Preview, error) {
	if status.ID != input.Logical.Fence.OwnerID {
		return wire.Preview{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, input.Logical.Fence.OwnerID, func(ctx context.Context, store *Store) (wire.Preview, error) {
		return store.EconomyPreview(ctx, status, input)
	})
}

var _ economy.Commands = (*RoutedRepository)(nil)
