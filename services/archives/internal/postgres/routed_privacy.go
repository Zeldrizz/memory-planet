package postgres

import (
	"context"

	auditwire "memoryplanet/contracts/audit"
	identity "memoryplanet/contracts/identity"
)

func (r *RoutedRepository) AuditWindow(
	ctx context.Context,
	actor string,
	window auditwire.Window,
) (auditwire.Page, error) {
	return ownedResult(ctx, r, actor, func(ctx context.Context, store *Store) (auditwire.Page, error) {
		return store.AuditWindow(ctx, actor, window)
	})
}

func (r *RoutedRepository) DeleteAccount(
	ctx context.Context,
	proof identity.DeleteProof,
	status identity.AccountStatus,
) (identity.DeleteReceipt, error) {
	return ownedResult(ctx, r, proof.Command.OwnerID, func(ctx context.Context, store *Store) (identity.DeleteReceipt, error) {
		return store.DeleteAccount(ctx, proof, status)
	})
}
