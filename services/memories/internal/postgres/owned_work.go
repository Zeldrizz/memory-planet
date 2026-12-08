package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func (r *RoutedReads) ownedSQL(ctx context.Context, owner string, fn func(context.Context, *Store, pgx.Tx) error) error {
	if !canonicalID(owner) {
		return fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return (&Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}).InTx(ctx, func(tx pgx.Tx) error {
			return fn(ctx, &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}, tx)
		})
	}))
}

// Fresh authority is obtained before the owner transaction. Inactive facts
// still let lifecycle checks cancel obsolete work or refuse original retirement.
func freshOwnerStatus(ctx context.Context, directory access.Directory, owner string) (identity.AccountStatus, error) {
	if !canonicalID(owner) {
		return identity.AccountStatus{}, fault.New("invalid_request")
	}
	batch, err := directory.Statuses(ctx, []string{owner})
	if err != nil {
		return identity.AccountStatus{}, routedError(err)
	}
	if len(batch.Items) != 1 {
		return identity.AccountStatus{}, fault.New("dependency_unavailable")
	}
	status := batch.Items[0]
	if err := validateOwnerFact(owner, status); err != nil {
		return identity.AccountStatus{}, err
	}
	return status, nil
}

func validateOwnerFact(owner string, status identity.AccountStatus) error {
	if !canonicalID(owner) {
		return fault.New("invalid_request")
	}
	if status.ID != owner || status.Generation < 1 || status.Version < 1 || status.AuthVersion < 1 {
		return fault.New("dependency_unavailable")
	}
	switch status.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
		return nil
	default:
		return fault.New("dependency_unavailable")
	}
}
