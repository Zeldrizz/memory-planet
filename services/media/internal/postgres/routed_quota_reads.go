package postgres

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// Quotas reads only the requested owners from their authoritative primaries.
// A missing account is allowed during provisioning. An unavailable required
// primary is different: no accumulated rows may leave a failed batch.
func (r *RoutedRepository) Quotas(ctx context.Context, ids []string) ([]wire.Quota, error) {
	if len(ids) < 1 || len(ids) > 50 {
		return nil, fault.New("invalid_request")
	}
	for _, id := range ids {
		if !upload.ValidID(id) {
			return nil, fault.New("invalid_request")
		}
	}
	groups, err := r.router.Catalog().Groups(ids)
	if err != nil {
		return nil, fault.New("invalid_request")
	}
	// One deadline covers the complete bounded fanout, not each primary in
	// turn. Sequential roots avoid holding one connection while taking another.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result := make([]wire.Quota, 0, len(ids))
	for _, group := range groups {
		var page []wire.Quota
		err := r.router.WithOwners(ctx, group.Owners, func(ctx context.Context, tx pgx.Tx) error {
			var err error
			page, err = (&Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}).Quotas(ctx, group.Owners)
			return err
		})
		if err != nil {
			return nil, routedError(err)
		}
		result = append(result, page...)
	}
	slices.SortFunc(result, func(a, b wire.Quota) int {
		return cmp.Compare(a.OwnerID, b.OwnerID)
	})
	return result, nil
}

// StoragePolicy is global control data. A healthy owner primary must never
// replace an unavailable control primary with its own local policy copy.
func (r *RoutedRepository) StoragePolicy(ctx context.Context) (wire.Policy, error) {
	var result wire.Policy
	err := r.withControl(ctx, func(ctx context.Context, store *Store) error {
		var err error
		result, err = store.StoragePolicy(ctx)
		return err
	})
	if err != nil {
		return wire.Policy{}, err
	}
	return result, nil
}
