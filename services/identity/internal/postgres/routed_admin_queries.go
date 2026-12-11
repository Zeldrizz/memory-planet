package postgres

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/platform/fault"
)

// Administrative listings explicitly traverse the whole directory. At most
// four primaries are read concurrently and each returns at most 51 records.
// No partial page escapes if a route or root commit fails.
func adminPartitions[T any](ctx context.Context, s *RoutedRepository,
	read func(context.Context, *Store, []int32) ([]T, error), compare func(T, T) int) ([]T, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	endpoints := s.router.Catalog().Endpoints()
	out := []T{}
	var merge sync.Mutex
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, endpoint := range endpoints {
		if readCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			var page []T
			err := s.router.WithPartitionRead(readCtx, endpoint.ID, func(ctx context.Context, tx pgx.Tx, buckets []int32) error {
				var err error
				page, err = read(ctx, &Store{Pool: tx, Epoch: s.RecoveryEpoch()}, buckets)
				if len(page) > administration.PageLimit+1 {
					return fault.New("dependency_unavailable")
				}
				return err
			})
			if err != nil {
				return routingError(err)
			}
			merge.Lock()
			out = append(out, page...)
			slices.SortFunc(out, compare)
			if len(out) > administration.PageLimit+1 {
				out = out[:administration.PageLimit+1]
			}
			merge.Unlock()
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, routingError(err)
	}

	return out, nil
}

func (s *RoutedRepository) AdminAccounts(ctx context.Context, q administration.AccountQuery) ([]wire.Account, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	return adminPartitions(ctx, s, func(ctx context.Context, store *Store, buckets []int32) ([]wire.Account, error) {
		return store.adminAccounts(ctx, q, buckets)
	}, func(a, b wire.Account) int { return cmp.Compare(a.ID, b.ID) })
}

func (s *RoutedRepository) AdminAudit(ctx context.Context, q administration.AuditQuery) ([]administration.Audit, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	return adminPartitions(ctx, s, func(ctx context.Context, store *Store, buckets []int32) ([]administration.Audit, error) {
		return store.adminAudit(ctx, q, buckets)
	}, func(a, b administration.Audit) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(b.ID, a.ID)
	})
}
