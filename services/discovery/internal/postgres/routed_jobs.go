package postgres

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	wire "memoryplanet/contracts/discovery"
	envelope "memoryplanet/contracts/events"
	"memoryplanet/discovery/internal/projector"
	"memoryplanet/platform/shards"
)

// A virtual owner key places the one service-wide inventory cursor. It is not a
// user account and owns no projection rows. All actual owners use their own route.
var inventoryRouteOwner = uuid.NewSHA1(uuid.NameSpaceOID, []byte("memoryplanet:discovery:inventory")).String()

// One poll reads at most 64 indexed bucket heads on one physical primary. Across
// successive polls every configured bucket is visited, including after a fence.
// A stale or busy head cannot hide work in another bucket or another shard.
const schedulingBuckets = 64

type scanWindow struct {
	shard       string
	buckets     []int32
	generations []int64
}

type routedScheduler struct {
	windows []scanWindow
	claims  atomic.Uint64
	cleanup atomic.Uint64
}

func newRoutedScheduler(catalog *shards.Catalog) *routedScheduler {
	scheduler := &routedScheduler{}
	for _, endpoint := range catalog.Endpoints() {
		window := scanWindow{shard: endpoint.ID}
		for bucket := range shards.BucketCount {
			route, _ := catalog.Bucket(bucket)
			if route.ShardID != endpoint.ID {
				continue
			}
			window.buckets = append(window.buckets, int32(bucket))
			window.generations = append(window.generations, route.Generation)
			if len(window.buckets) == schedulingBuckets {
				scheduler.windows = append(scheduler.windows, window)
				window = scanWindow{shard: endpoint.ID}
			}
		}
		if len(window.buckets) > 0 {
			scheduler.windows = append(scheduler.windows, window)
		}
	}
	// Independent phases prevent replicas started together from choosing the
	// same bucket head on every tick. This is fairness, not a security token.
	scheduler.claims.Store(rand.Uint64N(uint64(len(scheduler.windows))))
	scheduler.cleanup.Store(rand.Uint64N(uint64(len(scheduler.windows))))
	return scheduler
}

func (s *routedScheduler) next(counter *atomic.Uint64) scanWindow {
	return s.windows[(counter.Add(1)-1)%uint64(len(s.windows))]
}

func (s *RoutedRepository) owner(ctx context.Context, id string, fn func(context.Context, *Store) error) error {
	err := s.router.WithOwner(ctx, id, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return fn(ctx, &Store{Pool: tx, Epoch: s.router.Catalog().Epoch(), TargetOwner: id})
	})
	return routeError(err)
}

func (s *RoutedRepository) ProjectionEvent(ctx context.Context, tx pgx.Tx, event envelope.Envelope) error {
	// The inbox already owns the root owner transaction; never acquire a second
	// pool connection or commit a nested savepoint as if it were the delivery.
	return (&Store{Pool: tx, Epoch: s.router.Catalog().Epoch()}).ProjectionEvent(ctx, tx, event)
}

func (s *RoutedRepository) InventoryCursor(ctx context.Context) (projector.InventoryLease, error) {
	var lease projector.InventoryLease
	err := s.owner(ctx, inventoryRouteOwner, func(ctx context.Context, store *Store) error {
		var err error
		lease, err = store.InventoryCursor(ctx)
		return err
	})
	return lease, err
}

func (s *RoutedRepository) InventoryPage(ctx context.Context, lease projector.InventoryLease, page wire.OwnersPage) error {
	if err := projector.ValidateInventory(lease.After, page, s.router.Catalog().Epoch()); err != nil {
		return err
	}
	// Release the coordinator connection BEFORE fan-out. Even a pool of one can
	// schedule owners whose buckets share the coordinator's physical primary.
	if err := s.owner(ctx, inventoryRouteOwner, func(ctx context.Context, store *Store) error {
		return lockInventory(ctx, store.Pool.(pgx.Tx), lease)
	}); err != nil {
		return err
	}
	owners := make([]string, len(page.Items))
	revisions := make(map[string]wire.Revision, len(page.Items))
	for i, revision := range page.Items {
		owners[i], revisions[revision.OwnerID] = revision.OwnerID, revision
	}
	groups, err := s.router.Catalog().Groups(owners)
	if err != nil {
		return err
	}
	work, deadline := errgroup.WithContext(ctx)
	work.SetLimit(32)
	for _, group := range groups {
		work.Go(func() error {
			for _, owner := range group.Owners {
				if err := s.owner(deadline, owner, func(ctx context.Context, store *Store) error {
					return scheduleTx(ctx, store.Pool.(pgx.Tx), revisions[owner])
				}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := work.Wait(); err != nil {
		return err
	}
	// Partial work is deliberately replayable. Only a complete page can advance
	// its unchanged lease; a newer scan's cursor is never overwritten.
	return s.owner(ctx, inventoryRouteOwner, func(ctx context.Context, store *Store) error {
		return advanceInventory(ctx, store.Pool.(pgx.Tx), lease, page.Next)
	})
}

func (s *RoutedRepository) ClaimBuild(ctx context.Context) (projector.Build, error) {
	window := s.scheduler.next(&s.scheduler.claims)
	var owner string
	err := s.router.WithShard(ctx, window.shard, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.owner_id::text
  FROM runtime.current_buckets($1,$2,$3,$4,$5) AS active
  CROSS JOIN LATERAL (
    SELECT owner_id,retry_after FROM app.owner_segments
    WHERE owner_bucket=active.bucket AND dirty AND NOT tombstoned AND retry_after<=now()
      AND (lease_until IS NULL OR lease_until<now())
    ORDER BY retry_after,owner_id LIMIT 1
  ) AS head ORDER BY head.retry_after,head.owner_id LIMIT 1`,
			s.router.Catalog().Service(), window.shard, s.router.Catalog().Epoch(), window.buckets, window.generations).Scan(&owner)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return projector.Build{}, projector.ErrIdle
	}
	if err != nil {
		return projector.Build{}, routeError(err)
	}
	var build projector.Build
	err = s.owner(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		build, err = store.ClaimBuild(ctx)
		return err
	})
	return build, err
}

func (s *RoutedRepository) ApplyPage(ctx context.Context, build projector.Build, page wire.SnapshotPage) error {
	return s.owner(ctx, build.OwnerID, func(ctx context.Context, store *Store) error { return store.ApplyPage(ctx, build, page) })
}

func (s *RoutedRepository) ApplyDelta(ctx context.Context, build projector.Build, page wire.DeltaPage) error {
	return s.owner(ctx, build.OwnerID, func(ctx context.Context, store *Store) error { return store.ApplyDelta(ctx, build, page) })
}

func (s *RoutedRepository) RetryBuild(ctx context.Context, build projector.Build, reset bool) error {
	return s.owner(ctx, build.OwnerID, func(ctx context.Context, store *Store) error { return store.RetryBuild(ctx, build, reset) })
}

func (s *RoutedRepository) CollectOldPoints(ctx context.Context) error {
	window := s.scheduler.next(&s.scheduler.cleanup)
	var owner, build string
	err := s.router.WithShard(ctx, window.shard, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.owner_id::text,head.build_id::text
  FROM runtime.current_buckets($1,$2,$3,$4,$5) AS active
  CROSS JOIN LATERAL (
    SELECT owner_id,build_id,queued_at FROM app.projection_gc WHERE owner_bucket=active.bucket
    ORDER BY queued_at,owner_id,build_id LIMIT 1
  ) AS head ORDER BY head.queued_at,head.owner_id,head.build_id LIMIT 1`,
			s.router.Catalog().Service(), window.shard, s.router.Catalog().Epoch(), window.buckets, window.generations).Scan(&owner, &build)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return routeError(err)
	}
	return s.owner(ctx, owner, func(ctx context.Context, store *Store) error {
		return collectBuild(ctx, store.Pool.(pgx.Tx), owner, build)
	})
}
