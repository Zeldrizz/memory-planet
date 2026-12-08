package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/shards"
)

// RoutedJobs finds a bounded queue lead, then claims and acknowledges it only
// inside its owner's authoritative transaction. A lead never grants a lease.
type RoutedJobs struct {
	reads   *RoutedReads
	windows []shards.BucketWindow
	cursor  atomic.Uint64
}

func NewRoutedJobs(router *shards.Router) (*RoutedJobs, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil || len(windows) == 0 {
		return nil, errors.New("Memories queue windows required")
	}
	return &RoutedJobs{reads: reads, windows: windows}, nil
}

func backgroundAggregate(kind string) string {
	switch kind {
	case "PRIVACY_JOURNAL":
		return "privacy_intent"
	case "UPLOAD_SAGA":
		return "upload_saga"
	case "ATTACHMENT_ACTION":
		return "attachment_action"
	case "ECONOMY_COMMAND":
		return "economy_command"
	default:
		return ""
	}
}

func validOwnedJob(job jobs.Job) bool {
	return canonicalID(job.ID) && canonicalID(job.OwnerID) && canonicalID(job.AggregateID) && canonicalID(job.LeaseToken) &&
		canonicalID(job.CorrelationID) && job.Generation > 0 && backgroundAggregate(job.Kind) != "" && job.AggregateType == backgroundAggregate(job.Kind) &&
		job.Attempt > 0 && job.Attempt <= job.MaxAttempts
}

// Scan a complete interleaved round rather than waiting between empty windows.
// A failed primary is attempted at most once in this call; healthy primaries
// can still yield work. A partially unavailable empty round is an error.
func (r *RoutedJobs) Claim(ctx context.Context, kinds []string, role string) (*jobs.Job, error) {
	if len(kinds) == 0 || len(kinds) > 4 || role == "" || len(role) > 128 || strings.ContainsAny(role, "\x00\r\n") {
		return nil, fault.New("invalid_request")
	}
	kinds = slices.Clone(kinds)
	slices.Sort(kinds)
	kinds = slices.Compact(kinds)
	for _, kind := range kinds {
		if backgroundAggregate(kind) == "" {
			return nil, fault.New("invalid_request")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	failed := map[string]bool{}
	var unavailable error
	for range r.windows {
		if err := ctx.Err(); err != nil {
			return nil, routedError(err)
		}
		window := r.windows[(r.cursor.Add(1)-1)%uint64(len(r.windows))]
		if failed[window.ShardID] {
			continue
		}
		owner, id, err := r.lead(ctx, window, kinds)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			failed[window.ShardID] = true
			if unavailable == nil {
				unavailable = routedError(err)
			}
			continue
		}
		var job *jobs.Job
		err = r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, _ pgx.Tx) error {
			var err error
			job, err = store.claimOwnedJob(ctx, owner, id, kinds, role)
			if err == nil && job != nil && (!validOwnedJob(*job) || job.OwnerID != owner || job.ID != id || !slices.Contains(kinds, job.Kind)) {
				return fault.New("dependency_unavailable")
			}
			return err
		})
		if err != nil {
			return nil, err
		}
		if job != nil {
			return job, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, routedError(err)
	}
	return nil, unavailable
}

func (r *RoutedJobs) lead(ctx context.Context, window shards.BucketWindow, kinds []string) (string, string, error) {
	lead, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	var owner, id string
	err := r.reads.router.WithShard(lead, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.owner_id::text,head.id::text
   FROM runtime.current_buckets('memories',$1,$2,$3,$4) AS active
   CROSS JOIN LATERAL (
    SELECT j.owner_id,j.id,j.available_at FROM app.jobs j
    WHERE j.owner_bucket=active.bucket AND j.kind=ANY($5::text[])
     AND ((j.state IN('PENDING','RETRY_WAIT') AND j.available_at<=now()) OR (j.state='RUNNING' AND j.lease_until<clock_timestamp()))
    ORDER BY j.available_at,j.id LIMIT 1
   ) head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, r.reads.router.Catalog().Epoch(), window.Buckets, window.Generations, kinds).Scan(&owner, &id)
	})
	return owner, id, err
}

func (r *RoutedJobs) withJob(ctx context.Context, job jobs.Job, fn func(context.Context, *Store) error) error {
	if !validOwnedJob(job) {
		return fault.New("invalid_request")
	}
	return r.reads.ownedSQL(ctx, job.OwnerID, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		var kind, aggregate, id string
		var generation int64
		if err := tx.QueryRow(ctx, `SELECT kind,aggregate_type,aggregate_id::text,aggregate_generation FROM app.jobs
   WHERE id=$1 AND owner_id=$2 FOR UPDATE`, job.ID, job.OwnerID).Scan(&kind, &aggregate, &id, &generation); err != nil {
			return err
		}
		if kind != job.Kind || aggregate != job.AggregateType || id != job.AggregateID || generation != job.Generation {
			return fault.New("state_conflict")
		}
		return fn(ctx, store)
	})
}

func (r *RoutedJobs) Heartbeat(ctx context.Context, job jobs.Job) (bool, error) {
	var alive bool
	err := r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		alive, err = store.Heartbeat(ctx, job)
		return err
	})
	if err != nil {
		return false, err
	}
	return alive, nil
}

func (r *RoutedJobs) Finish(ctx context.Context, job jobs.Job, state string) error {
	if state != "SUCCEEDED" && state != "CANCELLED" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.Finish(ctx, job, state) })
}

func (r *RoutedJobs) Fail(ctx context.Context, job jobs.Job, code string, permanent bool, delay time.Duration) error {
	if code == "" || len(code) > 128 || strings.ContainsAny(code, "\x00\r\n") || delay < 0 {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.Fail(ctx, job, code, permanent, delay) })
}

var _ jobs.Repository = (*RoutedJobs)(nil)
