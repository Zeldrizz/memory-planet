package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/shards"
)

// Every kind has a durable owner and immutable resource. Quota delivery belongs
// to the admission author, independently of the account whose limit changed.
func mediaJobAggregate(kind string) string {
	switch kind {
	case "UPLOAD_INIT", "UPLOAD_COMPLETE":
		return "transfer"
	case "MEDIA_IMAGE", "MEDIA_VIDEO", "MEDIA_AUDIO", "MEDIA_ATTACHMENT", "MEDIA_PROCESS", "ASSET_RESULT":
		return "asset"
	case "ATTACHMENT_CLEANUP", "ACTION_RECEIPT":
		return "attachment_action"
	case "UPLOAD_CANCEL":
		return "upload_cancellation"
	case "PRIVACY_JOURNAL":
		return "privacy_intent"
	case "ACCOUNT_CLEANUP":
		return "account_deletion"
	case "QUOTA_RECEIPT":
		return "quota_command"
	case "MEDIA_ECONOMY":
		return "economy"
	default:
		return ""
	}
}

func validOwnedMediaJob(job jobs.Job) bool {
	aggregate := mediaJobAggregate(job.Kind)
	if aggregate == "transfer" {
		if job.AggregateType != "upload" && job.AggregateType != "archive_upload" {
			return false
		}
	} else if aggregate == "" || job.AggregateType != aggregate {
		return false
	}
	return upload.ValidID(job.ID) && upload.ValidID(job.OwnerID) && upload.ValidID(job.AggregateID) && upload.ValidID(job.LeaseToken) && upload.ValidID(job.CorrelationID) && job.Generation > 0 && job.Attempt > 0 && job.Attempt <= job.MaxAttempts
}

type RoutedJobs struct {
	repository *RoutedRepository
	scanner    *shards.QueueScanner
}

func NewRoutedJobs(router *shards.Router) (*RoutedJobs, error) {
	repository, err := NewRoutedRepository(router)
	if err != nil {
		return nil, err
	}
	scanner, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &RoutedJobs{repository: repository, scanner: scanner}, nil
}

// Technical leads grant no lease. Claim under the owner after releasing the
// scan connection. A concurrent claimant or an exhausted lead is retried within
// the same bounded call; neither may hide ready work behind an empty result.
func (r *RoutedJobs) Claim(ctx context.Context, kinds []string, role string) (*jobs.Job, error) {
	if len(kinds) == 0 || len(kinds) > 15 || role == "" || len(role) > 128 || strings.ContainsAny(role, "\x00\r\n") {
		return nil, fault.New("invalid_request")
	}
	kinds = slices.Clone(kinds)
	slices.Sort(kinds)
	kinds = slices.Compact(kinds)
	for _, kind := range kinds {
		if mediaJobAggregate(kind) == "" {
			return nil, fault.New("invalid_request")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for {
		var owner, id string
		found, err := r.scanner.Scan(ctx, func(ctx context.Context, window shards.BucketWindow) (bool, error) {
			var err error
			owner, id, err = r.lead(ctx, window, kinds)
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return err == nil, err
		})
		if err != nil {
			return nil, routedError(err)
		}
		if !found {
			return nil, nil
		}
		result, err := ownedResult(ctx, r.repository, owner, func(ctx context.Context, store *Store) (*jobs.Job, error) {
			return store.claimOwnedMediaJob(ctx, owner, id, kinds, role)
		})
		if err != nil {
			return nil, err
		}
		if result != nil {
			return result, nil
		}
	}
}

func (r *RoutedJobs) lead(ctx context.Context, window shards.BucketWindow, kinds []string) (string, string, error) {
	var owner, id string
	err := r.repository.router.WithShard(ctx, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.owner_id::text,head.id::text
          FROM runtime.current_buckets('media',$1,$2,$3,$4) AS active
          CROSS JOIN LATERAL (
            SELECT j.owner_id,j.id,j.available_at FROM app.jobs j
            WHERE j.owner_bucket=active.bucket AND j.kind=ANY($5::text[]) AND `+codecCleanupComplete+`
              AND ((j.state IN ('PENDING','RETRY_WAIT') AND j.available_at<=now())
                OR (j.state='RUNNING' AND j.lease_until<clock_timestamp()))
            ORDER BY j.available_at,j.id LIMIT 1
          ) head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, r.repository.router.Catalog().Epoch(), window.Buckets, window.Generations, kinds).Scan(&owner, &id)
	})
	return owner, id, err
}

// Binding reads take no job lock before the domain's owner/asset locks. The
// migration guard makes this cohort immutable; each effect checks its live lease.
func (r *RoutedRepository) withJob(ctx context.Context, job jobs.Job, fn func(context.Context, *Store) error) error {
	if !validOwnedMediaJob(job) {
		return fault.New("invalid_request")
	}
	return r.withOwner(ctx, job.OwnerID, func(ctx context.Context, store *Store) error {
		var kind, aggregate, id, correlation string
		var generation int64
		if err := store.Pool.QueryRow(ctx, `SELECT kind,aggregate_type,aggregate_id::text,aggregate_generation,correlation_id::text
           FROM app.jobs WHERE id=$1 AND owner_id=$2`, job.ID, job.OwnerID).Scan(&kind, &aggregate, &id, &generation, &correlation); err != nil {
			return err
		}
		if kind != job.Kind || aggregate != job.AggregateType || id != job.AggregateID || generation != job.Generation || correlation != job.CorrelationID {
			return fault.New("state_conflict")
		}
		return fn(ctx, store)
	})
}

// A failed outer COMMIT must not expose a plan or payload for external I/O.
func ownedJobResult[T any](ctx context.Context, r *RoutedRepository, job jobs.Job, fn func(context.Context, *Store) (T, error)) (T, error) {
	var result T
	err := r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		result, err = fn(ctx, store)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}

func (r *RoutedJobs) Heartbeat(ctx context.Context, job jobs.Job) (bool, error) {
	var alive bool
	err := r.repository.withJob(ctx, job, func(ctx context.Context, store *Store) error {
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
	return r.repository.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.Finish(ctx, job, state) })
}
func (r *RoutedJobs) Fail(ctx context.Context, job jobs.Job, code string, permanent bool, delay time.Duration) error {
	if code == "" || len(code) > 128 || strings.ContainsAny(code, "\x00\r\n") || delay < 0 {
		return fault.New("invalid_request")
	}
	return r.repository.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.Fail(ctx, job, code, permanent, delay) })
}

var _ jobs.Repository = (*RoutedJobs)(nil)
