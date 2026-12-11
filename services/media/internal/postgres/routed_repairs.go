package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedRepairs uses technical bucket leads only to locate work. Every effect
// rechecks the owner, resource and generation inside a fresh owner transaction.
type RoutedRepairs struct {
	repository          *RoutedRepository
	uploads, processing *shards.QueueScanner
}

func NewRoutedRepairs(router *shards.Router) (*RoutedRepairs, error) {
	repository, err := NewRoutedRepository(router)
	if err != nil {
		return nil, err
	}
	uploads, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	processing, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &RoutedRepairs{repository: repository, uploads: uploads, processing: processing}, nil
}

type repairCandidate struct{ owner, resource, job string }

func (r *RoutedRepairs) batch(ctx context.Context, scanner *shards.QueueScanner, lead func(context.Context, shards.BucketWindow) (repairCandidate, error), apply func(context.Context, *Store, repairCandidate) error) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for range 32 {
		var candidate repairCandidate
		found, err := scanner.Scan(ctx, func(ctx context.Context, window shards.BucketWindow) (bool, error) {
			var err error
			candidate, err = lead(ctx, window)
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return err == nil, err
		})
		if err != nil {
			return routedError(err)
		}
		if !found {
			return nil
		}
		err = r.repository.withOwner(ctx, candidate.owner, func(ctx context.Context, s *Store) error { return apply(ctx, s, candidate) })
		// The competing worker may have finished the same lead after the scan.
		if fault.Code(err) == "resource_not_found" {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}
func (r *RoutedRepairs) ReconcileUploads(ctx context.Context) error {
	return r.batch(ctx, r.uploads, r.uploadLead, func(ctx context.Context, s *Store, c repairCandidate) error {
		return s.reconcileUpload(ctx, c.owner, c.resource)
	})
}
func (r *RoutedRepairs) uploadLead(ctx context.Context, w shards.BucketWindow) (repairCandidate, error) {
	var out repairCandidate
	err := r.repository.router.WithShard(ctx, w.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `WITH candidates AS (
   SELECT u.owner_id,u.id,u.expires_at,runtime.owner_bucket(u.owner_id) AS owner_bucket
    FROM app.upload_sessions u JOIN app.physical_assets a ON a.id=u.asset_id AND a.owner_id=u.owner_id
    JOIN app.storage_accounts q ON q.owner_id=u.owner_id AND NOT q.tombstoned AND q.generation=a.owner_generation
    WHERE a.recovery_epoch=$1 AND u.state IN ('INITIALIZING','UPLOADING','FINALIZING','REJECTED')
      AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id AND c.owner_id=u.owner_id)
      AND (u.state='REJECTED' OR u.expires_at<=clock_timestamp() OR EXISTS(SELECT 1 FROM app.jobs j
        WHERE j.owner_id=u.owner_id AND j.aggregate_id=u.id AND j.aggregate_generation=u.generation
          AND j.kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE') AND j.state='FAILED'))
   UNION ALL
   SELECT a.owner_id,u.id,u.expires_at,runtime.owner_bucket(a.owner_id)
    FROM app.physical_assets a JOIN app.upload_sessions u ON u.id=a.upload_id AND u.owner_id=a.owner_id
    JOIN app.storage_accounts q ON q.owner_id=a.owner_id AND NOT q.tombstoned AND q.generation=a.owner_generation
    WHERE a.recovery_epoch=$1 AND a.state='FAILED' AND NOT a.original_available AND u.state='STORED'
      AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id AND c.owner_id=u.owner_id)
  ) SELECT head.owner_id::text,head.id::text FROM runtime.current_buckets('media',$2,$1,$3,$4) active
    CROSS JOIN LATERAL(SELECT c.owner_id,c.id,c.expires_at FROM candidates c WHERE c.owner_bucket=active.bucket
      ORDER BY c.expires_at,c.id LIMIT 1)head ORDER BY head.expires_at,head.id LIMIT 1`, r.repository.router.Catalog().Epoch(), w.ShardID, w.Buckets, w.Generations).Scan(&out.owner, &out.resource)
	})
	return out, err
}
func (r *RoutedRepairs) ReconcileFailedMedia(ctx context.Context) error {
	return r.batch(ctx, r.processing, r.processingLead, func(ctx context.Context, s *Store, c repairCandidate) error {
		return s.reconcileFailedMedia(ctx, c.owner, c.resource, c.job)
	})
}
func (r *RoutedRepairs) processingLead(ctx context.Context, w shards.BucketWindow) (repairCandidate, error) {
	var out repairCandidate
	err := r.repository.router.WithShard(ctx, w.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.owner_id::text,head.aggregate_id::text,head.id::text
   FROM runtime.current_buckets('media',$1,$2,$3,$4)active CROSS JOIN LATERAL(
    SELECT j.owner_id,j.aggregate_id,j.id,j.updated_at FROM app.jobs j WHERE j.owner_bucket=active.bucket
      AND j.aggregate_type='asset' AND j.state='FAILED' AND j.repair_completed_at IS NULL
      AND j.kind IN ('MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','MEDIA_PROCESS')
    ORDER BY j.updated_at,j.id LIMIT 1)head ORDER BY head.updated_at,head.id LIMIT 1`, w.ShardID, r.repository.router.Catalog().Epoch(), w.Buckets, w.Generations).Scan(&out.owner, &out.resource, &out.job)
	})
	return out, err
}
