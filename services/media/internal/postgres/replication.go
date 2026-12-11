package postgres

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/replication"
	"memoryplanet/platform/shards"
)

type RoutedReplication struct {
	repository *RoutedRepository
	scanner    *shards.QueueScanner
	backfill   atomic.Uint64
}

func NewRoutedReplication(router *shards.Router) (*RoutedReplication, error) {
	repository, err := NewRoutedRepository(router)
	if err != nil {
		return nil, err
	}
	scanner, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &RoutedReplication{repository: repository, scanner: scanner}, nil
}

func targetMatches(ctx context.Context, tx pgx.Tx, t replication.Target) error {
	var ready bool
	err := tx.QueryRow(ctx, `SELECT replica_id=$1 AND recovery_epoch=$2 AND source_bucket=$3 AND target_bucket=$4 AND phase='READY'
 FROM app.object_replication_target WHERE singleton`, t.ID, t.Epoch, t.SourceBucket, t.Bucket).Scan(&ready)
	if err != nil {
		return err
	}
	if !ready {
		return replication.ErrChanged
	}
	return nil
}

func (r *RoutedReplication) Claim(ctx context.Context, t replication.Target) (*replication.Candidate, error) {
	if !t.Valid() {
		return nil, replication.ErrChanged
	}
	var owner, id string
	_, err := r.scanner.Scan(ctx, func(ctx context.Context, w shards.BucketWindow) (bool, error) {
		owner, id = "", ""
		err := r.repository.router.WithShard(ctx, w.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			if err := targetMatches(ctx, tx, t); err != nil {
				return err
			}
			err := tx.QueryRow(ctx, `SELECT head.owner_id::text,head.blob_id::text
   FROM runtime.current_buckets('media',$1,$2,$3,$4) active CROSS JOIN LATERAL(
      SELECT j.owner_id,j.blob_id,j.due_at FROM app.object_replication_jobs j
      WHERE j.owner_bucket=active.bucket AND j.replica_id=$5 AND j.recovery_epoch=$2
        AND j.state IN ('PENDING','RUNNING') AND j.due_at<=statement_timestamp()
      ORDER BY j.due_at,j.blob_id LIMIT 1
   )head ORDER BY head.due_at,head.blob_id LIMIT 1`, w.ShardID, t.Epoch, w.Buckets, w.Generations, t.ID).Scan(&owner, &id)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		})
		return id != "" && err == nil, err
	})
	if err != nil {
		return nil, routedError(err)
	}
	if id == "" {
		return nil, nil
	}
	return ownedResult(ctx, r.repository, owner, func(ctx context.Context, s *Store) (*replication.Candidate, error) {
		tx, ok := s.Pool.(pgx.Tx)
		if !ok {
			return nil, replication.ErrChanged
		}
		if err := targetMatches(ctx, tx, t); err != nil {
			return nil, err
		}
		var valid bool
		err := tx.QueryRow(ctx, `SELECT b.state='AVAILABLE' AND b.object_key=j.object_key AND b.actual_bytes=j.bytes AND b.sha256=j.sha256
    AND b.owner_id=j.owner_id AND b.recovery_epoch=j.recovery_epoch
    FROM app.object_replication_jobs j JOIN app.blob_objects b ON b.id=j.blob_id
    WHERE j.blob_id=$1 AND j.owner_id=$2 AND j.replica_id=$3 AND j.recovery_epoch=$4
      AND j.state IN ('PENDING','RUNNING') AND j.due_at<=statement_timestamp()
    FOR UPDATE OF b,j SKIP LOCKED`, id, owner, t.ID, t.Epoch).Scan(&valid)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !valid {
			_, err = tx.Exec(ctx, `UPDATE app.object_replication_jobs SET state='SKIPPED',lease_token=NULL,lease_until=NULL WHERE blob_id=$1 AND replica_id=$2`, id, t.ID)
			return nil, err
		}
		c := &replication.Candidate{BlobID: id, OwnerID: owner, Target: t, LeaseToken: uuid.NewString()}
		err = tx.QueryRow(ctx, `UPDATE app.object_replication_jobs SET state='RUNNING',lease_token=$2,
     lease_until=clock_timestamp()+interval '2 minutes',due_at=clock_timestamp()+interval '2 minutes',attempts=attempts+1
     WHERE blob_id=$1 AND replica_id=$3 RETURNING object_key,bytes,sha256,mime`, id, c.LeaseToken, t.ID).Scan(&c.Key, &c.Bytes, &c.SHA256, &c.MIME)
		if err != nil {
			return nil, err
		}
		return c, nil
	})
}

func (r *RoutedReplication) Renew(ctx context.Context, c replication.Candidate) error {
	return r.repository.withOwner(ctx, c.OwnerID, func(ctx context.Context, s *Store) error {
		tag, err := s.Pool.Exec(ctx, `UPDATE app.object_replication_jobs SET lease_until=clock_timestamp()+interval '2 minutes',due_at=clock_timestamp()+interval '2 minutes'
  WHERE blob_id=$1 AND owner_id=$2 AND replica_id=$3 AND recovery_epoch=$4 AND state='RUNNING' AND lease_token=$5 AND lease_until>clock_timestamp()`, c.BlobID, c.OwnerID, c.Target.ID, c.Target.Epoch, c.LeaseToken)
		if err == nil && tag.RowsAffected() != 1 {
			return replication.ErrChanged
		}
		return err
	})
}
func (r *RoutedReplication) Retry(ctx context.Context, c replication.Candidate) error {
	return r.repository.withOwner(ctx, c.OwnerID, func(ctx context.Context, s *Store) error {
		_, err := s.Pool.Exec(ctx, `UPDATE app.object_replication_jobs SET state='PENDING',lease_token=NULL,lease_until=NULL,
    due_at=clock_timestamp()+least(60,attempts)*interval '1 second'
    WHERE blob_id=$1 AND owner_id=$2 AND replica_id=$3 AND recovery_epoch=$4 AND state='RUNNING' AND lease_token=$5`, c.BlobID, c.OwnerID, c.Target.ID, c.Target.Epoch, c.LeaseToken)
		return err
	})
}
func (r *RoutedReplication) Finish(ctx context.Context, c replication.Candidate, receipt replication.Receipt) error {
	if !c.Valid() || receipt.VersionID == "" || len(receipt.VersionID) > 1024 || receipt.Bytes != c.Bytes || receipt.SHA256 != c.SHA256 {
		return replication.ErrIntegrity
	}
	return r.repository.withOwner(ctx, c.OwnerID, func(ctx context.Context, s *Store) error {
		tx, ok := s.Pool.(pgx.Tx)
		if !ok {
			return replication.ErrChanged
		}
		if err := targetMatches(ctx, tx, c.Target); err != nil {
			return err
		}
		var already bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.object_replication_jobs
         WHERE blob_id=$1 AND owner_id=$2 AND replica_id=$3 AND recovery_epoch=$4 AND object_key=$5
          AND bytes=$6 AND sha256=$7 AND state='COPIED' AND version_id=$8)`, c.BlobID, c.OwnerID, c.Target.ID, c.Target.Epoch, c.Key, c.Bytes, c.SHA256, receipt.VersionID).Scan(&already); err != nil {
			return err
		}
		if already {
			return nil
		}
		var valid bool
		err := tx.QueryRow(ctx, `SELECT b.state='AVAILABLE' AND b.object_key=$6 AND b.actual_bytes=$7 AND b.sha256=$8 AND b.recovery_epoch=$4 AND b.owner_id=j.owner_id
   FROM app.blob_objects b JOIN app.object_replication_jobs j ON j.blob_id=b.id
   WHERE j.blob_id=$1 AND j.owner_id=$2 AND j.replica_id=$3 AND j.recovery_epoch=$4
    AND j.state='RUNNING' AND j.lease_token=$5 AND j.lease_until>clock_timestamp()
   FOR UPDATE OF b,j`, c.BlobID, c.OwnerID, c.Target.ID, c.Target.Epoch, c.LeaseToken, c.Key, c.Bytes, c.SHA256).Scan(&valid)
		if err != nil {
			return err
		}
		if !valid {
			_, err = tx.Exec(ctx, `UPDATE app.object_replication_jobs SET state='SKIPPED',lease_token=NULL,lease_until=NULL WHERE blob_id=$1 AND replica_id=$2`, c.BlobID, c.Target.ID)
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.object_replication_jobs SET state='COPIED',version_id=$2,copied_at=clock_timestamp(),lease_token=NULL,lease_until=NULL WHERE blob_id=$1 AND replica_id=$3`, c.BlobID, receipt.VersionID, c.Target.ID)
		return err
	})
}

// Backfill advances a durable primary-local UUID cursor. Future AVAILABLE
// changes are enqueued transactionally by the trigger, including UUIDs below it.
func (r *RoutedReplication) Backfill(ctx context.Context, t replication.Target) error {
	endpoints := r.repository.router.Catalog().Endpoints()
	if len(endpoints) == 0 {
		return replication.ErrChanged
	}
	endpoint := endpoints[(r.backfill.Add(1)-1)%uint64(len(endpoints))]
	windows, err := r.repository.router.Catalog().Windows(64)
	if err != nil {
		return err
	}
	expected := map[int32]int64{}
	for _, window := range windows {
		if window.ShardID == endpoint.ID {
			for i, bucket := range window.Buckets {
				expected[int32(bucket)] = int64(window.Generations[i])
			}
		}
	}
	return r.repository.router.WithShard(ctx, endpoint.ID, func(ctx context.Context, tx pgx.Tx) error {
		if err := targetMatches(ctx, tx, t); err != nil {
			return err
		}
		var after *string
		var complete bool
		err := tx.QueryRow(ctx, `SELECT after_id::text,complete FROM app.object_replication_progress WHERE replica_id=$1 FOR UPDATE SKIP LOCKED`, t.ID).Scan(&after, &complete)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil || complete {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id::text,runtime.owner_bucket(owner_id) FROM app.blob_objects WHERE ($1::uuid IS NULL OR id>$1) ORDER BY id LIMIT 128`, after)
		if err != nil {
			return err
		}
		ids := []string{}
		wanted := map[int32]bool{}
		for rows.Next() {
			var id string
			var bucket int32
			if err = rows.Scan(&id, &bucket); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
			if _, owned := expected[bucket]; owned {
				wanted[bucket] = true
			}
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		if len(ids) > 0 {
			buckets := make([]int32, 0, len(wanted))
			for bucket := range wanted {
				buckets = append(buckets, bucket)
			}
			slices.Sort(buckets)
			// current_buckets deliberately accepts <=64 at a time. Ask only
			// about buckets present in this page, not all2048 resident buckets.
			for first := 0; first < len(buckets); first += 64 {
				batch := buckets[first:min(first+64, len(buckets))]
				generations := make([]int64, len(batch))
				for i, bucket := range batch {
					generations[i] = expected[bucket]
				}
				var active int
				if err = tx.QueryRow(ctx, `SELECT count(*) FROM runtime.current_buckets('media',$1,$2,$3,$4)`, endpoint.ID, t.Epoch, batch, generations).Scan(&active); err != nil {
					return err
				}
				if active != len(batch) {
					return replication.ErrChanged
				}
				_, err = tx.Exec(ctx, `INSERT INTO app.object_replication_jobs(blob_id,owner_id,replica_id,recovery_epoch,object_key,bytes,sha256,mime)
                 SELECT b.id,b.owner_id,$1,b.recovery_epoch,b.object_key,b.actual_bytes,b.sha256,coalesce(nullif(b.mime,''),'application/octet-stream')
                 FROM app.blob_objects b JOIN runtime.current_buckets('media',$4,$3,$5,$6) active ON active.bucket=runtime.owner_bucket(b.owner_id)
                 WHERE b.id=ANY($2::uuid[]) AND b.state='AVAILABLE' AND b.actual_bytes>0 AND b.sha256~'^[a-f0-9]{64}$' AND b.recovery_epoch=$3
                 ON CONFLICT(replica_id,blob_id) DO NOTHING`, t.ID, ids, t.Epoch, endpoint.ID, batch, generations)
				if err != nil {
					return err
				}
			}

			_, err = tx.Exec(ctx, `UPDATE app.object_replication_progress SET after_id=$2,complete=$3 WHERE replica_id=$1`, t.ID, ids[len(ids)-1], len(ids) < 128)
		} else {
			_, err = tx.Exec(ctx, `UPDATE app.object_replication_progress SET complete=true WHERE replica_id=$1`, t.ID)
		}
		return err
	})
}

var _ replication.Repository = (*RoutedReplication)(nil)
