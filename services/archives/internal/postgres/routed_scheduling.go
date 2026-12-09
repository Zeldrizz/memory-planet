package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/shards"
)

func (r *RoutedRepository) ClaimNext(ctx context.Context) (*workflow.Lease, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for range 32 {
		ref, found, err := r.candidate(ctx, r.work, workflowLead)
		if err != nil || !found {
			return nil, err
		}
		var lease *workflow.Lease
		err = shards.RetryAdmission(ctx, func(ctx context.Context) error {
			var err error
			lease, err = r.Claim(ctx, ref)
			return err
		})
		if err != nil || lease != nil {
			return lease, err
		}
		// Another worker claimed or closed this lead. Scan the next window;
		// neither its old state nor its UUID grants a lease.
	}
	return nil, nil
}

func (r *RoutedRepository) Expire(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for range 20 {
		ref, found, err := r.candidate(ctx, r.expiries, expiryLead)
		if err != nil || !found {
			return err
		}
		// An expiry is a negative fence. Recheck the exact owner's current
		// workflow under its ordinary routing guard before changing its state.
		err = r.withOwner(ctx, ref.OwnerID, func(ctx context.Context, store *Store) error {
			return store.expireWorkflow(ctx, ref)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *RoutedRepository) candidate(ctx context.Context, scanner *shards.QueueScanner, query string) (workflow.Reference, bool, error) {
	var ref workflow.Reference
	found, err := scanner.Scan(ctx, func(ctx context.Context, w shards.BucketWindow) (bool, error) {
		var selected workflow.Reference
		err := r.router.WithShard(ctx, w.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			local := &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}
			return local.InTx(ctx, func(tx pgx.Tx) error {
				err := tx.QueryRow(ctx, query, w.ShardID, local.Epoch, w.Buckets, w.Generations).
					Scan(&selected.OwnerID, &selected.ID)
				if errors.Is(err, pgx.ErrNoRows) {
					return nil
				}
				return err
			})
		})
		if err != nil {
			return false, err
		}
		if selected.Valid() {
			ref = selected
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		return workflow.Reference{}, false, routedError(err)
	}
	return ref, found, nil
}

const workflowLead = `SELECT head.owner_id::text,head.id::text
 FROM runtime.current_buckets('archives',$1,$2,$3,$4) active
 CROSS JOIN LATERAL (
   SELECT w.owner_id,w.id,w.available_at
   FROM app.workflows w JOIN app.owners o ON o.id=w.owner_id
   WHERE runtime.owner_bucket(w.owner_id)=active.bucket
     AND w.recovery_epoch=$2 AND NOT w.cleanup_complete
     AND w.phase IN('SNAPSHOT','ESTIMATE','RESERVE','EXPORT','RETAIN','CLEANUP',
       'IMPORT_RESERVE','IMPORT_UPLOAD','IMPORT_WAIT','IMPORT_VALIDATE','IMPORT_APPLY','IMPORT_RETAIN')
     AND w.available_at<=clock_timestamp()
     AND (w.lease_until IS NULL OR w.lease_until<clock_timestamp())
     AND (w.phase='CLEANUP' OR (NOT o.tombstoned AND o.generation=w.owner_generation
       AND w.expires_at>clock_timestamp()))
   ORDER BY w.available_at,w.id LIMIT 1
 ) head ORDER BY head.available_at,head.id LIMIT 1`

const expiryLead = `SELECT head.owner_id::text,head.id::text
 FROM runtime.current_buckets('archives',$1,$2,$3,$4) active
 CROSS JOIN LATERAL (
   SELECT w.owner_id,w.id,w.expires_at FROM app.workflows w
   WHERE runtime.owner_bucket(w.owner_id)=active.bucket
     AND w.recovery_epoch=$2 AND (NOT w.closed OR w.reports_retained)
     AND w.expires_at<=clock_timestamp()
   ORDER BY w.expires_at,w.id LIMIT 1
 ) head ORDER BY head.expires_at,head.id LIMIT 1`

func (s *Store) expireWorkflow(ctx context.Context, ref workflow.Reference) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := lockWorkflowOwner(ctx, tx, ref.OwnerID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE app.workflows
            SET closed=true,state=CASE WHEN closed THEN state ELSE 'EXPIRED' END,
              phase='CLEANUP',generation=generation+CASE WHEN closed THEN 0 ELSE 1 END,
              reports_retained=false,cleanup_complete=false,lease_token=NULL,lease_until=NULL,
              available_at=now(),updated_at=now()
            WHERE owner_id=$1 AND id=$2 AND recovery_epoch=$3
              AND (NOT closed OR reports_retained) AND expires_at<=clock_timestamp()`,
			ref.OwnerID, ref.ID, s.Epoch)
		return err
	})
}
