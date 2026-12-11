package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/attachments"
	event "memoryplanet/contracts/events"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/assetrefresh"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

// AssetReadyEvent runs inside the routed inbox transaction. Its only domain
// effect is a durable owner-local refresh job; it performs no network request.
func (r *RoutedJobs) AssetReadyEvent(ctx context.Context, tx pgx.Tx, e event.Envelope) error {
	notice, err := assetrefresh.FromEvent(e)
	if err != nil {
		return err
	}
	if notice.Epoch != r.reads.router.Catalog().Epoch() {
		return events.ErrUnsupportedEvent
	}
	current, active, err := refreshSlot(ctx, tx, e.OwnerID, e.AggregateID, notice.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return events.ErrRevisionGap
	}
	if err != nil {
		return err
	}
	if !active || current.Fence.AssetGeneration > notice.Generation {
		return nil
	}
	if current.Fence.AssetGeneration < notice.Generation {
		return events.ErrRevisionGap
	}
	raw, err := json.Marshal(notice)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,
        aggregate_generation,dedupe_key,payload,max_attempts)
        VALUES($1,'ASSET_REFRESH','asset',$2,$3,$4,$5,2147483647)
        ON CONFLICT(dedupe_key) DO NOTHING`, e.OwnerID, e.AggregateID, notice.Generation, "file-ready:"+e.ID, raw)
	return err
}

// The lock order stays owner -> memory -> slot -> job, including lifecycle
// cancellation. Reading the memory ID first grants no right to change a slot.
func refreshSlot(ctx context.Context, tx pgx.Tx, owner, id, epoch string) (slot, bool, error) {
	var memory string
	if err := tx.QueryRow(ctx, `SELECT memory_id::text FROM app.attachment_slots WHERE id=$1 AND owner_id=$2`, id, owner).Scan(&memory); err != nil {
		return slot{}, false, err
	}
	var tombstone bool
	var ownerState, memoryState string
	var ownerGeneration, memoryGeneration int64
	if err := tx.QueryRow(ctx, `SELECT tombstoned,state,generation FROM app.subjects WHERE id=$1 FOR UPDATE`, owner).Scan(&tombstone, &ownerState, &ownerGeneration); err != nil {
		return slot{}, false, err
	}
	if err := tx.QueryRow(ctx, `SELECT state,lifecycle_generation FROM app.memories WHERE id=$1 AND owner_id=$2 FOR UPDATE`, memory, owner).Scan(&memoryState, &memoryGeneration); err != nil {
		return slot{}, false, err
	}
	current, err := loadSlot(ctx, tx, id, epoch)
	if err != nil {
		return slot{}, false, err
	}
	if current.Fence.OwnerID != owner || current.Fence.MemoryID != memory {
		return slot{}, false, fault.New("state_conflict")
	}
	active := !tombstone && ownerState == "ACTIVE" && (memoryState == "DRAFT" || memoryState == "PUBLISHED") && !current.Terminal &&
		current.Fence.OwnerGeneration == ownerGeneration && current.Fence.MemoryGeneration == memoryGeneration
	return current, active, nil
}

func refreshLease(ctx context.Context, tx pgx.Tx, job jobs.Job, notice assetrefresh.Notice) error {
	var raw []byte
	if err := tx.QueryRow(ctx, `SELECT payload FROM app.jobs WHERE id=$1 AND owner_id=$2
        AND kind='ASSET_REFRESH' AND aggregate_type='asset' AND aggregate_id=$3 AND aggregate_generation=$4
        AND state='RUNNING' AND lease_token=$5 AND lease_until>clock_timestamp() FOR UPDATE`, job.ID, job.OwnerID, job.AggregateID, job.Generation, job.LeaseToken).Scan(&raw); err != nil {
		return fault.New("state_conflict")
	}
	actual := job
	actual.Payload = raw
	saved, err := assetrefresh.FromJob(actual)
	if err != nil || saved != notice {
		return fault.New("state_conflict")
	}
	return nil
}

func (s *Store) AssetRefreshFence(ctx context.Context, job jobs.Job) (wire.Fence, bool, error) {
	notice, err := assetrefresh.FromJob(job)
	if err != nil || notice.Epoch != s.Epoch {
		return wire.Fence{}, false, fault.New("invalid_request")
	}
	var fence wire.Fence
	var done bool
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		current, active, err := refreshSlot(ctx, tx, job.OwnerID, job.AggregateID, s.Epoch)
		if errors.Is(err, pgx.ErrNoRows) {
			done = true
			return nil
		}
		if err != nil {
			return err
		}
		if err := refreshLease(ctx, tx, job, notice); err != nil {
			return err
		}
		fence = current.Fence
		done = !active || fence.AssetGeneration != notice.Generation || current.Revision >= notice.Revision
		return nil
	})
	return fence, done, err
}

func (s *Store) ApplyAssetRefresh(ctx context.Context, job jobs.Job, result wire.Result, status identity.AccountStatus) error {
	notice, err := assetrefresh.FromJob(job)
	if err != nil || notice.Epoch != s.Epoch || result.Fence.AssetID != job.AggregateID || result.Fence.OwnerID != job.OwnerID || result.Fence.AssetGeneration != notice.Generation || result.Revision < notice.Revision {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, active, err := refreshSlot(ctx, tx, job.OwnerID, job.AggregateID, s.Epoch)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := refreshLease(ctx, tx, job, notice); err != nil {
			return err
		}
		if !active || current.Fence != result.Fence {
			return nil
		}
		_, err = (&Store{Pool: tx, Epoch: s.Epoch}).ApplyAttachment(ctx, result, status)
		return err
	})
}

func (r *RoutedJobs) AssetRefreshFence(ctx context.Context, job jobs.Job) (wire.Fence, bool, error) {
	if !validOwnedJob(job) || job.Kind != assetrefresh.Kind {
		return wire.Fence{}, false, fault.New("invalid_request")
	}
	var fence wire.Fence
	var done bool
	err := r.reads.ownedSQL(ctx, job.OwnerID, func(ctx context.Context, s *Store, _ pgx.Tx) error {
		var err error
		fence, done, err = s.AssetRefreshFence(ctx, job)
		return err
	})
	return fence, done, err
}
func (r *RoutedJobs) ApplyAssetRefresh(ctx context.Context, job jobs.Job, result wire.Result, status identity.AccountStatus) error {
	if !validOwnedJob(job) || job.Kind != assetrefresh.Kind {
		return fault.New("invalid_request")
	}
	return r.reads.ownedSQL(ctx, job.OwnerID, func(ctx context.Context, s *Store, _ pgx.Tx) error {
		return s.ApplyAssetRefresh(ctx, job, result, status)
	})
}

var _ assetrefresh.Repository = (*RoutedJobs)(nil)
