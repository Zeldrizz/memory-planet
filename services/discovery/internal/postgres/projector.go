package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/discovery"
	envelope "memoryplanet/contracts/events"
	"memoryplanet/discovery/internal/projector"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
)

// scheduleTx monotonically advances the required fence. Duplicate or reordered
// notifications never revive a tombstone or roll a committed snapshot back.
func scheduleTx(ctx context.Context, tx pgx.Tx, r wire.Revision) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.owner_segments(owner_id,generation,desired_revision,tombstoned)
 VALUES($1,$2,$3,$4) ON CONFLICT(owner_id) DO UPDATE SET
 generation=greatest(app.owner_segments.generation,excluded.generation),
 current_build=CASE WHEN excluded.generation>app.owner_segments.generation THEN NULL ELSE app.owner_segments.current_build END,
 revision=CASE WHEN excluded.generation>app.owner_segments.generation THEN 0 ELSE app.owner_segments.revision END,
 desired_revision=greatest(app.owner_segments.desired_revision,excluded.desired_revision),
 tombstoned=app.owner_segments.tombstoned OR excluded.tombstoned,
 dirty=app.owner_segments.dirty OR excluded.generation>app.owner_segments.generation OR excluded.desired_revision>app.owner_segments.revision,
 build_id=CASE WHEN excluded.generation>app.owner_segments.generation THEN NULL ELSE app.owner_segments.build_id END,
 build_revision=CASE WHEN excluded.generation>app.owner_segments.generation THEN 0 ELSE app.owner_segments.build_revision END,
 build_after=CASE WHEN excluded.generation>app.owner_segments.generation THEN NULL ELSE app.owner_segments.build_after END,
 lease_id=CASE WHEN excluded.generation>app.owner_segments.generation THEN NULL ELSE app.owner_segments.lease_id END,
 lease_until=CASE WHEN excluded.generation>app.owner_segments.generation THEN NULL ELSE app.owner_segments.lease_until END
 WHERE NOT app.owner_segments.tombstoned AND excluded.generation>=app.owner_segments.generation`, r.OwnerID, r.Generation, r.Revision, r.Tombstoned)
	return err
}
func (s *Store) ProjectionEvent(ctx context.Context, tx pgx.Tx, e envelope.Envelope) error {
	if e.Producer != "memories" || e.Type != "memories.owner.changed.v1" || e.AggregateType != "owner" ||
		e.AggregateID != e.OwnerID {
		return events.ErrUnsupportedEvent
	}
	if e.RecoveryEpoch != s.Epoch {
		return fault.New("state_conflict")
	}
	if err := s.projectionBarrier(ctx, tx); err != nil {
		return err
	}
	return scheduleTx(
		ctx,
		tx,
		wire.Revision{OwnerID: e.OwnerID, Generation: e.Generation, Revision: e.AggregateVersion},
	)
}
func (s *Store) projectionBarrier(ctx context.Context, tx pgx.Tx) error {
	var allowed bool
	if err := tx.QueryRow(ctx, `SELECT NOT restore_required AND (recovery_epoch IS NULL OR recovery_epoch=$1)
 FROM app.runtime_control WHERE singleton FOR SHARE`, s.Epoch).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return fault.New("dependency_unavailable")
	}
	return nil
}
func (s *Store) InventoryCursor(ctx context.Context) (projector.InventoryLease, error) {
	var lease projector.InventoryLease
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `UPDATE app.inventory_cursor
  SET lease_id=gen_random_uuid(), lease_until=now()+interval '30 seconds'
  WHERE singleton AND next_at<=now() AND (lease_until IS NULL OR lease_until<now())
  RETURNING coalesce(after_owner::text,''), lease_id::text`).Scan(&lease.After, &lease.ID)
	})
	if fault.Code(err) == "resource_not_found" {
		err = projector.ErrIdle
	}
	return lease, err
}

func lockInventory(ctx context.Context, tx pgx.Tx, lease projector.InventoryLease) error {
	var current string
	err := tx.QueryRow(ctx, `SELECT coalesce(after_owner::text,'') FROM app.inventory_cursor
  WHERE singleton AND lease_id=nullif($1,'')::uuid AND lease_until>now() FOR UPDATE`, lease.ID).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != lease.After) {
		return projector.ErrIdle
	}
	return err
}

func advanceInventory(ctx context.Context, tx pgx.Tx, lease projector.InventoryLease, next string) error {
	if err := lockInventory(ctx, tx, lease); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.inventory_cursor SET after_owner=nullif($1,'')::uuid,
  next_at=CASE WHEN $1='' THEN now()+interval '60 seconds' ELSE now() END,
  lease_id=NULL, lease_until=NULL WHERE singleton`, next)
	return err
}

func (s *Store) InventoryPage(ctx context.Context, lease projector.InventoryLease, page wire.OwnersPage) error {
	if err := projector.ValidateInventory(lease.After, page, s.Epoch); err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockInventory(ctx, tx, lease); err != nil {
			return err
		}
		for _, revision := range page.Items {
			if err := scheduleTx(ctx, tx, revision); err != nil {
				return err
			}
		}
		return advanceInventory(ctx, tx, lease, page.Next)
	})
}
func (s *Store) ClaimBuild(ctx context.Context) (projector.Build, error) {
	var b projector.Build
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		ownerFilter := ""
		var arguments []any
		if s.TargetOwner != "" {
			ownerFilter = " AND owner_id=$1::uuid"
			arguments = []any{s.TargetOwner}
		}
		return tx.QueryRow(ctx, `WITH chosen AS (SELECT owner_id FROM app.owner_segments
   WHERE dirty AND NOT tombstoned AND retry_after<=now() AND (lease_until IS NULL OR lease_until<now())
    `+ownerFilter+` ORDER BY retry_after,owner_id LIMIT 1 FOR UPDATE SKIP LOCKED)
   UPDATE app.owner_segments s SET build_id=coalesce(build_id,gen_random_uuid()),lease_id=gen_random_uuid(),lease_until=now()+interval '30 seconds',retry_after=clock_timestamp()
   FROM chosen c WHERE s.owner_id=c.owner_id RETURNING s.owner_id::text,s.generation,s.build_id::text,s.lease_id::text,s.build_revision,coalesce(s.build_after::text,''),coalesce(s.current_build::text,''),s.revision`, arguments...).Scan(&b.OwnerID, &b.Generation, &b.ID, &b.LeaseID, &b.Revision, &b.After, &b.BaseID, &b.BaseRevision)
	})
	if fault.Code(err) == "resource_not_found" {
		err = projector.ErrIdle
	}
	return b, err
}
func (s *Store) ApplyPage(ctx context.Context, b projector.Build, p wire.SnapshotPage) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var desired int64
		err := tx.QueryRow(ctx, `SELECT desired_revision FROM app.owner_segments
   WHERE owner_id=$1 AND generation=$2 AND build_id=$3 AND lease_id=$4 AND lease_until>now() AND NOT tombstoned
   AND build_revision=$5 AND coalesce(build_after::text,'')=$6 FOR UPDATE`, b.OwnerID, b.Generation, b.ID, b.LeaseID, b.Revision, b.After).Scan(&desired)
		if errors.Is(err, pgx.ErrNoRows) {
			return fault.New("version_conflict")
		}
		if err != nil {
			return err
		}
		if p.Revision.Revision < desired {
			return fault.New("version_conflict")
		}
		for _, point := range p.Items {
			if _, err = tx.Exec(ctx, `INSERT INTO app.candidate_points(owner_id,build_id,memory_id,location)
    VALUES($1,$2,$3,ST_SetSRID(ST_MakePoint($4,$5),4326))`, b.OwnerID, b.ID, point.ID, point.Longitude, point.Latitude); err != nil {
				return err
			}
		}
		if p.Next != "" {
			_, err = tx.Exec(
				ctx,
				`UPDATE app.owner_segments SET build_revision=$2,build_after=$3,lease_id=NULL,lease_until=NULL WHERE owner_id=$1`,
				b.OwnerID,
				p.Revision.Revision,
				p.Next,
			)
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.owner_segments SET current_build=$2,revision=$3,tombstoned=$4,dirty=false,
   build_id=NULL,build_revision=0,build_after=NULL,lease_id=NULL,lease_until=NULL WHERE owner_id=$1`,
			b.OwnerID,
			b.ID,
			p.Revision.Revision,
			p.Tombstoned,
		)
		return err
	})
}
func (s *Store) RetryBuild(ctx context.Context, b projector.Build, reset bool) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`UPDATE app.owner_segments SET lease_id=NULL,lease_until=NULL,retry_after=now()+interval '2 seconds',
   build_id=CASE WHEN $5 THEN NULL ELSE build_id END,build_revision=CASE WHEN $5 THEN 0 ELSE build_revision END,
   build_after=CASE WHEN $5 THEN NULL ELSE build_after END
   WHERE owner_id=$1 AND generation=$2 AND build_id=$3 AND lease_id=$4 AND NOT tombstoned`,
			b.OwnerID,
			b.Generation,
			b.ID,
			b.LeaseID,
			reset,
		)
		return err
	})
}

// Each poll selects one retired build, then deletes at most 2048 indexed rows.
// Publication and collection lock the same owner row, so a visible or in-flight
// build is never removed even if a stale queue entry survives an operator replay.
func collectBuild(ctx context.Context, tx pgx.Tx, owner, build string) error {
	var protected bool
	if err := tx.QueryRow(ctx, `SELECT NOT tombstoned AND coalesce($2::uuid=current_build OR $2::uuid=build_id,false)
  FROM app.owner_segments WHERE owner_id=$1 FOR UPDATE`, owner, build).Scan(&protected); err != nil {
		return err
	}
	if !protected {
		if _, err := tx.Exec(ctx, `DELETE FROM app.candidate_points WHERE ctid IN (
  SELECT ctid FROM app.candidate_points WHERE owner_id=$1 AND build_id=$2 LIMIT 2048)`, owner, build); err != nil {
			return err
		}
	}
	result, err := tx.Exec(ctx, `DELETE FROM app.projection_gc WHERE owner_id=$1 AND build_id=$2
  AND ($3::boolean OR NOT EXISTS (SELECT FROM app.candidate_points WHERE owner_id=$1 AND build_id=$2))`, owner, build, protected)
	if err != nil || result.RowsAffected() > 0 {
		return err
	}
	// A large retired build yields after each chunk instead of monopolizing
	// every following visit to its bucket.
	_, err = tx.Exec(ctx, `UPDATE app.projection_gc SET queued_at=clock_timestamp() WHERE owner_id=$1 AND build_id=$2`, owner, build)
	return err
}

func (s *Store) CollectOldPoints(ctx context.Context) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var owner, build string
		err := tx.QueryRow(ctx, `SELECT owner_id::text, build_id::text FROM app.projection_gc
  ORDER BY queued_at, owner_id, build_id LIMIT 1`).Scan(&owner, &build)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		return collectBuild(ctx, tx, owner, build)
	})
}
