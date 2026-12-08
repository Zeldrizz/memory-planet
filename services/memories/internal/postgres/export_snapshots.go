package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

const exportMemoryLimit = 100000
const exportLibraryLimit = 16 << 20

func (s *Store) lockExportOwner(
	ctx context.Context,
	tx pgx.Tx,
	w wire.Workflow,
	status identity.AccountStatus,
	closing bool,
) error {
	if w.Kind != "EXPORT" {
		return fault.New("state_conflict")
	}
	return s.lockArchiveOwner(ctx, tx, w, status, closing)
}

func (s *Store) lockArchiveOwner(
	ctx context.Context,
	tx pgx.Tx,
	w wire.Workflow,
	status identity.AccountStatus,
	closing bool,
) error {
	if w.RecoveryEpoch != s.Epoch || status.ID != w.OwnerID || w.Generation < 1 || w.OwnerGeneration < 1 {
		return fault.New("state_conflict")
	}
	if err := refreshSubject(ctx, tx, status); err != nil {
		return err
	}
	var generation int64
	var state string
	var dead bool
	if err := tx.QueryRow(ctx, `SELECT generation,state,tombstoned FROM app.subjects WHERE id=$1 FOR UPDATE`, w.OwnerID).
		Scan(&generation, &state, &dead); err != nil {
		return err
	}
	if closing {
		// Cleanup is still permitted after owner deletion has raised its generation.
		if generation < w.OwnerGeneration {
			return fault.New("state_conflict")
		}
		return nil
	}
	if dead || state != "ACTIVE" || generation != w.OwnerGeneration || status.Blocked || !status.Provisioned {
		return fault.New("resource_not_found")
	}
	return nil
}

func (s *Store) CreateExportSnapshot(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (wire.Snapshot, error) {
	out := wire.Snapshot{Workflow: w}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockExportOwner(ctx, tx, w, status, false); err != nil {
			return err
		}
		var previous wire.Workflow
		var state string
		err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,state,coalesce(snapshot_at,created_at),coalesce(source_revision,0),item_count,coalesce(library,'null'::jsonb)
   FROM app.export_snapshots WHERE id=$1 FOR UPDATE`, w.ID).
			Scan(&previous.ID, &previous.OwnerID, &previous.Generation, &previous.OwnerGeneration, &previous.RecoveryEpoch, &state, &out.At, &out.Revision, &out.Count, &out.Library)
		if err == nil {
			previous.Kind = "EXPORT"
			if state != "SEALED" || previous != w {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out.Revision, err = readRevision(ctx, &Store{Pool: tx, Epoch: s.Epoch}, w.OwnerID, -1)
		if err != nil {
			return err
		}
		if err = requireOwnedExportGraph(ctx, tx, w.OwnerID); err != nil {
			return err
		}
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE owner_id=$1 AND state IN('DRAFT','PUBLISHED')`, w.OwnerID).
			Scan(&out.Count); err != nil {
			return err
		}
		if out.Count > exportMemoryLimit {
			return fault.New("archive_memory_limit")
		}
		// SQL builds immutable rows while the owner lock serializes writers. No
		// complete library of memory bodies or binaries is materialized in Go RAM.
		if err = tx.QueryRow(ctx, `SELECT `+exportLibraryJSON, w.OwnerID).Scan(&out.Library); err != nil {
			return err
		}
		if len(out.Library) > exportLibraryLimit {
			return fault.New("archive_library_limit")
		}
		var library map[string][]json.RawMessage
		if err = json.Unmarshal(out.Library, &library); err != nil {
			return err
		}
		for _, nodes := range library {
			if len(nodes) > 10000 {
				return fault.New("archive_library_limit")
			}
		}
		if err = tx.QueryRow(ctx, `INSERT INTO app.export_snapshots(id,owner_id,generation,owner_generation,recovery_epoch,state,snapshot_at,source_revision,item_count,library)
   VALUES($1,$2,$3,$4,$5,'SEALED',clock_timestamp(),$6,$7,$8) RETURNING snapshot_at`, w.ID, w.OwnerID, w.Generation, w.OwnerGeneration, s.Epoch, out.Revision, out.Count, out.Library).
			Scan(&out.At); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.export_snapshot_items(snapshot_id,memory_id,memory_generation,ordinal,item,slots)
   SELECT $2,m.id,m.lifecycle_generation,row_number() OVER(ORDER BY m.created_at,m.id),`+exportMemoryJSON+`,`+exportSlotsJSON+`
   FROM app.memories m WHERE m.owner_id=$1 AND m.state IN('DRAFT','PUBLISHED')`,
			w.OwnerID,
			w.ID,
			s.Epoch,
		)
		return err
	})
	return out, err
}

func lockExportSnapshot(ctx context.Context, tx pgx.Tx, w wire.Workflow) error {
	var active bool
	if err := tx.QueryRow(ctx, `SELECT state='SEALED' AND generation=$3 AND owner_generation=$4 AND recovery_epoch=$5
  FROM app.export_snapshots WHERE id=$1 AND owner_id=$2 FOR SHARE`, w.ID, w.OwnerID, w.Generation, w.OwnerGeneration, w.RecoveryEpoch).
		Scan(&active); err != nil {
		return err
	}
	if !active {
		return fault.New("state_conflict")
	}
	return nil
}

func (s *Store) ExportSnapshotPage(
	ctx context.Context,
	q wire.SnapshotQuery,
	status identity.AccountStatus,
) (wire.SnapshotPage, error) {
	out := wire.SnapshotPage{Items: []wire.SnapshotItem{}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockExportOwner(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		if err := lockExportSnapshot(ctx, tx, q.Workflow); err != nil {
			return err
		}
		rows, err := tx.Query(
			ctx,
			`SELECT ordinal,memory_id::text,memory_generation,item,slots FROM app.export_snapshot_items
   WHERE snapshot_id=$1 AND ordinal>$2 ORDER BY ordinal LIMIT 26`,
			q.ID,
			q.After,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		size := 0
		for rows.Next() {
			var item wire.SnapshotItem
			var slots []byte
			if err = rows.Scan(
				&item.Ordinal,
				&item.MemoryID,
				&item.MemoryGeneration,
				&item.Item,
				&slots,
			); err != nil {
				return err
			}
			n := len(item.Item) + len(slots)
			if len(out.Items) > 0 && (len(out.Items) == 25 || size+n > 2<<20) {
				out.Next = out.Items[len(out.Items)-1].Ordinal
				break
			}
			if err = json.Unmarshal(slots, &item.Slots); err != nil {
				return err
			}
			size += n
			out.Items = append(out.Items, item)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) ExportInclusion(
	ctx context.Context,
	q wire.InclusionQuery,
	status identity.AccountStatus,
) (wire.Inclusion, error) {
	var out wire.Inclusion
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockExportOwner(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		if err := lockExportSnapshot(ctx, tx, q.Workflow); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.memories m JOIN app.export_snapshot_items i ON i.memory_id=m.id AND i.snapshot_id=$3
   WHERE m.owner_id=$1 AND m.id=$2 AND m.state IN('DRAFT','PUBLISHED') AND ($4='' OR EXISTS(
    SELECT 1 FROM app.attachment_slots a WHERE a.owner_id=$1 AND a.memory_id=m.id AND a.id=nullif($4,'')::uuid
    AND NOT a.terminal AND a.state NOT IN('RESERVED','PURGING','PURGED','CANCELLED')
    AND EXISTS(SELECT 1 FROM jsonb_array_elements(i.slots) saved WHERE saved->'fence'->>'asset_id'=$4))))`, q.OwnerID, q.MemoryID, q.ID, q.AssetID).
			Scan(&out.Allowed)
	})
	return out, err
}
