package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) BuildSnapshot(ctx context.Context, j workflow.Lease) (wire.Snapshot, error) {
	out := wire.Snapshot{Workflow: j.Workflow}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		if j.Phase != "EXPORT" || !j.Admitted || j.Closed {
			return fault.New("state_conflict")
		}
		return tx.QueryRow(ctx, `SELECT snapshot_at,snapshot_revision,snapshot_count,library FROM app.workflows WHERE id=$1`, j.ID).
			Scan(&out.At, &out.Revision, &out.Count, &out.Library)
	})
	return out, err
}
func (s *Store) ExportPage(ctx context.Context, j workflow.Lease, after int64) (wire.SnapshotPage, error) {
	out := wire.SnapshotPage{Items: []wire.SnapshotItem{}}
	if after < 0 {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		rows, err := tx.Query(
			ctx,
			`SELECT ordinal,memory_id::text,item,slots FROM app.export_items WHERE workflow_id=$1 AND ordinal>$2 ORDER BY ordinal LIMIT 26`,
			j.ID,
			after,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		size := 0
		for rows.Next() {
			var item wire.SnapshotItem
			var slots []byte
			if err = rows.Scan(&item.Ordinal, &item.MemoryID, &item.Item, &slots); err != nil {
				return err
			}
			n := len(item.Item) + len(slots)
			if len(out.Items) > 0 && (len(out.Items) == 25 || size+n > 2<<20) {
				out.Next = out.Items[len(out.Items)-1].Ordinal
				break
			}
			if n > 2<<20 {
				return fault.New("archive_metadata_limit")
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
func (s *Store) Heartbeat(ctx context.Context, j workflow.Lease) (bool, error) {
	var ok bool
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE app.workflows SET lease_until=clock_timestamp()+interval '90 seconds'
            WHERE id=$1 AND generation=$2 AND recovery_epoch=$3 AND phase=$4 AND NOT closed
                AND lease_token=$5 AND lease_until>clock_timestamp() AND expires_at>clock_timestamp()
                AND EXISTS(SELECT 1 FROM app.owners o WHERE o.id=owner_id AND NOT tombstoned AND o.generation=owner_generation)`, j.ID, j.Generation, s.Epoch, j.Phase, j.Token)
		ok = tag.RowsAffected() == 1
		return err
	})
	return ok, err
}

func (s *Store) Published(
	ctx context.Context,
	j workflow.Lease,
	output wire.Output,
	counts map[string]int64,
	status identity.AccountStatus,
) error {
	if !output.Ready || !workflow.ValidID(output.ID) || output.Bytes < 1 ||
		output.Bytes > j.ReservationBytes ||
		counts["archive_bytes"] != output.Bytes {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		if status.ID != j.OwnerID || status.Generation != j.OwnerGeneration {
			return fault.New("state_conflict")
		}
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		if j.Phase != "EXPORT" || !j.Admitted {
			return fault.New("state_conflict")
		}
		raw, err := json.Marshal(output)
		if err != nil {
			return err
		}
		data, err := json.Marshal(counts)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET output=$2,result_bytes=($2::jsonb->>'bytes')::bigint,result_sha256=$2::jsonb->>'sha256',counts=$3,state='READY',phase='RETAIN',expires_at=now()+interval '24 hours',
            lease_token=NULL,lease_until=NULL,attempts=0,updated_at=now() WHERE id=$1 AND expires_at>now()`,
			j.ID,
			raw,
			data,
		)
		if err == nil && tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		if err != nil {
			return err
		}
		return audit(ctx, tx, j.OwnerID, "export.ready", "export", j.ID, 1)
	})
}
func (s *Store) Retained(ctx context.Context, j workflow.Lease, media, memories wire.CloseReceipt) error {
	if media.Workflow != j.Workflow || memories.Workflow != j.Workflow || media.Closed || !memories.Closed ||
		!media.Complete ||
		!memories.Complete {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		if j.Phase != "RETAIN" || j.State != "READY" {
			return fault.New("state_conflict")
		}
		if _, err := tx.Exec(
			ctx,
			`DELETE FROM app.export_items WHERE workflow_id=$1 AND ordinal IN(SELECT ordinal FROM app.export_items WHERE workflow_id=$1 ORDER BY ordinal LIMIT 100)`,
			j.ID,
		); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET library=NULL,phase=CASE WHEN EXISTS(SELECT 1 FROM app.export_items WHERE workflow_id=$1) THEN 'RETAIN' ELSE 'DONE' END,
            lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,
			j.ID,
		)
		return err
	})
}
