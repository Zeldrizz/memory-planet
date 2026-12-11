package librarystage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shardstage"
)

func archiveHistory(epoch string) []shardstage.Projection {
	return []shardstage.Projection{
		archiveEpoch(owned("export_snapshots", "owner_id", "id", `
			id owner_id generation owner_generation recovery_epoch state snapshot_at source_revision item_count library created_at`), epoch),
		exportSnapshotItems(epoch),
		archiveEpoch(owned("import_workflows", "owner_id", "id", "id owner_id generation owner_generation recovery_epoch closed"), epoch),
		archiveChild("import_library_receipts", "workflow_id kind source_key", "workflow_id kind source_key request_hash destination_id"),
		archiveChild("import_memory_receipts", "workflow_id source_key", "workflow_id source_key request_hash memory_id memory_generation"),
	}
}

func archiveEpoch(p shardstage.Projection, epoch string) shardstage.Projection {
	p.Source = `SELECT ` + shardstage.Destination("t.owner_id") + `,
		CASE WHEN t.recovery_epoch=c.recovery_epoch THEN to_jsonb(t)||jsonb_build_object('recovery_epoch',$2::uuid) ELSE to_jsonb(t) END
		FROM ` + p.Table.Qualified() + ` t CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Parameters = []any{epoch}
	return p
}

func archiveChild(name, key, columns string) shardstage.Projection {
	t := table(name, key, columns)
	return shardstage.Projection{Table: t, Source: `SELECT ` + shardstage.Destination("w.owner_id") + `,to_jsonb(t)
		FROM ` + t.Qualified() + ` t JOIN app.import_workflows w ON w.id=t.workflow_id`}
}

func exportSnapshotItems(epoch string) shardstage.Projection {
	t := table("export_snapshot_items", "snapshot_id ordinal", "snapshot_id memory_id memory_generation ordinal item slots")
	return shardstage.Projection{
		Table: t,
		Source: `SELECT ` + shardstage.Destination("s.owner_id") + `,jsonb_build_object(
			'record',to_jsonb(t),'owner',s.owner_id,'memory',t.memory_id,
			'source_epoch',c.recovery_epoch,'active',s.state='SEALED'
		) FROM app.export_snapshot_items t JOIN app.export_snapshots s ON s.id=t.snapshot_id
		  CROSS JOIN app.runtime_control c WHERE c.singleton`,
		Transform: shardstage.ExportSlots(epoch),
	}
}

func checkArchiveHistory(ctx context.Context, tx pgx.Tx) error {
	var mismatch bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
	SELECT FROM app.export_snapshots s JOIN app.subjects u ON u.id=s.owner_id CROSS JOIN app.runtime_control c
	WHERE c.singleton AND s.state='SEALED'
	AND (s.recovery_epoch IS DISTINCT FROM c.recovery_epoch OR u.generation<>s.owner_generation OR u.tombstoned
		OR s.item_count<>(SELECT count(*) FROM app.export_snapshot_items i WHERE i.snapshot_id=s.id))
) OR EXISTS (
	SELECT FROM app.import_workflows w JOIN app.subjects u ON u.id=w.owner_id CROSS JOIN app.runtime_control c
	WHERE c.singleton AND NOT w.closed
	AND (w.recovery_epoch IS DISTINCT FROM c.recovery_epoch OR u.generation<>w.owner_generation OR u.tombstoned)
) OR EXISTS (
	SELECT FROM app.import_memory_receipts r JOIN app.import_workflows w ON w.id=r.workflow_id JOIN app.memories m ON m.id=r.memory_id
	WHERE w.owner_id<>m.owner_id
) OR EXISTS (
	SELECT FROM app.import_file_continuations f JOIN app.import_workflows w ON w.id=f.workflow_id
	WHERE NOT w.closed AND f.activated
)`).Scan(&mismatch)
	if err != nil {
		return errors.New("cannot verify archived library ownership")
	}
	if mismatch {
		return errors.New("archive snapshot or import receipt has inconsistent ownership or epoch")
	}
	return nil
}
