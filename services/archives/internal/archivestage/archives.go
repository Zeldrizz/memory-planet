// Package archivestage transfers archive workflows while all destinations are
// closed. Media capacity and object agreement are checked separately.
package archivestage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

func Copy(ctx context.Context, dsn, set string, catalogue *shards.Catalog, directory string) (map[string]uint64, error) {
	if catalogue == nil || catalogue.Service() != "archives" {
		return nil, errors.New("Archives staging requires an Archives catalogue")
	}
	epoch := catalogue.Epoch()
	return shardstage.Copy(ctx, dsn, set, catalogue, directory, shardstage.Plan{
		Service: "archives",
		Projections: []shardstage.Projection{
			table("owners", "id", "id generation identity_version tombstoned", "t.id", "app.owners t"),
			workflows(epoch),
			table("request_receipts", "owner_id scope key", "owner_id scope key request_hash workflow_id created_at",
				"w.owner_id", "app.request_receipts t JOIN app.workflows w ON w.id=t.workflow_id"),
			exportItems(epoch),
			table("import_sources", "workflow_id", "workflow_id upload_id input verified_bytes verified_sha256",
				"w.owner_id", "app.import_sources t JOIN app.workflows w ON w.id=t.workflow_id"),
			table("import_items", "workflow_id source_key", "workflow_id source_key ordinal source_hash source_snapshot state memory_id error_code payload_erased applied_round",
				"w.owner_id", "app.import_items t JOIN app.workflows w ON w.id=t.workflow_id"),
			importFiles(epoch),
			accountDeletions(epoch),
			table("audit_events", "id", "id owner_id actor_id action entity_type entity_id entity_version safe_details created_at correlation_id",
				"t.owner_id", "app.audit_events t"),
		},
		BeforeCopy: func(ctx context.Context, source pgx.Tx, _ map[string]pgx.Tx) error {
			return verifySource(ctx, source)
		},
	})
}

func table(name, keys, columns, owner, from string) shardstage.Projection {
	return shardstage.Projection{
		Table:  shardstage.Table{Schema: "app", Name: name, Key: strings.Fields(keys), Columns: strings.Fields(columns)},
		Source: "SELECT " + shardstage.Destination(owner) + ",to_jsonb(t) FROM " + from,
	}
}

func workflows(epoch string) shardstage.Projection {
	p := table("workflows", "id", `
		id owner_id kind generation owner_generation recovery_epoch state closed admitted phase
		snapshot_at snapshot_revision snapshot_count library checkpoint reservation_bytes counts validation output error_code
		version lease_token lease_until attempts available_at cleanup_complete expires_at created_at updated_at reports_retained
		apply_round correlation_id result_bytes result_sha256`, "t.owner_id", "app.workflows t")
	p.Source = `SELECT ` + shardstage.Destination("t.owner_id") + `, to_jsonb(t) || jsonb_build_object(
		'recovery_epoch',CASE WHEN t.recovery_epoch=c.recovery_epoch THEN $2::uuid ELSE t.recovery_epoch END,
		'lease_token',NULL,'lease_until',NULL
	) FROM app.workflows t CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Parameters = []any{epoch}
	return p
}

func exportItems(epoch string) shardstage.Projection {
	p := table("export_items", "workflow_id ordinal", "workflow_id ordinal memory_id item slots", "w.owner_id", "")
	p.Source = `SELECT ` + shardstage.Destination("w.owner_id") + `, jsonb_build_object(
		'record',to_jsonb(t),'owner',w.owner_id,'memory',t.memory_id,
		'source_epoch',c.recovery_epoch,'active',NOT w.closed AND w.phase IN ('ESTIMATE','RESERVE','EXPORT')
	)
	FROM app.export_items t JOIN app.workflows w ON w.id=t.workflow_id
	CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Transform = shardstage.ExportSlots(epoch)
	return p
}

func accountDeletions(epoch string) shardstage.Projection {
	p := table("account_deletions", "workflow_id", "workflow_id owner_id generation recovery_epoch journal_reference completed_at", "t.owner_id", "")
	p.Source = `SELECT ` + shardstage.Destination("t.owner_id") + `, to_jsonb(t) || jsonb_build_object(
		'recovery_epoch',CASE WHEN t.recovery_epoch=c.recovery_epoch THEN $2::uuid ELSE t.recovery_epoch END
	) FROM app.account_deletions t CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Parameters = []any{epoch}
	return p
}

func verifySource(ctx context.Context, tx pgx.Tx) error {
	var inconsistent bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
	SELECT FROM app.workflows w JOIN app.owners o ON o.id=w.owner_id
	CROSS JOIN app.runtime_control c
	WHERE c.singleton AND (
		(NOT w.cleanup_complete AND w.recovery_epoch IS DISTINCT FROM c.recovery_epoch)
		OR (NOT w.closed AND (o.tombstoned OR w.owner_generation<>o.generation))
		OR ((w.lease_token IS NULL)<>(w.lease_until IS NULL))
		OR (w.kind='EXPORT' AND NOT w.closed AND w.state='READY'
			AND (NOT w.admitted OR w.output IS NULL OR w.output->>'ready' IS DISTINCT FROM 'true'
				OR w.output->>'bytes' IS DISTINCT FROM w.result_bytes::text
				OR w.output->>'sha256' IS DISTINCT FROM w.result_sha256))
		OR (w.kind='IMPORT' AND NOT w.closed AND
			(NOT EXISTS(SELECT FROM app.import_sources s WHERE s.workflow_id=w.id)))
	)
) OR EXISTS (
	SELECT FROM app.request_receipts r JOIN app.workflows w ON w.id=r.workflow_id WHERE r.owner_id<>w.owner_id
) OR EXISTS (
	SELECT FROM app.audit_events WHERE actor_id IS NOT NULL AND actor_id<>owner_id
) OR EXISTS (
	SELECT FROM app.export_items i JOIN app.workflows w ON w.id=i.workflow_id
	WHERE w.kind<>'EXPORT' OR (NOT w.closed AND w.phase IN ('ESTIMATE','RESERVE','EXPORT') AND jsonb_typeof(i.slots)<>'array')
) OR EXISTS (
	SELECT FROM app.import_items i JOIN app.workflows w ON w.id=i.workflow_id WHERE w.kind<>'IMPORT'
) OR EXISTS (
	SELECT FROM app.import_item_files f JOIN app.import_items i ON i.workflow_id=f.workflow_id AND i.source_key=f.item_key
	JOIN app.workflows w ON w.id=f.workflow_id
	WHERE f.memory_id IS DISTINCT FROM i.memory_id
	OR (NOT f.stored AND NOT w.closed AND w.state IN ('APPLYING','PARTIAL') AND (
		f.preparation#>>'{import,id}' IS DISTINCT FROM w.id::text
		OR f.preparation#>>'{import,item_key}' IS DISTINCT FROM f.item_key::text
		OR f.preparation#>>'{import,file_key}' IS DISTINCT FROM f.file_key::text
		OR f.preparation#>>'{import,generation}' IS DISTINCT FROM w.generation::text
	))
) OR EXISTS (
	SELECT FROM app.import_file_continuations f JOIN app.workflows w ON w.id=f.workflow_id
	WHERE NOT w.closed AND f.activated
)`).Scan(&inconsistent)
	if err != nil {
		return errors.New("cannot verify frozen archive history")
	}
	if inconsistent {
		return errors.New("archive history has inconsistent workflow, owner, receipt or snapshot")
	}
	return nil
}

func importFiles(epoch string) shardstage.Projection {
	p := table("import_item_files", "workflow_id item_key file_key", "workflow_id item_key file_key upload_id asset_id memory_id preparation stored",
		"w.owner_id", "")
	p.Source = `SELECT ` + shardstage.Destination("w.owner_id") + `,jsonb_build_object(
		'id',t.upload_id,'owner',w.owner_id,'asset',t.asset_id,'memory',t.memory_id,
		'source_epoch',c.recovery_epoch,
		'active',NOT t.stored AND NOT w.closed AND w.state IN ('APPLYING','PARTIAL'),
		'record',to_jsonb(t)
	) FROM app.import_item_files t JOIN app.workflows w ON w.id=t.workflow_id
	CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Transform = func(raw json.RawMessage) (json.RawMessage, error) {
		return shardstage.RewriteUploadPreparation(raw, epoch, nil)
	}
	return p
}
