package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/replication"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

// ExportReplicationInventory produces one primary's verified receipt section.
// It runs against the closed point selected for restore, never an open primary.
// A missing receipt invalidates the section before its final record is written.
func ExportReplicationInventory(ctx context.Context, catalog *shards.Catalog, directory, shard, setID string, output io.Writer) error {
	if catalog == nil || catalog.Service() != "media" || !replication.UUID(setID) {
		return errors.New("Media migration catalogue and recovery set ID required")
	}
	dsn, err := shards.EndpointDSN(catalog, directory, shard)
	if err != nil {
		return err
	}
	conn, err := shards.OpenMigration(ctx, dsn, "media")
	if err != nil {
		return err
	}
	cleanup := func(fn func(context.Context) error) {
		closeContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = fn(closeContext)
	}
	defer cleanup(conn.Close)
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer cleanup(tx.Rollback)
	if _, err = tx.Exec(ctx, `SET LOCAL ROLE mp_media_owner`); err != nil {
		return err
	}
	// The caller bounds the export deadline. The write barrier stays pinned while
	// the inventory runs, so opening the same database cannot race the export.
	if _, err = tx.Exec(ctx, `SET LOCAL statement_timeout = '0'`); err != nil {
		return err
	}
	header := recoveryset.MediaHeader{SetID: setID, SourceEpoch: catalog.Epoch(), ShardID: shard}
	err = tx.QueryRow(ctx, `SELECT b.database_id::text,t.replica_id::text,t.source_bucket,t.target_bucket
FROM runtime.recovery_barrier b CROSS JOIN runtime.shard_identity s
CROSS JOIN app.object_replication_target t JOIN app.object_replication_progress p ON p.replica_id=t.replica_id
WHERE b.singleton AND b.phase='FROZEN' AND b.recovery_set_id=$1
  AND s.singleton AND s.service='media' AND s.shard_id=$2 AND s.recovery_epoch=$3
  AND t.singleton AND t.recovery_epoch=$3 AND t.phase='READY' AND p.complete
FOR SHARE OF b,s,t,p`, setID, shard, catalog.Epoch()).Scan(&header.DatabaseID, &header.ReplicaID, &header.Source, &header.Replica)
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.New("Media primary must match the frozen set and finish its initial copy")
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	if err = encoder.Encode(recoveryset.InventoryRecord{Kind: "header", Header: &header}); err != nil {
		return err
	}
	var totals recoveryset.MediaTotals
	err = exportMediaObjects(ctx, tx, header, encoder, &totals)
	if err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	return encoder.Encode(recoveryset.InventoryRecord{Kind: "end", Totals: &totals})
}

func exportMediaObjects(ctx context.Context, tx pgx.Tx, header recoveryset.MediaHeader, encoder *json.Encoder, totals *recoveryset.MediaTotals) error {
	// This matches storage restoration's eligibility and checks the current
	// original key and recorded digest before accepting a previously read copy.
	rows, err := tx.Query(ctx, `SELECT b.id::text,coalesce(j.version_id,''),coalesce(b.sha256,''),coalesce(b.actual_bytes,0)
FROM app.blob_objects b LEFT JOIN app.object_replication_jobs j
  ON j.blob_id=b.id AND j.owner_id=b.owner_id AND j.recovery_epoch=b.recovery_epoch
  AND j.object_key=b.object_key AND j.bytes=b.actual_bytes AND j.sha256=b.sha256
  AND j.replica_id=$1 AND j.recovery_epoch=$2 AND j.state='COPIED' AND j.copied_at IS NOT NULL
  AND b.health='HEALTHY'
WHERE (
  b.state='AVAILABLE' OR (b.state='RETIRED' AND b.health='HEALTHY' AND b.sha256 IS NOT NULL AND b.actual_bytes IS NOT NULL)
) AND `+restoreBlobEligible+`
ORDER BY b.id`, header.ReplicaID, header.SourceEpoch)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var object recoveryset.MediaObject
		if err := rows.Scan(&object.BlobID, &object.VersionID, &object.SHA256, &object.Bytes); err != nil {
			return err
		}
		if !object.Valid() || !totals.Add(recoveryset.MediaTotals{Count: 1, Bytes: object.Bytes}) {
			return errors.New("required Media object is missing a matching replica receipt")
		}
		if err = encoder.Encode(recoveryset.InventoryRecord{Kind: "object", Object: &object}); err != nil {
			return err
		}
	}
	return rows.Err()
}
