package storagecheck

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type exportCheckpoint struct {
	id, owner, epoch              string
	generation, ownerGeneration   int64
	total, revision, cursor, rows int64
	at                            time.Time
	library, prefix               []byte
}

func compareExportSnapshots(ctx context.Context, archives, memories Target) error {
	if memories.Catalogue == nil || memories.Catalogue.Service() != "memories" ||
		memories.Catalogue.Epoch() != archives.Catalogue.Epoch() {
		return errors.New("closed Memories catalogue in archive epoch required")
	}
	if err := checkPlacement(ctx, memories, "export_snapshots"); err != nil {
		return err
	}
	pairs, buckets := pairBuckets(archives.Catalogue, memories.Catalogue)
	for _, pair := range pairs {
		if err := archives.read(ctx, pair.memories, func(left pgx.Tx, _ []int32) error {
			return memories.read(ctx, pair.media, func(right pgx.Tx, _ []int32) error {
				return compareExportPages(ctx, left, right, buckets[pair])
			})
		}); err != nil {
			return err
		}
	}
	return nil
}

// Hash a bounded page prefix on each primary, so the closed comparison never
// holds the entire frozen archive or any binary payload in memory.
func compareExportPages(ctx context.Context, archives, memories pgx.Tx, buckets []int32) error {
	list, err := archives.Query(ctx, `
SELECT w.id::text,w.owner_id::text,w.generation,w.owner_generation,w.recovery_epoch::text,
       w.snapshot_count,w.snapshot_revision,w.snapshot_at,w.checkpoint,sha256(convert_to(w.library::text,'UTF8')),
       coalesce(p.digest,sha256(''::bytea)),p.rows
FROM app.workflows w CROSS JOIN LATERAL (
    SELECT sha256(convert_to(string_agg(encode(sha256(convert_to(jsonb_build_array(
       i.ordinal,i.memory_id,i.item,i.slots)::text,'UTF8')),'hex'),'' ORDER BY i.ordinal),'UTF8')) AS digest,
       count(*) AS rows
    FROM app.export_items i WHERE i.workflow_id=w.id
) p
WHERE runtime.owner_bucket(w.owner_id)=ANY($1::int[]) AND w.kind='EXPORT' AND NOT w.closed
  AND w.phase IN ('ESTIMATE','RESERVE','EXPORT')
ORDER BY w.id`, buckets)
	if err != nil {
		return errors.New("cannot read staged Archives snapshot checkpoints")
	}
	defer list.Close()
	for list.Next() {
		var s exportCheckpoint
		if err := list.Scan(&s.id, &s.owner, &s.generation, &s.ownerGeneration, &s.epoch, &s.total, &s.revision, &s.at, &s.cursor,
			&s.library, &s.prefix, &s.rows); err != nil || s.rows != s.cursor || s.cursor < 0 || s.cursor > s.total {
			return errors.New("invalid staged export checkpoint")
		}
		var same bool
		var digest []byte
		err := memories.QueryRow(ctx, `
SELECT s.state='SEALED' AND s.owner_id=$2 AND s.generation=$3 AND s.owner_generation=$4 AND s.recovery_epoch=$5
    AND s.item_count=$6 AND s.source_revision=$7 AND s.snapshot_at=$8
    AND sha256(convert_to(s.library::text,'UTF8'))=$9
    AND (SELECT count(*) FROM app.export_snapshot_items i WHERE i.snapshot_id=s.id)=$6,
    coalesce(p.digest,sha256(''::bytea))
FROM app.export_snapshots s CROSS JOIN LATERAL (
    SELECT sha256(convert_to(string_agg(encode(sha256(convert_to(jsonb_build_array(
      i.ordinal,i.memory_id,i.item,i.slots)::text,'UTF8')),'hex'),'' ORDER BY i.ordinal),'UTF8')) AS digest
    FROM app.export_snapshot_items i WHERE i.snapshot_id=s.id AND i.ordinal<=$10
) p WHERE s.id=$1`, s.id, s.owner, s.generation, s.ownerGeneration, s.epoch, s.total, s.revision, s.at, s.library, s.cursor).
			Scan(&same, &digest)
		if err != nil || !same || !bytes.Equal(digest, s.prefix) {
			return fmt.Errorf("archive %s differs from the sealed Memories snapshot or copied prefix", s.id)
		}
	}
	return list.Err()
}
