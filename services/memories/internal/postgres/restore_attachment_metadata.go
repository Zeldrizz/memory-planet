package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restoreattachments"
)

func verifyRestoreAttachmentMetadata(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	if err := restoreattachments.VerifyPurges(ctx, tx, stamp); err != nil {
		return err
	}
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
 SELECT 1 FROM app.attachment_slots a FULL JOIN
 (SELECT * FROM `+restoreattachments.CurrentRows+` r WHERE restore_id=$1) r ON r.asset_id=a.id
 LEFT JOIN app.memories m ON m.id=a.memory_id AND m.owner_id=a.owner_id
 LEFT JOIN app.subjects s ON s.id=a.owner_id
 WHERE a.id IS NULL OR r.asset_id IS NULL OR m.id IS NULL OR s.id IS NULL OR
 a.descriptor IS DISTINCT FROM r.response->'result'->'descriptor' OR
 a.state IS DISTINCT FROM r.response->'result'->>'state' OR
 a.terminal IS DISTINCT FROM (r.response->>'terminal')::boolean OR
 a.physical_revision IS DISTINCT FROM (r.response->'result'->>'revision')::bigint OR
 coalesce(a.failure_code,'') IS DISTINCT FROM coalesce(r.response->'result'->>'failure_code','') OR
 jsonb_build_object('asset_id',a.id,'owner_id',a.owner_id,'memory_id',a.memory_id,
 'upload_id',coalesce(a.upload_session_id::text,''),'asset_generation',a.generation,
 'owner_generation',s.generation,'memory_generation',m.lifecycle_generation,'recovery_epoch',$2::text)
 IS DISTINCT FROM r.response->'result'->'fence' OR
 a.owner_generation<>s.generation OR a.memory_generation<>m.lifecycle_generation OR
 ((s.tombstoned OR s.state IN ('DELETING','DELETED') OR m.state IN ('PURGING','PURGED')) AND NOT a.terminal)
 )`, stamp.RestoreID, stamp.Epoch).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("logical attachment coverage or metadata mismatch")
	}
	return nil
}
