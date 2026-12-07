package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// Source recovery pins belong to the source storage namespace. Release only
// their restored local copies, retaining inventory and digest as provenance.
func reconcileRestoreSourcePins(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime.recovery_pin_sets s WHERE s.state='ACTIVE' AND
 s.recovery_set_id=$1 AND s.epoch<>$2) OR EXISTS(
 SELECT 1 FROM runtime.recovery_pin_objects p JOIN runtime.recovery_pin_sets s USING(recovery_set_id)
 JOIN app.blob_objects b ON b.id=p.blob_id LEFT JOIN app.restore_objects r ON r.blob_id=b.id AND r.restore_id=$3
 WHERE s.state='ACTIVE' AND (p.object_key LIKE 'restore/'||$3::uuid::text||'/%'
 OR (b.state<>'DELETED' AND (r.blob_id IS NULL OR r.verified_at IS NULL OR r.source_key<>p.object_key
 OR r.bytes<>p.bytes OR r.sha256<>p.sha256 OR b.object_key<>r.target_key OR b.recovery_epoch<>$4))))`, stamp.SnapshotID, stamp.SnapshotEpoch, stamp.RestoreID, stamp.Epoch).
		Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("source recovery pin does not match isolated restore inventory")
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_source_pin_sets(restore_id,recovery_set_id,stamp,source_epoch,object_count,inventory_sha256)
 SELECT $1,s.recovery_set_id,$2,s.epoch,(SELECT count(*) FROM runtime.recovery_pin_objects p WHERE p.recovery_set_id=s.recovery_set_id),
 `+sourcePinDigest+` FROM runtime.recovery_pin_sets s WHERE s.state='ACTIVE' ON CONFLICT DO NOTHING`,
		stamp.RestoreID,
		stamp,
	)
	if err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE runtime.recovery_pin_sets s SET state='RELEASED',released_at=coalesce(released_at,now())
 FROM app.restore_source_pin_sets r WHERE r.restore_id=$1 AND s.recovery_set_id=r.recovery_set_id AND s.epoch=r.source_epoch`,
		stamp.RestoreID,
	)
	if err != nil {
		return err
	}
	return verifyRestoreSourcePins(ctx, tx, stamp)
}

const sourcePinDigest = `(SELECT encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(p.blob_id,p.object_key,p.bytes,p.sha256) ORDER BY p.blob_id),'[]'::jsonb)::text,'UTF8')),'hex')
 FROM runtime.recovery_pin_objects p WHERE p.recovery_set_id=s.recovery_set_id)`

func verifyRestoreSourcePins(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime.recovery_pin_sets WHERE state='ACTIVE') OR EXISTS(
 SELECT 1 FROM app.restore_source_pin_sets r LEFT JOIN runtime.recovery_pin_sets s USING(recovery_set_id)
 WHERE r.restore_id=$1 AND (r.stamp IS DISTINCT FROM $2::jsonb OR s.recovery_set_id IS NULL OR s.epoch<>r.source_epoch
 OR s.state<>'RELEASED' OR s.released_at IS NULL
 OR r.object_count<>(SELECT count(*) FROM runtime.recovery_pin_objects p WHERE p.recovery_set_id=s.recovery_set_id)
 OR r.inventory_sha256<>`+sourcePinDigest+`))`, stamp.RestoreID, stamp).
		Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("restored source pin lineage changed")
	}
	return nil
}
