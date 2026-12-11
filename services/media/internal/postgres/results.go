package postgres

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	event "memoryplanet/contracts/events"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
)

func enqueueResult(ctx context.Context, tx pgx.Tx, id string) error {
	var owner, epoch, state string
	var revision, generation int64
	if err := tx.QueryRow(ctx, `SELECT owner_id::text,recovery_epoch::text,state,revision,generation FROM app.physical_assets WHERE id=$1`, id).
		Scan(&owner, &epoch, &state, &revision, &generation); err != nil {
		return err
	}
	key := "asset-result:" + id + ":" + strconv.FormatInt(revision, 10)
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
        VALUES($1,'ASSET_RESULT','asset',$2,$3,2147483647) ON CONFLICT(dedupe_key) DO NOTHING`,
		owner,
		id,
		key,
	)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	action := "changed"
	if state == "READY" || state == "FAILED" {
		action = strings.ToLower(state)
	}
	payload, _ := json.Marshal(map[string]string{"asset_id": id, "state": state})
	return events.Append(
		ctx,
		tx,
		event.Envelope{
			ID:               uuid.NewString(),
			Type:             "media.asset." + action + ".v1",
			SchemaVersion:    1,
			Producer:         "media",
			AggregateType:    "asset",
			AggregateID:      id,
			AggregateVersion: revision,
			Generation:       generation,
			OwnerID:          owner,
			RecoveryEpoch:    epoch,
			OccurredAt:       time.Now(),
			CorrelationID:    correlation.From(ctx),
			Data:             payload,
		},
	)
}
func (s *Store) PhysicalResult(ctx context.Context, owner, id string) (wire.Result, error) {
	out := wire.Result{Descriptor: wire.Descriptor{Variants: []wire.Variant{}}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var tombstoned bool
		if err := tx.QueryRow(ctx, `SELECT tombstoned FROM app.storage_accounts WHERE owner_id=$1 FOR SHARE`, owner).
			Scan(&tombstoned); err != nil {
			return err
		}
		if tombstoned {
			return fault.New("state_conflict")
		}
		f := &out.Fence
		d := &out.Descriptor
		if err := tx.QueryRow(ctx, `SELECT id::text,upload_id::text,memory_id::text,owner_id::text,generation,memory_generation,
            owner_generation,recovery_epoch::text,revision,state,coalesce(manifest_id::text,''),source_quality,original_available,
            coalesce(failure_code,'') FROM app.physical_assets WHERE id=$1 AND owner_id=$2 AND recovery_epoch=$3
            AND state IN ('VERIFYING','PROCESSING','READY','FAILED') FOR SHARE`, id, owner, s.Epoch).
			Scan(&f.AssetID, &f.UploadID, &f.MemoryID, &f.OwnerID, &f.AssetGeneration, &f.MemoryGeneration, &f.OwnerGeneration,
				&f.RecoveryEpoch, &out.Revision, &out.State, &d.ManifestID, &d.SourceQuality, &d.OriginalAvailable, &out.FailureCode); err != nil {
			return err
		}
		d.Retryable = d.OriginalAvailable
		if d.ManifestID == "" {
			return nil
		}
		rows, err := tx.Query(
			ctx,
			`SELECT id::text,blob_id::text,sha256,role,mime,bytes,width,height,metadata_sanitized
            FROM app.physical_variants WHERE asset_id=$1 AND manifest_id=$2 ORDER BY role,id`,
			id,
			d.ManifestID,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var v wire.Variant
			if err = rows.Scan(
				&v.ID,
				&v.BlobID,
				&v.SHA256,
				&v.Role,
				&v.MIME,
				&v.Bytes,
				&v.Width,
				&v.Height,
				&v.MetadataSanitized,
			); err != nil {
				return err
			}
			d.Variants = append(d.Variants, v)
		}
		return rows.Err()
	})
	return out, err
}
