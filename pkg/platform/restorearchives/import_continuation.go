package restorearchives

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
)

// ImportFileRoute resolves a previously activated recovery route. Its request
// hash binds the entire source request, including the destination epoch.
func ImportFileRoute(
	ctx context.Context,
	tx pgx.Tx,
	q archives.ImportFileRequest,
) (uploadID, assetID, admissionEpoch string, blocked bool, err error) {
	suffix := q.ItemKey + ":" + q.FileKey
	namespace, err := uuid.Parse(q.ID)
	if err != nil {
		return "", "", "", false, err
	}
	uploadID = uuid.NewSHA1(namespace, []byte("upload:"+suffix)).String()
	assetID = uuid.NewSHA1(namespace, []byte("asset:"+suffix)).String()
	admissionEpoch = q.RecoveryEpoch
	var c wire.ImportFileContinuation
	err = tx.QueryRow(ctx, `SELECT record FROM app.import_file_continuations
 WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3 AND destination_epoch=$4 AND activated`,
		q.ID, q.ItemKey, q.FileKey, q.RecoveryEpoch).Scan(&c)
	if errors.Is(err, pgx.ErrNoRows) {
		return uploadID, assetID, admissionEpoch, false, nil
	}
	if err != nil {
		return "", "", "", false, err
	}
	raw, err := json.Marshal(q)
	if err != nil {
		return "", "", "", false, err
	}
	if c.Destination() != q.Workflow || c.ItemKey != q.ItemKey || c.FileKey != q.FileKey ||
		c.RequestSHA256 != privacy.HexHash(raw) {
		return "", "", "", false, errors.New("import continuation request changed")
	}
	switch c.Outcome {
	case "UNSEEN", "INTERRUPTED":
	case "RETAINED", "REMOVED":
		blocked = true
	default:
		return "", "", "", false, errors.New("unknown import continuation outcome")
	}
	return c.UploadID, c.AssetID, c.AdmissionEpoch, blocked, nil
}

// ImportFileRequestMatches checks the source request at the epoch that
// admitted it. A planned shard cut changes the fence, not this fingerprint.
func ImportFileRequestMatches(q archives.ImportFileRequest, p uploads.Preparation, requestEpoch string) bool {
	q.RecoveryEpoch = requestEpoch
	raw, err := json.Marshal(q)
	if err != nil {
		return false
	}
	hash := sha256.Sum256(raw)
	return bytes.Equal(p.RequestHash, hash[:])
}

// ImportFilePreparationMatches compares the canonical receipt to an owner's
// preparation. Archives may retain a receipt from before a planned shard cut.
// The caller supplies the original admission epoch from its durable lineage.
func ImportFilePreparationMatches(known *uploads.Preparation, current uploads.Preparation, requestEpoch string) bool {
	if known == nil || reflect.DeepEqual(*known, current) {
		return true
	}
	rebound, err := uploads.RebindPreparation(*known, requestEpoch, current.Fence.RecoveryEpoch)
	return err == nil && reflect.DeepEqual(rebound, current)
}

// StageImportFileContinuation does not activate a workflow or reserve quota.
// Both owners stage the same record after verifying their own checkpoint.
func StageImportFileContinuation(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportFileInspection,
	out wire.ImportFileCheckpoint,
) error {
	uploadID, assetID, _, _, err := ImportFileRoute(ctx, tx, i.Request)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	q := i.Request
	q.RecoveryEpoch = i.Stamp.Epoch
	request, err := json.Marshal(q)
	if err != nil {
		return err
	}
	input := i.Request.File
	inputRaw, err := json.Marshal(
		uploads.Input{Filename: input.Filename, Bytes: input.Bytes, MIME: input.MIME, SHA256: input.SHA256},
	)
	if err != nil {
		return err
	}
	c := wire.ImportFileContinuation{InputSHA256: privacy.HexHash(inputRaw),
		Stamp:            i.Stamp,
		Workflow:         i.Request.Workflow,
		ItemKey:          i.Request.ItemKey,
		FileKey:          i.Request.FileKey,
		InspectionSHA256: i.Digest(),
		CheckpointSHA256: privacy.HexHash(raw),
		Outcome:          out.Outcome,
		OriginalUploadID: uploadID,
		OriginalAssetID:  assetID,
		UploadID:         uploadID,
		AssetID:          assetID,
		AdmissionEpoch:   i.Stamp.Epoch,
		RequestSHA256:    privacy.HexHash(request),
	}
	if out.Historical != nil && (out.Outcome == "RETAINED" || out.Outcome == "REMOVED") {
		c.AdmissionEpoch = out.Historical.Fence.RecoveryEpoch
	}
	if out.Outcome == "INTERRUPTED" {
		namespace, err := uuid.Parse(i.Stamp.RestoreID)
		if err != nil {
			return err
		}
		suffix := i.Request.ID + ":" + i.Request.ItemKey + ":" + i.Request.FileKey
		c.UploadID = uuid.NewSHA1(namespace, []byte("upload:"+suffix)).String()
		c.AssetID = uuid.NewSHA1(namespace, []byte("asset:"+suffix)).String()
	}
	switch out.Outcome {
	case "UNSEEN", "RETAINED", "REMOVED", "INTERRUPTED":
	default:
		return errors.New("unknown import continuation outcome")
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.import_file_continuations(restore_id,workflow_id,item_key,file_key,destination_epoch,record)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(restore_id,workflow_id,item_key,file_key) DO UPDATE SET record=excluded.record
 WHERE app.import_file_continuations.record=excluded.record`,
		i.Stamp.RestoreID,
		i.Request.ID,
		i.Request.ItemKey,
		i.Request.FileKey,
		i.Stamp.Epoch,
		c,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("import continuation changed")
	}
	return err
}
