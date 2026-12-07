// Package restoreattachments validates monotonic completion of offline cleanup.
package restoreattachments

import (
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// CurrentRows overlays only separately authenticated purge completions. The
// original graph remains immutable for account, import and quota agreements.
const CurrentRows = `(SELECT r.restore_id,r.asset_id,r.request_hash,coalesce(p.response,r.response) AS response FROM app.restore_attachments r LEFT JOIN app.restore_attachment_purges p ON p.restore_id=r.restore_id AND p.asset_id=r.asset_id)`

func CheckPurge(ctx context.Context, tx pgx.Tx, stamp wire.Stamp, p wire.AttachmentPurge) (bool, error) {
	if stamp != p.Resolution.Stamp {
		return false, errors.New("purge restore stamp changed")
	}
	var previous wire.AttachmentResolution
	if err := tx.QueryRow(ctx, `SELECT response FROM app.restore_attachments WHERE restore_id=$1 AND asset_id=$2`, stamp.RestoreID, p.Resolution.Result.Fence.AssetID).
		Scan(&previous); err != nil {
		return false, err
	}
	expected, err := wire.NewAttachmentPurge(previous)
	if err != nil {
		return false, err
	}
	if !reflect.DeepEqual(expected, p) {
		return false, errors.New("purge does not follow the admitted terminal fence")
	}
	var saved wire.AttachmentResolution
	var hash string
	err = tx.QueryRow(ctx, `SELECT previous_hash,response FROM app.restore_attachment_purges WHERE restore_id=$1 AND asset_id=$2`, stamp.RestoreID, p.Resolution.Result.Fence.AssetID).
		Scan(&hash, &saved)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if hash != p.PreviousSHA256 || !reflect.DeepEqual(saved, p.Resolution) {
		return false, errors.New("purge receipt changed")
	}
	return true, nil
}
func SavePurge(ctx context.Context, tx pgx.Tx, p wire.AttachmentPurge) error {
	_, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_attachment_purges(restore_id,asset_id,previous_hash,response) VALUES($1,$2,$3,$4) ON CONFLICT(restore_id,asset_id) DO NOTHING`,
		p.Resolution.Stamp.RestoreID,
		p.Resolution.Result.Fence.AssetID,
		p.PreviousSHA256,
		p.Resolution,
	)
	return err
}
func VerifyPurges(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	rows, err := tx.Query(
		ctx,
		`SELECT p.previous_hash,p.response,r.response FROM app.restore_attachment_purges p JOIN app.restore_attachments r USING(restore_id,asset_id) WHERE p.restore_id=$1 ORDER BY p.asset_id`,
		stamp.RestoreID,
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var p wire.AttachmentPurge
		var previous wire.AttachmentResolution
		if err = rows.Scan(&p.PreviousSHA256, &p.Resolution, &previous); err != nil {
			return err
		}
		expected, err := wire.NewAttachmentPurge(previous)
		if err != nil {
			return err
		}
		if p.Resolution.Stamp != stamp || !reflect.DeepEqual(expected, p) {
			return errors.New("invalid terminal completion overlay")
		}
	}
	return rows.Err()
}
