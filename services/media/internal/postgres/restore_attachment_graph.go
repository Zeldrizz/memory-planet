package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// VerifyRestoreAttachmentGraph revalidates local metadata even after a prior
// acknowledgment. An unmatched physical asset is inconsistent ownership, never
// permission to discard an object or to fabricate a logical slot.
func VerifyRestoreAttachmentGraph(
	ctx context.Context,
	tx pgx.Tx,
	peer *wire.AttachmentGraph,
) (wire.AttachmentGraph, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	if err = verifyRestoreAttachmentMetadata(ctx, tx, stamp); err != nil {
		return wire.AttachmentGraph{}, err
	}
	graph, err := wire.NewAttachmentGraph(stamp)
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT asset_id::text,request_hash,response FROM app.restore_attachments WHERE restore_id=$1 ORDER BY asset_id`,
		stamp.RestoreID,
	)
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	for rows.Next() {
		var id, request string
		var raw []byte
		var result wire.AttachmentResolution
		if err = rows.Scan(&id, &request, &raw); err == nil {
			err = json.Unmarshal(raw, &result)
		}
		if err == nil {
			err = graph.Add(id, request, result)
		}
		if err != nil {
			rows.Close()
			return wire.AttachmentGraph{}, err
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	out := graph.Seal()
	if peer == nil {
		return out, nil
	}
	if !peer.Valid() || *peer != out {
		return out, errors.New("attachment graphs disagree")
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return out, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.restore_attachment_graph(restore_id,proof) VALUES($1,$2)
 ON CONFLICT(restore_id) DO UPDATE SET proof=excluded.proof
 WHERE app.restore_attachment_graph.proof=excluded.proof`, stamp.RestoreID, raw)
	if err == nil && tag.RowsAffected() != 1 {
		err = errors.New("previous attachment proof changed")
	}
	return out, err
}
