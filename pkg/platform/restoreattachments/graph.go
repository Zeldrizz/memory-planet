package restoreattachments

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

func FinalGraph(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	peer *wire.AttachmentGraph,
) (wire.AttachmentGraph, error) {
	graph, err := wire.NewAttachmentGraph(stamp)
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT asset_id::text,request_hash,response FROM `+CurrentRows+` r WHERE restore_id=$1 ORDER BY asset_id`,
		stamp.RestoreID,
	)
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	for rows.Next() {
		var id, hash string
		var result wire.AttachmentResolution
		if err = rows.Scan(&id, &hash, &result); err == nil {
			err = graph.Add(id, hash, result)
		}
		if err == nil && result.Terminal && result.Result.State != "PURGED" {
			err = errors.New("terminal attachment cleanup incomplete")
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
		return out, errors.New("terminal cleanup graphs disagree")
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_attachment_purge_graph(restore_id,proof) VALUES($1,$2) ON CONFLICT(restore_id) DO UPDATE SET proof=excluded.proof WHERE app.restore_attachment_purge_graph.proof=excluded.proof`,
		stamp.RestoreID,
		out,
	)
	if err == nil && tag.RowsAffected() != 1 {
		err = errors.New("terminal cleanup graph changed")
	}
	return out, err
}
