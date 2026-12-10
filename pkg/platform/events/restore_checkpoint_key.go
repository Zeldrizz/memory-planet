package events

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

func checkpointForPrimary(ctx context.Context, tx pgx.Tx, owner string, p wire.BrokerPlan) (wire.EventCheckpoint, error) {
	key := owner
	if p.Sharded {
		var shard string
		if err := tx.QueryRow(ctx, `SELECT shard_id FROM runtime.shard_identity WHERE singleton AND service=$1`, owner).
			Scan(&shard); err != nil {
			return wire.EventCheckpoint{}, err
		}
		key += "/" + shard
	}
	checkpoint, ok := p.Checkpoints[key]
	if !ok {
		return wire.EventCheckpoint{}, errors.New("missing broker checkpoint for local primary")
	}
	return checkpoint, nil
}
