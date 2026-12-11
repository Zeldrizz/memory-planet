package events

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

func VerifyRestoreActivation(ctx context.Context, tx pgx.Tx, owner string, p wire.ActivationPlan) error {
	var receipt wire.EventRecovery
	var broker wire.BrokerReceipt
	if err := tx.QueryRow(ctx, `SELECT record FROM runtime.restore_event_checkpoints WHERE restore_id=$1`, p.Stamp.RestoreID).
		Scan(&receipt); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT proof FROM runtime.restore_broker WHERE restore_id=$1`, p.Stamp.RestoreID).
		Scan(&broker); err != nil {
		return err
	}
	checkpoint, err := checkpointForPrimary(ctx, tx, owner, p.Events)
	if err != nil {
		return err
	}
	expected := wire.EventRecovery{Stamp: p.Stamp, Owner: owner, Checkpoint: checkpoint}
	if receipt != expected || broker != p.Broker {
		return errors.New("final event agreement differs")
	}
	if _, err := VerifyRestoreCheckpoint(ctx, tx, expected); err != nil {
		return err
	}
	return AcknowledgeRestoreBroker(ctx, tx, expected, p.Events, p.Broker)
}
