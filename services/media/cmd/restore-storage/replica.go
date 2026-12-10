package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/restorecli"
)

type replicaEvidence struct {
	recoveryset.VerifyInput
	EvidenceDir string `json:"evidence_dir"`
}

func runReplica(ctx context.Context, path, evidencePath string, timeout time.Duration) error {
	if timeout <= 0 {
		return errors.New("positive replica import deadline required")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var evidence replicaEvidence
	if err := recoveryset.DecodePrivate(evidencePath, &evidence); err != nil {
		return err
	}
	set, err := recoveryset.OpenVerified(evidence.VerifyInput)
	if err != nil {
		return err
	}
	binding := set.MediaBinding()
	err = restorecli.TransactionUntilDeadline(ctx, path, "media", func(tx pgx.Tx, target recovery.RestoreTarget) error {
		// The operator's command deadline covers SQL as well as file IO. The
		// normal interactive SQL statement timeout is too short for this scan.
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '0'"); err != nil {
			return err
		}
		return postgres.AdoptRestoreReplica(ctx, tx, wire.StorageTarget{
			RestoreID: target.ID, SourceBucket: binding.SourceBucket,
			TargetBucket: binding.ReplicaBucket, ReplicaID: binding.ReplicaID,
		}, set, evidence.EvidenceDir)
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(wire.StorageResult{Complete: true})
}
