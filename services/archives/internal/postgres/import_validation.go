package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) StageImportPage(
	ctx context.Context,
	j workflow.Lease,
	items []format.Item,
	after int64,
) error {
	if j.Kind != "IMPORT" || j.Phase != "IMPORT_VALIDATE" || len(items) < 1 || len(items) > 25 || after < 0 ||
		after+int64(len(items)) > format.MaxMemories {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, err := s.lockLease(ctx, tx, j)
		if err != nil {
			return err
		}
		if after > current.Checkpoint {
			return fault.New("state_conflict")
		}
		size := 0
		for i, item := range items {
			raw, err := json.Marshal(item)
			if err != nil {
				return err
			}
			size += len(raw)
			if size > 2<<20 || !workflow.ValidID(item.Key) {
				return fault.New("invalid_archive")
			}
			sum := sha256.Sum256(raw)
			ordinal := after + int64(i) + 1
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.import_items(workflow_id,source_key,ordinal,source_snapshot,source_hash)
                VALUES($1,$2,$3,$4,$5) ON CONFLICT(workflow_id,source_key) DO NOTHING`,
				j.ID,
				item.Key,
				ordinal,
				raw,
				sum[:],
			); err != nil {
				return err
			}
			var storedOrdinal int64
			var previous []byte
			if err = tx.QueryRow(ctx, `SELECT ordinal,source_hash FROM app.import_items WHERE workflow_id=$1 AND source_key=$2`, j.ID, item.Key).
				Scan(&storedOrdinal, &previous); err != nil {
				return err
			}
			if storedOrdinal != ordinal || !bytes.Equal(sum[:], previous) {
				return fault.New("idempotency_conflict")
			}
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET checkpoint=greatest(checkpoint,$2),updated_at=now() WHERE id=$1`,
			j.ID,
			after+int64(len(items)),
		)
		return err
	})
}

func (s *Store) ImportValidated(
	ctx context.Context,
	j workflow.Lease,
	report format.Report,
	library format.Library,
	status identity.AccountStatus,
) error {
	if j.Kind != "IMPORT" || j.Phase != "IMPORT_VALIDATE" || report.Header.Validate() != nil ||
		library.Validate() != nil ||
		report.Memories < 0 ||
		report.Memories > format.MaxMemories ||
		report.Files < 0 ||
		report.Files > format.MaxFiles ||
		report.Bytes < 0 ||
		report.Bytes > format.MaxExpandedBytes {
		return fault.New("invalid_archive")
	}
	raw, err := json.Marshal(library)
	if err != nil {
		return err
	}
	if len(raw) > 16<<20 {
		return fault.New("invalid_archive")
	}
	counts, err := json.Marshal(
		map[string]int64{
			"memories":               int64(report.Memories),
			"files":                  int64(report.Files),
			"original_bytes":         report.Bytes,
			"required_library_bytes": report.ReservationBytes,
		},
	)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if status.ID != j.OwnerID || status.Generation != j.OwnerGeneration {
			return fault.New("state_conflict")
		}
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		current, err := s.lockLease(ctx, tx, j)
		if err != nil {
			return err
		}
		var count int64
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_items WHERE workflow_id=$1`, j.ID).
			Scan(&count); err != nil {
			return err
		}
		if count != int64(report.Memories) || current.Checkpoint != count {
			return fault.New("state_conflict")
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET state='READY_TO_APPLY',phase='IMPORT_READY',library=$2,counts=$3,
            validation='{"integrity_verified":true,"sharing":"PRIVATE","originals_preserved":true}',
            version=version+1,expires_at=clock_timestamp()+interval '24 hours',lease_token=NULL,lease_until=NULL,attempts=0,updated_at=now() WHERE id=$1`,
			j.ID,
			raw,
			counts,
		)
		return err
	})
}
