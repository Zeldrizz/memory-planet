package postgres

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
)

// Recheck owner-local rows after a previous acknowledgment. Source admission
// hashes are immutable; edited display fields are intentionally not restored.
func verifyContinuedImportMemories(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) error {
	rows, err := tx.Query(
		ctx,
		`SELECT result FROM app.restore_import_memories WHERE restore_id=$1 AND workflow_id=$2 ORDER BY source_key`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return err
	}
	checkpoints, err := pgx.CollectRows(rows, pgx.RowTo[wire.ImportMemoryCheckpoint])
	if err != nil {
		return err
	}
	for _, c := range checkpoints {
		var id string
		var generation int64
		var hash []byte
		err = tx.QueryRow(ctx, `SELECT memory_id::text,memory_generation,request_hash FROM app.import_memory_receipts WHERE workflow_id=$1 AND source_key=$2`, w.ID, c.Key).
			Scan(&id, &generation, &hash)
		if c.Outcome == "UNSEEN" {
			if !errors.Is(err, pgx.ErrNoRows) {
				return errors.New("unseen import memory now has an admission")
			}
			var exists bool
			deterministic := uuid.NewSHA1(uuid.MustParse(w.ID), []byte("memory:"+c.Key)).String()
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.memories WHERE id=$1)`, deterministic).
				Scan(&exists); err != nil {
				return err
			}
			if exists {
				return errors.New("unseen memory exists without receipt")
			}
			continue
		}
		if err != nil {
			return err
		}
		if id != c.MemoryID || generation != c.MemoryGeneration ||
			hex.EncodeToString(hash) != c.AdmissionSHA256 {
			return errors.New("import memory admission changed")
		}
		var valid bool
		if err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND lifecycle_generation=$3 AND state=$4 AND version=$5 FROM app.memories WHERE id=$1`, id, w.OwnerID, c.CurrentGeneration, c.CurrentState, c.CurrentVersion).
			Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return errors.New("import memory lifecycle changed")
		}
	}
	return nil
}

func verifyContinuedImportLibrary(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) error {
	rows, err := tx.Query(
		ctx,
		`SELECT record FROM app.restore_import_library WHERE restore_id=$1 AND workflow_id=$2 ORDER BY page_offset`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return err
	}
	checkpoints, err := pgx.CollectRows(rows, pgx.RowTo[wire.ImportLibraryCheckpoint])
	if err != nil {
		return err
	}
	for _, page := range checkpoints {
		for _, c := range page.Nodes {
			table := map[string]string{"category": "access_categories", "tag": "tags", "collection": "collections"}[c.Kind]
			if table == "" {
				return errors.New("unknown import library kind")
			}
			var id string
			var hash []byte
			err = tx.QueryRow(ctx, `SELECT destination_id::text,request_hash FROM app.import_library_receipts WHERE workflow_id=$1 AND kind=$2 AND source_key=$3`, w.ID, c.Kind, c.Key).
				Scan(&id, &hash)
			if c.Outcome == "UNSEEN" {
				if !errors.Is(err, pgx.ErrNoRows) {
					return errors.New("unseen import library node has an admission")
				}
				var exists bool
				deterministic := uuid.NewSHA1(uuid.MustParse(w.ID), []byte(c.Kind+":"+c.Key)).String()
				if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.`+table+` WHERE id=$1)`, deterministic).
					Scan(&exists); err != nil {
					return err
				}
				if exists {
					return errors.New("unseen library node lacks receipt")
				}
				continue
			}
			if err != nil {
				return err
			}
			if id != c.ID || hex.EncodeToString(hash) != c.AdmissionSHA256 {
				return errors.New("import library admission changed")
			}
			var owner string
			err = tx.QueryRow(ctx, `SELECT owner_id::text FROM app.`+table+` WHERE id=$1`, id).Scan(&owner)
			if c.Outcome == "REMOVED" {
				if !errors.Is(err, pgx.ErrNoRows) {
					return errors.New("removed library node reappeared")
				}
				continue
			}
			if err != nil {
				return err
			}
			if c.Outcome != "PRESENT" || owner != w.OwnerID {
				return errors.New("import library owner changed")
			}
		}
	}
	return nil
}
