package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

func (s *Store) ImportMemory(
	ctx context.Context,
	q wire.ImportMemoryRequest,
	status identity.AccountStatus,
) (wire.ImportMemoryReceipt, error) {
	out := wire.ImportMemoryReceipt{Workflow: q.Workflow, Key: q.Key, MemoryGeneration: 1}
	// Revalidate at the owned persistence boundary as callers also include
	// migration tooling. The payload never contains destination category IDs.
	in, hash, err := importMemoryInputAndHash(q)
	if err != nil {
		return out, err
	}
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockImport(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		var previous []byte
		err := tx.QueryRow(ctx, `SELECT memory_id::text,memory_generation,request_hash
            FROM app.import_memory_receipts WHERE workflow_id=$1 AND source_key=$2`, q.ID, q.Key).
			Scan(&out.MemoryID, &out.MemoryGeneration, &previous)
		if err == nil {
			if !bytes.Equal(previous, hash[:]) {
				return fault.New("idempotency_conflict")
			}
			var live bool
			if err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND state IN('DRAFT','PUBLISHED') AND lifecycle_generation=$3
                FROM app.memories WHERE id=$1 FOR UPDATE`, out.MemoryID, q.OwnerID, out.MemoryGeneration).
				Scan(&live); err != nil {
				return err
			}
			if !live {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var count int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_memory_receipts WHERE workflow_id=$1`, q.ID).
			Scan(&count); err != nil {
			return err
		}
		if count >= 100000 {
			return fault.New("archive_memory_limit")
		}
		// Importing a category never imports its audience. Every new memory
		// begins as a draft in this owner's permanent private category.
		if err = tx.QueryRow(ctx, `SELECT id::text FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, q.OwnerID).
			Scan(&in.CategoryID); err != nil {
			return err
		}
		in.TagIDs, err = importReferences(ctx, tx, q.ID, "tag", q.Tags)
		if err != nil {
			return err
		}
		in.CollectionIDs, err = importReferences(ctx, tx, q.ID, "collection", q.Collections)
		if err != nil {
			return err
		}
		if err = in.Validate(); err != nil {
			return err
		}
		out.MemoryID = uuid.NewSHA1(uuid.MustParse(q.ID), []byte("memory:"+q.Key)).String()
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.memories(id,owner_id,access_category_id,created_by) VALUES($1,$2,$3,$2)`,
			out.MemoryID,
			q.OwnerID,
			in.CategoryID,
		); err != nil {
			return err
		}
		if err = saveMemoryInput(ctx, tx, q.OwnerID, out.MemoryID, in, false); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.import_memory_receipts(workflow_id,source_key,request_hash,memory_id,memory_generation)
            VALUES($1,$2,$3,$4,1)`,
			q.ID,
			q.Key,
			hash[:],
			out.MemoryID,
		); err != nil {
			return err
		}
		return audit(ctx, tx, q.OwnerID, "memory.imported", "memory", out.MemoryID, 1)
	})
	return out, err
}

func importReferences(
	ctx context.Context,
	tx pgx.Tx,
	workflow, kind string,
	keys []string,
) ([]string, error) {
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		var id string
		if err := tx.QueryRow(ctx, `SELECT destination_id::text FROM app.import_library_receipts
            WHERE workflow_id=$1 AND kind=$2 AND source_key=$3`, workflow, kind, key).Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

// Share exactly the same canonical source checksum between runtime admission
// and offline reconciliation; edited destination content is never re-hashed.
func importMemoryInputAndHash(q wire.ImportMemoryRequest) (memory.Input, []byte, error) {
	in, err := imports.MemoryInput(q)
	if err != nil {
		return in, nil, err
	}
	raw, err := json.Marshal(struct {
		Input             memory.Input
		Tags, Collections []string
	}{in, q.Tags, q.Collections})
	if err != nil {
		return in, nil, err
	}
	sum := sha256.Sum256(raw)
	return in, sum[:], nil
}
