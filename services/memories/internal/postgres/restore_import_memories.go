package postgres

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// InspectRestoredImportMemory records a checked outcome without creating or
// rewriting content. In particular, a lost Archives acknowledgment cannot
// duplicate a memory, and a removed destination never becomes an unseen item.
func InspectRestoredImportMemory(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportMemoryInspection,
) (wire.ImportMemoryCheckpoint, error) {
	out := wire.ImportMemoryCheckpoint{
		Stamp:         i.Stamp,
		WorkflowID:    i.Request.ID,
		Key:           i.Request.Key,
		RequestSHA256: i.Digest(),
		Outcome:       "UNSEEN",
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !i.Valid() || stamp != i.Stamp {
		return out, errors.New("invalid import inspection")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	if err = inspectImportFence(ctx, tx, i.Request.Workflow); err != nil {
		return out, err
	}
	_, expected, err := importMemoryInputAndHash(i.Request)
	if err != nil {
		return out, err
	}
	out.AdmissionSHA256 = hex.EncodeToString(expected)
	var historical []byte
	err = tx.QueryRow(ctx, `SELECT memory_id::text,memory_generation,request_hash FROM app.import_memory_receipts
 WHERE workflow_id=$1 AND source_key=$2`, i.Request.ID, i.Request.Key).
		Scan(&out.MemoryID, &out.MemoryGeneration, &historical)
	if errors.Is(err, pgx.ErrNoRows) {
		id := uuid.NewSHA1(uuid.MustParse(i.Request.ID), []byte("memory:"+i.Request.Key)).String()
		var orphan bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.memories WHERE id=$1)`, id).
			Scan(&orphan); err != nil {
			return out, err
		}
		if orphan || i.KnownMemoryID != "" {
			return out, errors.New("import memory exists without its admission receipt")
		}
	} else if err != nil {
		return out, err
	} else {
		if !bytes.Equal(historical, expected) || (i.KnownMemoryID != "" && i.KnownMemoryID != out.MemoryID) {
			return out, errors.New("import checkpoint source or destination changed")
		}
		var owner string
		if err = tx.QueryRow(ctx, `SELECT owner_id::text,lifecycle_generation,state,version FROM app.memories WHERE id=$1 FOR UPDATE`, out.MemoryID).
			Scan(&owner, &out.CurrentGeneration, &out.CurrentState, &out.CurrentVersion); err != nil {
			return out, err
		}
		if owner != i.Request.OwnerID || out.CurrentGeneration < out.MemoryGeneration {
			return out, errors.New("import destination ownership or generation mismatch")
		}
		out.Outcome = "REMOVED"
		if (out.CurrentState == "DRAFT" || out.CurrentState == "PUBLISHED") &&
			out.CurrentGeneration == out.MemoryGeneration {
			out.Outcome = "PRESENT"
		}
	}
	result, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_memories(restore_id,workflow_id,source_key,request_hash,result)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(restore_id,workflow_id,source_key) DO UPDATE SET result=excluded.result
 WHERE app.restore_import_memories.request_hash=excluded.request_hash AND app.restore_import_memories.result=excluded.result`,
		stamp.RestoreID,
		i.Request.ID,
		i.Request.Key,
		out.RequestSHA256,
		out,
	)
	if err == nil && result.RowsAffected() != 1 {
		err = errors.New("previous import memory checkpoint changed")
	}
	return out, err
}
