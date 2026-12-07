package restorearchives

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
)

func ImportFilesProof(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) (count int64, digest string, err error) {
	h := sha256.New()
	enc := json.NewEncoder(h)
	rows, err := tx.Query(
		ctx,
		`SELECT item_key::text,file_key::text,record FROM app.import_file_continuations WHERE restore_id=$1 AND workflow_id=$2 AND activated ORDER BY item_key,file_key`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	for rows.Next() {
		var item, file string
		var c wire.ImportFileContinuation
		if err = rows.Scan(&item, &file, &c); err != nil {
			return 0, "", err
		}
		if c.Stamp != stamp || c.Workflow != w || c.ItemKey != item || c.FileKey != file {
			return 0, "", errors.New("import file continuation proof mismatch")
		}
		if err = enc.Encode(c); err != nil {
			return 0, "", err
		}
		count++
	}
	return count, hex.EncodeToString(h.Sum(nil)), rows.Err()
}

func ImportLibraryProof(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) (count int64, digest string, err error) {
	h := sha256.New()
	enc := json.NewEncoder(h)
	rows, err := tx.Query(
		ctx,
		`SELECT page_offset,request_hash,record FROM app.restore_import_library WHERE restore_id=$1 AND workflow_id=$2 ORDER BY page_offset`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	total, offset := -1, 0
	libraryHash := ""
	for rows.Next() {
		var index int
		var request string
		var c wire.ImportLibraryCheckpoint
		if err = rows.Scan(&index, &request, &c); err != nil {
			return 0, "", err
		}
		if total == -1 {
			total = c.Total
			libraryHash = c.LibrarySHA256
		}
		if c.Stamp != stamp || c.Workflow != w || c.Offset != index || index != offset || c.Total != total ||
			c.LibrarySHA256 != libraryHash ||
			c.RequestSHA256 != request ||
			len(c.Nodes) != min(100, total-offset) {
			return 0, "", errors.New("import library proof incomplete")
		}
		if err = enc.Encode(c); err != nil {
			return 0, "", err
		}
		count += int64(len(c.Nodes))
		offset += 100
	}
	if total < 0 || count != int64(total) {
		return 0, "", errors.New("import library pages missing")
	}
	return count, hex.EncodeToString(h.Sum(nil)), rows.Err()
}

func ImportBudgetsProof(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) (count int64, digest string, err error) {
	h := sha256.New()
	enc := json.NewEncoder(h)
	rows, err := tx.Query(
		ctx,
		`SELECT item_key::text,record FROM app.restore_import_budgets WHERE restore_id=$1 AND workflow_id=$2 AND activated ORDER BY item_key`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	for rows.Next() {
		var item string
		var c wire.ImportBudgetCheckpoint
		if err = rows.Scan(&item, &c); err != nil {
			return 0, "", err
		}
		if c.Stamp != stamp || c.Workflow != w || c.ItemKey != item {
			return 0, "", errors.New("import budget proof mismatch")
		}
		if err = enc.Encode(c); err != nil {
			return 0, "", err
		}
		count++
	}
	return count, hex.EncodeToString(h.Sum(nil)), rows.Err()
}

func ImportMemoriesProof(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) (count int64, digest string, err error) {
	h := sha256.New()
	enc := json.NewEncoder(h)
	rows, err := tx.Query(
		ctx,
		`SELECT source_key::text,request_hash,result FROM app.restore_import_memories WHERE restore_id=$1 AND workflow_id=$2 ORDER BY source_key`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	for rows.Next() {
		var key, request string
		var c wire.ImportMemoryCheckpoint
		if err = rows.Scan(&key, &request, &c); err != nil {
			return 0, "", err
		}
		if c.Stamp != stamp || c.WorkflowID != w.ID || c.Key != key || c.RequestSHA256 != request {
			return 0, "", errors.New("import memory proof mismatch")
		}
		if err = enc.Encode(c); err != nil {
			return 0, "", err
		}
		count++
	}
	return count, hex.EncodeToString(h.Sum(nil)), rows.Err()
}
