package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	wire "memoryplanet/contracts/recovery"
)

// Bound each row rather than materializing a whole library or snapshot into a
// coordinator message. The digest covers metadata, ordered content and counters.
func restoreImportMetadata(ctx context.Context, tx pgx.Tx, i wire.ArchiveImport) (string, error) {
	var library, counts, validation []byte
	var applied, admitted bool
	var phase string
	if err := tx.QueryRow(ctx, `SELECT library,counts,validation,phase,admitted,
 apply_round<>0 OR EXISTS(SELECT 1 FROM app.import_item_files WHERE workflow_id=$1)
 OR EXISTS(SELECT 1 FROM app.request_receipts WHERE workflow_id=$1 AND scope='import-apply')
 FROM app.workflows WHERE id=$1`, i.Workflow.ID).Scan(&library, &counts, &validation, &phase, &admitted, &applied); err != nil {
		return "", err
	}
	if !admitted || applied || (i.State == "VALIDATING" && phase != "IMPORT_VALIDATE") ||
		(i.State == "READY_TO_APPLY" && phase != "IMPORT_READY") {
		return "", errors.New("import is not a pre-apply checkpoint")
	}
	if i.State == "READY_TO_APPLY" {
		var l format.Library
		var n map[string]int64
		var v struct {
			Integrity bool `json:"integrity_verified"`
		}
		if json.Unmarshal(library, &l) != nil || l.Validate() != nil || json.Unmarshal(counts, &n) != nil ||
			n["memories"] != i.Checkpoint ||
			json.Unmarshal(validation, &v) != nil ||
			!v.Integrity {
			return "", errors.New("validated import metadata mismatch")
		}
	}
	digest := sha256.New()
	enc := json.NewEncoder(digest)
	if err := enc.Encode([]json.RawMessage{library, counts, validation}); err != nil {
		return "", err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT ordinal,source_key::text,source_snapshot,source_hash,state,memory_id IS NOT NULL,payload_erased
 FROM app.import_items WHERE workflow_id=$1 ORDER BY ordinal`,
		i.Workflow.ID,
	)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var last int64
	for rows.Next() {
		var ordinal int64
		var key, state string
		var raw, stored []byte
		var mapped, erased bool
		if err = rows.Scan(&ordinal, &key, &raw, &stored, &state, &mapped, &erased); err != nil {
			return "", err
		}
		if ordinal != last+1 || ordinal > 100000 || len(raw) > format.MaxLineBytes || state != "PENDING" ||
			mapped ||
			erased {
			return "", errors.New("invalid unapplied import item")
		}
		var item format.Item
		if json.Unmarshal(raw, &item) != nil || item.Key != key {
			return "", errors.New("import source key mismatch")
		}
		canonical, err := json.Marshal(item)
		if err != nil {
			return "", err
		}
		hash := sha256.Sum256(canonical)
		if !bytes.Equal(hash[:], stored) {
			return "", errors.New("import source metadata checksum mismatch")
		}
		if err = enc.Encode(struct {
			Ordinal   int64
			Key, Hash string
		}{ordinal, key, hex.EncodeToString(hash[:])}); err != nil {
			return "", err
		}
		last = ordinal
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	if last != i.Checkpoint {
		return "", errors.New("import checkpoint mismatch")
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}
