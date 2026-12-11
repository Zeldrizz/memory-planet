package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/platform/recovery"
)

func InspectRestoredImportLibrary(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportLibraryInspection,
) (wire.ImportLibraryCheckpoint, error) {
	out := wire.ImportLibraryCheckpoint{
		Stamp:         i.Stamp,
		Workflow:      i.Request.Workflow,
		Offset:        i.Offset,
		Total:         i.Total,
		LibrarySHA256: i.LibrarySHA256,
		RequestSHA256: i.Digest(),
		Nodes:         []wire.ImportLibraryNodeCheckpoint{},
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !i.Valid() || i.Stamp != stamp ||
		(len(i.Request.Nodes) > 0 && imports.ValidateLibrary(i.Request) != nil) {
		return out, errors.New("invalid import library inspection")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	if err = inspectImportFence(ctx, tx, i.Request.Workflow); err != nil {
		return out, err
	}
	for _, node := range i.Request.Nodes {
		c := wire.ImportLibraryNodeCheckpoint{Kind: node.Kind, Key: node.Key, Outcome: "UNSEEN"}
		table := map[string]string{"category": "access_categories", "tag": "tags", "collection": "collections"}[node.Kind]
		raw, err := json.Marshal(node)
		if err != nil {
			return out, err
		}
		expected := sha256.Sum256(raw)
		c.AdmissionSHA256 = hex.EncodeToString(expected[:])
		var previous []byte
		err = tx.QueryRow(ctx, `SELECT destination_id::text,request_hash FROM app.import_library_receipts WHERE workflow_id=$1 AND kind=$2 AND source_key=$3`, i.Request.ID, node.Kind, node.Key).
			Scan(&c.ID, &previous)
		if errors.Is(err, pgx.ErrNoRows) {
			deterministic := uuid.NewSHA1(uuid.MustParse(i.Request.ID), []byte(node.Kind+":"+node.Key)).
				String()
			var orphan bool
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.`+table+` WHERE id=$1)`, deterministic).
				Scan(&orphan); err != nil {
				return out, err
			}
			if orphan {
				return out, errors.New("library destination lacks admission receipt")
			}
		} else if err != nil {
			return out, err
		} else {
			if !bytes.Equal(previous, expected[:]) {
				return out, errors.New("import library source changed")
			}
			var owner string
			err = tx.QueryRow(ctx, `SELECT owner_id::text FROM app.`+table+` WHERE id=$1`, c.ID).Scan(&owner)
			if errors.Is(err, pgx.ErrNoRows) {
				c.Outcome = "REMOVED"
			} else if err != nil {
				return out, err
			} else {
				if owner != i.Request.OwnerID {
					return out, errors.New("import library destination owner changed")
				}
				c.Outcome = "PRESENT"
			}
		}
		out.Nodes = append(out.Nodes, c)
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_library(restore_id,workflow_id,page_offset,request_hash,record) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(restore_id,workflow_id,page_offset) DO UPDATE SET record=excluded.record
 WHERE app.restore_import_library.request_hash=excluded.request_hash AND app.restore_import_library.record=excluded.record`,
		stamp.RestoreID,
		i.Request.ID,
		i.Offset,
		i.Digest(),
		out,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return out, errors.New("import library checkpoint changed")
	}
	return out, err
}
