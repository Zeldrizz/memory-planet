package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/platform/fault"
)

func (s *Store) ImportLibrary(
	ctx context.Context,
	q wire.ImportLibraryRequest,
	status identity.AccountStatus,
) (wire.ImportLibraryReceipt, error) {
	out := wire.ImportLibraryReceipt{Mappings: []wire.ImportMapping{}}
	if err := imports.ValidateLibrary(q); err != nil {
		return out, err
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockImport(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		for _, node := range q.Nodes {
			mapped, err := importLibraryNode(ctx, tx, q.Workflow, node)
			if err != nil {
				return err
			}
			out.Mappings = append(out.Mappings, mapped)
		}
		return nil
	})
	return out, err
}

func importLibraryNode(
	ctx context.Context,
	tx pgx.Tx,
	w wire.Workflow,
	node wire.ImportNode,
) (wire.ImportMapping, error) {
	out := wire.ImportMapping{Kind: node.Kind, Key: node.Key}
	raw, err := json.Marshal(node)
	if err != nil {
		return out, err
	}
	hash := sha256.Sum256(raw)
	var previous []byte
	err = tx.QueryRow(ctx, `SELECT destination_id::text,request_hash FROM app.import_library_receipts
        WHERE workflow_id=$1 AND kind=$2 AND source_key=$3`, w.ID, node.Kind, node.Key).Scan(&out.ID, &previous)
	if err == nil {
		if !bytes.Equal(previous, hash[:]) {
			return out, fault.New("idempotency_conflict")
		}
		// Repeating a receipt does not rename or recreate a user-edited entity.
		return out, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	var count int
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_library_receipts WHERE workflow_id=$1 AND kind=$2`, w.ID, node.Kind).
		Scan(&count); err != nil {
		return out, err
	}
	if count >= 10000 {
		return out, fault.New("archive_library_limit")
	}
	out.ID = uuid.NewSHA1(uuid.MustParse(w.ID), []byte(node.Kind+":"+node.Key)).String()
	normalized := strings.ToLower(strings.TrimSpace(node.Name))
	switch node.Kind {
	case "category":
		err = tx.QueryRow(ctx, `INSERT INTO app.access_categories(id,owner_id,name,normalized_name,description)
            VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id,normalized_name) DO UPDATE SET name=app.access_categories.name
            RETURNING id::text`, out.ID, w.OwnerID, node.Name, normalized, node.Description).
			Scan(&out.ID)
	case "tag":
		err = tx.QueryRow(ctx, `INSERT INTO app.tags(id,owner_id,name,normalized_name)
            VALUES($1,$2,$3,$4) ON CONFLICT(owner_id,normalized_name) DO UPDATE SET name=app.tags.name
            RETURNING id::text`, out.ID, w.OwnerID, node.Name, normalized).Scan(&out.ID)
	case "collection":
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.collections(id,owner_id,title,description) VALUES($1,$2,$3,$4)`,
			out.ID,
			w.OwnerID,
			node.Name,
			node.Description,
		)
	default:
		return out, fault.New("invalid_request")
	}
	if err != nil {
		return out, err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.import_library_receipts(workflow_id,kind,source_key,request_hash,destination_id)
        VALUES($1,$2,$3,$4,$5)`,
		w.ID,
		node.Kind,
		node.Key,
		hash[:],
		out.ID,
	)
	return out, err
}
