package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func parseImportLibraryCursor(after string) (id string, offset int, err error) {
	if after == "" {
		return "", 0, nil
	}
	parts := strings.Split(after, ":")
	if len(parts) != 2 || !discovery.ValidID(parts[0]) {
		return "", 0, errors.New("invalid import library cursor")
	}
	n, e := strconv.Atoi(parts[1])
	if e != nil || n < 0 || n > 30000 || n%100 != 0 || strconv.Itoa(n) != parts[1] {
		return "", 0, errors.New("invalid import library offset")
	}
	return parts[0], n, nil
}

func restoreImportLibrary(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	id string,
	offset int,
) (wire.ImportLibraryInspection, error) {
	out := wire.ImportLibraryInspection{Stamp: stamp, Offset: offset}
	w := &out.Request.Workflow
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,library FROM app.workflows
 WHERE id=$1 AND kind='IMPORT' AND NOT closed AND admitted AND state IN ('APPLYING','PARTIAL','COMPLETED')`, id).
		Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch, &raw)
	if err != nil {
		return out, err
	}
	var lib format.Library
	if len(raw) > 16<<20 || json.Unmarshal(raw, &lib) != nil || lib.Validate() != nil {
		return out, errors.New("invalid canonical import library")
	}
	canonical, err := json.Marshal(lib)
	if err != nil {
		return out, err
	}
	out.LibrarySHA256 = privacy.HexHash(canonical)
	out.Total = len(lib.Categories) + len(lib.Tags) + len(lib.Collections)
	nodes := make([]archives.ImportNode, 0, out.Total)
	for _, group := range []struct {
		kind  string
		nodes []format.LibraryNode
	}{{"category", lib.Categories}, {"tag", lib.Tags}, {"collection", lib.Collections}} {
		for _, node := range group.nodes {
			nodes = append(
				nodes,
				archives.ImportNode{
					Kind:        group.kind,
					Key:         node.Key,
					Name:        node.Name,
					Description: node.Description,
				},
			)
		}
	}
	if offset < 0 || offset > len(nodes) || offset%100 != 0 {
		return out, errors.New("import library cursor beyond source")
	}
	out.Request.Nodes = nodes[offset:min(offset+100, len(nodes))]
	if !out.Valid() {
		return out, errors.New("invalid canonical import library page")
	}
	return out, nil
}
func RestoredImportLibraryPage(ctx context.Context, tx pgx.Tx, after string) (wire.ImportLibraryPage, error) {
	out := wire.ImportLibraryPage{}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	id, offset, err := parseImportLibraryCursor(after)
	if err != nil {
		return out, err
	}
	if id != "" {
		previous, err := restoreImportLibrary(ctx, tx, stamp, id, offset)
		if err != nil {
			return out, err
		}
		if offset+len(previous.Request.Nodes) < previous.Total {
			next, err := restoreImportLibrary(ctx, tx, stamp, id, offset+100)
			out.Inspection = &next
			return out, err
		}
	}
	var next string
	err = tx.QueryRow(ctx, `SELECT id::text FROM app.workflows WHERE kind='IMPORT' AND NOT closed AND admitted
 AND state IN ('APPLYING','PARTIAL','COMPLETED') AND ($1='' OR id>nullif($1,'')::uuid) ORDER BY id LIMIT 1`, id).Scan(&next)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	page, err := restoreImportLibrary(ctx, tx, stamp, next, 0)
	out.Inspection = &page
	return out, err
}

func AcknowledgeRestoredImportLibrary(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportLibraryInspection,
	c wire.ImportLibraryCheckpoint,
) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return err
	}
	expected, err := restoreImportLibrary(ctx, tx, stamp, i.Request.ID, i.Offset)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(expected, i) || c.Stamp != stamp || c.Workflow != i.Request.Workflow ||
		c.Offset != i.Offset ||
		c.Total != i.Total ||
		c.LibrarySHA256 != i.LibrarySHA256 ||
		c.RequestSHA256 != i.Digest() ||
		len(c.Nodes) != len(i.Request.Nodes) {
		return errors.New("library checkpoint binding mismatch")
	}
	for n, node := range i.Request.Nodes {
		checked := c.Nodes[n]
		if checked.Kind != node.Kind || checked.Key != node.Key {
			return errors.New("library checkpoint source mismatch")
		}
		switch checked.Outcome {
		case "UNSEEN":
			if checked.ID != "" {
				return errors.New("unseen library node mapped")
			}
		case "PRESENT", "REMOVED":
			if !discovery.ValidID(checked.ID) {
				return errors.New("library destination missing")
			}
		default:
			return errors.New("unknown library checkpoint outcome")
		}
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
		c,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("canonical import library checkpoint changed")
	}
	return err
}
