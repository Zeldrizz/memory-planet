package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorearchives"
)

type importCatalogCursor struct {
	Workflow string
	Ordinal  int64
	File     int
}

func parseImportCatalogCursor(raw string) (importCatalogCursor, error) {
	var c importCatalogCursor
	if raw == "" {
		return c, nil
	}
	parts := strings.Split(raw, ":")
	if len(parts) != 3 || !discovery.ValidID(parts[0]) {
		return c, errors.New("invalid import checkpoint cursor")
	}
	var err error
	c.Workflow = parts[0]
	c.Ordinal, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil || c.Ordinal < 1 || c.Ordinal > 100000 {
		return c, errors.New("invalid import checkpoint ordinal")
	}
	c.File, err = strconv.Atoi(parts[2])
	if err != nil || c.File < 0 || c.File > 1000 || c.String() != raw {
		return c, errors.New("invalid import checkpoint file cursor")
	}
	return c, nil
}
func (c importCatalogCursor) String() string {
	return fmt.Sprintf("%s:%d:%d", c.Workflow, c.Ordinal, c.File)
}

func RestoredImportCatalogPage(ctx context.Context, tx pgx.Tx, after string) (wire.ImportCatalogPage, error) {
	out := wire.ImportCatalogPage{}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	cursor, err := parseImportCatalogCursor(after)
	if err != nil {
		return out, err
	}
	if after != "" {
		previous, err := restoreImportCatalogEntry(ctx, tx, stamp, cursor)
		if err != nil {
			return out, err
		}
		if previous.File != nil || previous.Memory != nil {
			var count int
			if err = tx.QueryRow(ctx, `SELECT jsonb_array_length(coalesce(nullif(source_snapshot->'files','null'::jsonb),'[]'::jsonb))
 FROM app.import_items WHERE workflow_id=$1 AND ordinal=$2`, cursor.Workflow, cursor.Ordinal).
				Scan(&count); err != nil {
				return out, err
			}
			if cursor.File < count {
				cursor.File++
				entry, err := restoreImportCatalogEntry(ctx, tx, stamp, cursor)
				out.Entry = &entry
				if err == nil {
					out.Materialized, err = importCheckpointMaterialized(ctx, tx, entry)
				}
				return out, err
			}
		}
	}
	var next importCatalogCursor
	err = tx.QueryRow(ctx, `SELECT w.id::text,i.ordinal FROM app.workflows w JOIN app.import_items i ON i.workflow_id=w.id
 WHERE w.kind='IMPORT' AND NOT w.closed AND w.admitted AND w.state IN ('APPLYING','PARTIAL','COMPLETED')
 AND ($1='' OR w.id>nullif($1,'')::uuid OR (w.id=nullif($1,'')::uuid AND i.ordinal>$2))
 ORDER BY w.id,i.ordinal LIMIT 1`, cursor.Workflow, cursor.Ordinal).
		Scan(&next.Workflow, &next.Ordinal)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	entry, err := restoreImportCatalogEntry(ctx, tx, stamp, next)
	out.Entry = &entry
	if err == nil {
		out.Materialized, err = importCheckpointMaterialized(ctx, tx, entry)
	}
	return out, err
}

func restoreImportCatalogEntry(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	c importCatalogCursor,
) (wire.ImportCatalogEntry, error) {
	out := wire.ImportCatalogEntry{Stamp: stamp, Cursor: c.String()}
	w := &out.Workflow
	var raw, hash, library []byte
	var sourceKey string
	var known *string
	var erased bool
	err := tx.QueryRow(ctx, `SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,
 i.source_snapshot,i.source_hash,i.state,i.memory_id::text,i.payload_erased,w.library,i.source_key::text
 FROM app.workflows w JOIN app.import_items i ON i.workflow_id=w.id
 WHERE w.id=$1 AND i.ordinal=$2 AND w.kind='IMPORT' AND NOT w.closed AND w.admitted
 AND w.state IN ('APPLYING','PARTIAL','COMPLETED')`, c.Workflow, c.Ordinal).
		Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch, &raw, &hash, &out.ItemState, &known, &erased, &library, &sourceKey)
	if err != nil {
		return out, err
	}
	if erased || len(raw) > format.MaxLineBytes || len(library) > 16<<20 {
		return out, errors.New("unavailable import checkpoint source")
	}
	var item format.Item
	var lib format.Library
	if json.Unmarshal(raw, &item) != nil || json.Unmarshal(library, &lib) != nil || lib.Validate() != nil ||
		item.Validate(lib) != nil ||
		item.Key != sourceKey {
		return out, errors.New("invalid import checkpoint source")
	}
	canonical, err := json.Marshal(item)
	if err != nil {
		return out, err
	}
	digest := sha256.Sum256(canonical)
	if !bytes.Equal(digest[:], hash) {
		return out, errors.New("import checkpoint source checksum mismatch")
	}
	out.SourceSHA256 = hex.EncodeToString(digest[:])
	if out.ItemState == "CANCELLED" || (out.ItemState == "APPLIED" && known == nil) {
		return out, errors.New("invalid active import checkpoint state")
	}
	if c.File == 0 {
		budget := archives.ImportBudgetRequest{
			Workflow: *w,
			ItemKey:  item.Key,
			Files:    []archives.ImportFileInput{},
		}
		for _, file := range item.Files {
			budget.Files = append(
				budget.Files,
				archives.ImportFileInput{
					Key:      file.Key,
					Filename: file.Name,
					Bytes:    file.Bytes,
					MIME:     "application/octet-stream",
					SHA256:   file.SHA256,
				},
			)
		}
		out.Budget = &wire.ImportBudgetInspection{Stamp: stamp, Request: budget}
		content, err := json.Marshal(struct {
			Title    string              `json:"title"`
			Body     string              `json:"body_markdown"`
			Location *format.Location    `json:"location"`
			Capture  *format.CaptureTime `json:"capture_time"`
		}{item.Title, item.Body, item.Location, item.Capture})
		if err != nil {
			return out, err
		}
		out.Memory = &wire.ImportMemoryInspection{
			Stamp: stamp,
			Request: archives.ImportMemoryRequest{
				Workflow:    *w,
				Key:         item.Key,
				Content:     content,
				Tags:        item.Tags,
				Collections: item.Collections,
			},
		}
		if known != nil {
			out.Memory.KnownMemoryID = *known
		}
		return out, nil
	}
	if c.File < 1 || c.File > len(item.Files) {
		return out, errors.New("import file cursor outside source")
	}
	file := item.Files[c.File-1]
	inspection := wire.ImportFileInspection{Stamp: stamp, Request: archives.ImportFileRequest{
		ImportFileRef: archives.ImportFileRef{Workflow: *w, ItemKey: item.Key, FileKey: file.Key},
		File: archives.ImportFileInput{
			Key:      file.Key,
			Filename: file.Name,
			Bytes:    file.Bytes,
			MIME:     "application/octet-stream",
			SHA256:   file.SHA256,
		},
		DisplayName: file.DisplayName,
		Caption:     file.Caption,
	}}
	var p uploads.Preparation
	var asset, upload, memory string
	err = tx.QueryRow(ctx, `SELECT preparation,asset_id::text,upload_id::text,memory_id::text,stored FROM app.import_item_files
 WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`, w.ID, item.Key, file.Key).
		Scan(&p, &asset, &upload, &memory, &out.Stored)
	if err == nil {
		routedUpload, routedAsset, admissionEpoch, _, routeErr := restorearchives.ImportFileRoute(ctx, tx, inspection.Request)
		if routeErr != nil {
			return out, routeErr
		}
		ref := inspection.Request.ImportFileRef
		ref.RecoveryEpoch = admissionEpoch
		// Delivered files retain their original canonical receipt. Both owners
		// independently verify the lineage before accepting this older fence.
		if out.Stored && p.Fence.RecoveryEpoch != admissionEpoch &&
			restorearchives.ImportFileRequestMatches(inspection.Request, p, p.Fence.RecoveryEpoch) {
			ref.RecoveryEpoch = p.Fence.RecoveryEpoch
		}
		if p.Import == nil || *p.Import != ref || p.Fence.RecoveryEpoch != ref.RecoveryEpoch ||
			asset != routedAsset || upload != routedUpload ||
			p.Fence.AssetID != asset || p.Fence.UploadID != upload ||
			p.Fence.MemoryID != memory || known == nil ||
			memory != *known ||
			(out.ItemState == "APPLIED" && !out.Stored) {
			return out, errors.New("canonical import file mapping mismatch")
		}
		inspection.KnownPreparation = &p
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	} else if out.ItemState == "APPLIED" {
		return out, errors.New("applied import file has no canonical mapping")
	}
	out.File = &inspection
	return out, nil
}

func AcknowledgeRestoredImportCheckpoint(ctx context.Context, tx pgx.Tx, in wire.ImportCatalogCommand) error {
	if in.Entry == nil {
		return errors.New("canonical import checkpoint missing")
	}
	c, err := parseImportCatalogCursor(in.Entry.Cursor)
	if err != nil || in.Entry.Cursor == "" {
		return errors.New("invalid canonical import checkpoint cursor")
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return err
	}
	expected, err := restoreImportCatalogEntry(ctx, tx, stamp, c)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(expected, *in.Entry) {
		return errors.New("canonical import checkpoint changed")
	}
	var result any
	if expected.Memory != nil {
		m := in.Memory
		if m == nil || in.LogicalFile != nil || in.PhysicalFile != nil || m.Stamp != stamp ||
			m.WorkflowID != expected.Workflow.ID ||
			m.Key != expected.Memory.Request.Key ||
			m.RequestSHA256 != expected.Memory.Digest() {
			return errors.New("memory checkpoint binding mismatch")
		}
		switch m.Outcome {
		case "UNSEEN":
			if expected.Memory.KnownMemoryID != "" || m.MemoryID != "" {
				return errors.New("unseen memory already mapped")
			}
		case "PRESENT", "REMOVED":
			if !discovery.ValidID(m.MemoryID) ||
				(expected.Memory.KnownMemoryID != "" && expected.Memory.KnownMemoryID != m.MemoryID) {
				return errors.New("memory destination mismatch")
			}
		default:
			return errors.New("unknown memory checkpoint outcome")
		}
		tag, err := tx.Exec(
			ctx,
			`INSERT INTO app.restore_import_memories(restore_id,workflow_id,source_key,request_hash,result)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(restore_id,workflow_id,source_key) DO UPDATE SET result=excluded.result
 WHERE app.restore_import_memories.request_hash=excluded.request_hash AND app.restore_import_memories.result=excluded.result`,
			stamp.RestoreID,
			expected.Workflow.ID,
			m.Key,
			m.RequestSHA256,
			m,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("canonical memory checkpoint changed")
		}
		result = m
	} else {
		f := in.LogicalFile
		if f == nil || in.Memory != nil || in.PhysicalFile == nil || !reflect.DeepEqual(f, in.PhysicalFile) ||
			f.Stamp != stamp ||
			f.WorkflowID != expected.Workflow.ID ||
			f.ItemKey != expected.File.Request.ItemKey ||
			f.FileKey != expected.File.Request.FileKey ||
			f.RequestSHA256 != expected.File.Digest() {
			return errors.New("file checkpoint owners disagree")
		}
		switch f.Outcome {
		case "UNSEEN":
			if expected.File.KnownPreparation != nil || f.Historical != nil {
				return errors.New("unseen file already mapped")
			}
		case "RETAINED", "REMOVED", "INTERRUPTED":
			if f.Historical == nil || f.Resolution == nil {
				return errors.New("file checkpoint admission missing")
			}
			if known := expected.File.KnownPreparation; known != nil &&
				!restorearchives.ImportFilePreparationMatches(known, *f.Historical, known.Fence.RecoveryEpoch) {
				return errors.New("file checkpoint admission changed")
			}
		default:
			return errors.New("unknown file checkpoint outcome")
		}
		if err := restorearchives.StageImportFileContinuation(ctx, tx, *expected.File, *f); err != nil {
			return err
		}
		result = f
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_checkpoints(restore_id,cursor,entry_hash,result_hash)
 VALUES($1,$2,$3,$4) ON CONFLICT(restore_id,cursor) DO UPDATE SET result_hash=excluded.result_hash
 WHERE app.restore_import_checkpoints.entry_hash=excluded.entry_hash AND app.restore_import_checkpoints.result_hash=excluded.result_hash`,
		stamp.RestoreID,
		expected.Cursor,
		expected.Digest(),
		privacy.HexHash(raw),
	)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("previous import checkpoint agreement changed")
	}
	return err
}
