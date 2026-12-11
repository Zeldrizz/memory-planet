package storagecheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/shards"
)

type importItem struct {
	workflow archives.Workflow
	key      string
	memory   string
	files    []sourceFile
	mapped   []mappedFile
}

type sourceFile struct {
	Key         string `json:"key"`
	Name        string `json:"filename"`
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	DisplayName string `json:"display_name"`
	Caption     string `json:"caption"`
}

func (f sourceFile) input() archives.ImportFileInput {
	return archives.ImportFileInput{
		Key: f.Key, Filename: f.Name, Bytes: f.Bytes, MIME: "application/octet-stream", SHA256: f.SHA256,
	}
}

type mappedFile struct {
	Key         string              `json:"key"`
	UploadID    string              `json:"upload_id"`
	Asset       string              `json:"asset_id"`
	Preparation uploads.Preparation `json:"preparation"`
	Stored      bool                `json:"stored"`
}

type budgetFile struct {
	Key    string        `json:"key"`
	Input  uploads.Input `json:"input"`
	Bytes  int64         `json:"reservation_bytes"`
	Upload string        `json:"upload_id"`
	State  string        `json:"state"`
}

func verifyArchiveImports(ctx context.Context, archives, memories, media Target) error {
	// Sort first appearance by bucket. A shard triple represents only those
	// owners present on all three primaries, including differing placements.
	type group struct {
		ids     [3]string
		buckets []int32
	}
	groups := make([]group, 0)
	index := make(map[[3]string]int)
	for bucket := range shards.BucketCount {
		var ids [3]string
		for i, target := range [3]Target{archives, memories, media} {
			placement, _ := target.Catalogue.Bucket(bucket)
			ids[i] = placement.ShardID
		}
		i, found := index[ids]
		if !found {
			i = len(groups)
			index[ids] = i
			groups = append(groups, group{ids: ids})
		}
		groups[i].buckets = append(groups[i].buckets, int32(bucket))
	}
	for _, g := range groups {
		if err := archives.read(ctx, g.ids[0], func(archiveTx pgx.Tx, _ []int32) error {
			return memories.read(ctx, g.ids[1], func(memoryTx pgx.Tx, _ []int32) error {
				return media.read(ctx, g.ids[2], func(mediaTx pgx.Tx, _ []int32) error {
					return compareImportItems(ctx, archiveTx, memoryTx, mediaTx, g.buckets)
				})
			})
		}); err != nil {
			return err
		}
	}
	return nil
}

func compareImportItems(ctx context.Context, archiveDB, memoryDB, mediaDB pgx.Tx, buckets []int32) error {
	rows, err := archiveDB.Query(ctx, `
SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,
       i.source_key::text,coalesce(i.memory_id::text,''),i.source_snapshot->'files',
       coalesce((SELECT jsonb_agg(jsonb_build_object('key',f.file_key,'upload_id',f.upload_id,
           'asset_id',f.asset_id,'preparation',f.preparation,'stored',f.stored) ORDER BY f.file_key)
           FROM app.import_item_files f WHERE f.workflow_id=w.id AND f.item_key=i.source_key),'[]'::jsonb)
FROM app.workflows w JOIN app.import_items i ON i.workflow_id=w.id
WHERE runtime.owner_bucket(w.owner_id)=ANY($1::int[]) AND w.kind='IMPORT' AND NOT w.closed
  AND i.state<>'APPLIED' AND (w.state='PARTIAL' OR w.state='APPLYING' AND i.ordinal>w.checkpoint)
ORDER BY w.id,i.ordinal`, buckets)
	if err != nil {
		return errors.New("cannot read staged import item manifests")
	}
	defer rows.Close()
	for rows.Next() {
		var item importItem
		w := &item.workflow
		if err := rows.Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch,
			&item.key, &item.memory, &item.files, &item.mapped); err != nil {
			return errors.New("invalid staged import item manifest")
		}
		if err := item.verify(ctx, memoryDB, mediaDB); err != nil {
			return fmt.Errorf("archive %s item %s: %w", w.ID, item.key, err)
		}
	}
	return rows.Err()
}

func (item importItem) verify(ctx context.Context, mem, media pgx.Tx) error {
	q := archives.ImportBudgetRequest{Workflow: item.workflow, ItemKey: item.key, Files: make([]archives.ImportFileInput, 0, len(item.files))}
	for _, file := range item.files {
		q.Files = append(q.Files, file.input())
	}
	total, err := archiveio.ValidateBudget(q)
	if err != nil {
		return errors.New("invalid archived file list")
	}
	mapped, memoryGeneration, err := item.resolveMemory(ctx, mem)
	if err != nil {
		return err
	}
	fileBudget, err := readImportBudget(ctx, media, q, total)
	if err != nil {
		return err
	}
	archiveFiles := make(map[string]mappedFile, len(item.mapped))
	for _, file := range item.mapped {
		archiveFiles[file.Key] = file
	}
	for _, file := range item.files {
		f, present := fileBudget[file.Key]
		ref := archives.ImportFileRef{Workflow: q.Workflow, ItemKey: q.ItemKey, FileKey: file.Key}
		request := archives.ImportFileRequest{ImportFileRef: ref, File: file.input(), DisplayName: file.DisplayName, Caption: file.Caption}
		known := archiveFiles[file.Key]
		if err := verifyImportFile(ctx, mem, request, mapped, memoryGeneration, known, f, present); err != nil {
			return fmt.Errorf("file %s: %w", file.Key, err)
		}
		delete(archiveFiles, file.Key)
		delete(fileBudget, file.Key)
	}
	if len(archiveFiles) != 0 || len(fileBudget) != 0 {
		return errors.New("import has an extra file receipt or reservation")
	}
	return nil
}

func (item importItem) resolveMemory(ctx context.Context, mem pgx.Tx) (string, int64, error) {
	var id string
	var revision int64
	var live bool
	err := mem.QueryRow(ctx, `
SELECT r.memory_id::text,r.memory_generation,
     w.owner_id=$3 AND w.generation=$4 AND w.recovery_epoch=$5 AND NOT w.closed
        AND m.owner_id=w.owner_id AND m.lifecycle_generation=r.memory_generation AND m.state IN ('DRAFT','PUBLISHED')
FROM app.import_memory_receipts r JOIN app.import_workflows w ON w.id=r.workflow_id JOIN app.memories m ON m.id=r.memory_id
WHERE w.id=$1 AND r.source_key=$2`, item.workflow.ID, item.key, item.workflow.OwnerID, item.workflow.Generation,
		item.workflow.RecoveryEpoch).Scan(&id, &revision, &live)
	if errors.Is(err, pgx.ErrNoRows) && item.memory == "" {
		return "", 0, nil
	}
	if err != nil || !live || item.memory != "" && item.memory != id {
		return "", 0, errors.New("import memory receipt differs from the current library")
	}
	namespace, err := uuid.Parse(item.workflow.ID)
	if err != nil || uuid.NewSHA1(namespace, []byte("memory:"+item.key)).String() != id {
		return "", 0, errors.New("import memory identity differs from admission")
	}
	return id, revision, nil
}

func readImportBudget(ctx context.Context, tx pgx.Tx, q archives.ImportBudgetRequest, total int64) (map[string]budgetFile, error) {
	var previous []byte
	var admission *string
	var owner string
	var reserved, remaining int64
	var closed bool
	var files []budgetFile
	err := tx.QueryRow(ctx, `
SELECT b.request_hash,e.admission_epoch::text,b.owner_id::text,b.reserved_bytes,b.remaining_bytes,b.closed,
  coalesce((SELECT jsonb_agg(jsonb_build_object('key',f.file_key,'input',f.input,'reservation_bytes',f.reservation_bytes,
        'upload_id',coalesce(f.upload_id::text,''),'state',coalesce(u.state,'')) ORDER BY f.file_key)
      FROM app.import_budget_files f LEFT JOIN app.upload_sessions u ON u.id=f.upload_id AND u.owner_id=b.owner_id
      WHERE f.workflow_id=b.workflow_id AND f.item_key=b.item_key),'[]'::jsonb)
FROM app.import_item_budgets b LEFT JOIN app.legacy_import_budget_epochs e
 ON e.workflow_id=b.workflow_id AND e.item_key=b.item_key AND e.destination_epoch=$3
WHERE b.workflow_id=$1 AND b.item_key=$2`, q.ID, q.ItemKey, q.RecoveryEpoch).
		Scan(&previous, &admission, &owner, &reserved, &remaining, &closed, &files)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil || closed || owner != q.OwnerID || reserved != total || len(files) != len(q.Files) {
		return nil, errors.New("import budget differs from archive manifest")
	}
	if admission != nil {
		q.RecoveryEpoch = *admission
	}
	raw, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(raw)
	if !bytes.Equal(hash[:], previous) {
		return nil, errors.New("import budget admission fingerprint differs")
	}
	var unassigned int64
	byKey := make(map[string]budgetFile, len(files))
	for _, f := range files {
		if f.Upload == "" {
			unassigned += f.Bytes
		}
		byKey[f.Key] = f
	}
	if unassigned != remaining {
		return nil, errors.New("untransferred import budget differs from file reservations")
	}
	return byKey, nil
}

func verifyImportFile(ctx context.Context, mem pgx.Tx, request archives.ImportFileRequest, memory string,
	memoryGeneration int64, known mappedFile, budget budgetFile, hasBudget bool) error {
	input := archiveio.FileInput(request.File)
	if hasBudget && (budget.Input != input || budget.Bytes != upload.Reservation(input)) {
		return errors.New("reserved file input differs from manifest")
	}
	namespace, err := uuid.Parse(request.ID)
	if err != nil {
		return err
	}
	key := request.ItemKey + ":" + request.FileKey
	uploadID := uuid.NewSHA1(namespace, []byte("upload:"+key)).String()
	assetID := uuid.NewSHA1(namespace, []byte("asset:"+key)).String()
	if known.Key != "" && (known.UploadID != uploadID || known.Asset != assetID ||
		known.Preparation.Fence.MemoryID != memory) {
		return errors.New("archive file mapping differs from its admission")
	}
	if budget.Upload != "" && budget.Upload != uploadID {
		return errors.New("import budget was assigned to a different upload")
	}
	if known.Stored {
		if !hasBudget || budget.Upload == "" || (budget.State != "STORED" && budget.State != "ABORTED") {
			return errors.New("archive file is marked delivered without its physical receipt")
		}
		// The importer has already delivered this file. User changes and any
		// later removal must survive without re-admitting the old request.
		return nil
	}
	var p uploads.Preparation
	var state string
	var admission *string
	err = mem.QueryRow(ctx, `
SELECT u.preparation,u.state,e.admission_epoch::text FROM app.upload_sagas u
LEFT JOIN app.legacy_import_file_epochs e ON e.upload_id=u.id AND e.destination_epoch=$4
WHERE u.id=$1 AND u.asset_id=$2 AND u.owner_id=$3`, uploadID, assetID, request.OwnerID, request.RecoveryEpoch).Scan(&p, &state, &admission)
	if errors.Is(err, pgx.ErrNoRows) && budget.Upload == "" && known.Key == "" {
		return nil
	}
	if err != nil || memory == "" || !hasBudget || (state != "BOUND" && state != "PENDING") ||
		(state == "BOUND" && budget.Upload == "") ||
		p.Import == nil || *p.Import != request.ImportFileRef || p.Input != input ||
		p.Fence.MemoryID != memory || p.Fence.MemoryGeneration != memoryGeneration ||
		upload.ValidatePreparation(p, request.RecoveryEpoch, uploads.MaxBytes) != nil {
		return errors.New("import file has inconsistent logical binding or reservation")
	}
	if known.Key != "" && !reflect.DeepEqual(known.Preparation, p) {
		return errors.New("archive file preparation differs from Memories")
	}
	if admission != nil {
		request.RecoveryEpoch = *admission
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(raw)
	if !bytes.Equal(hash[:], p.RequestHash) {
		return errors.New("import file request differs from the admitted manifest")
	}
	return nil
}
