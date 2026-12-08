package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	uploadwire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/exports"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedArchives implements the complete persistence ports used after the
// archive service has verified its workflow and fetched fresh Identity facts.
// A workflow owner always selects exactly one physical primary.
type RoutedArchives struct{ reads *RoutedReads }

func NewRoutedArchives(router *shards.Router) (*RoutedArchives, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	return &RoutedArchives{reads: reads}, nil
}

func (r *RoutedArchives) owned(ctx context.Context, w wire.Workflow, status identity.AccountStatus, kind string, fn func(context.Context, *Store, pgx.Tx) error) error {
	if !canonicalID(w.ID) || !canonicalID(w.OwnerID) || !canonicalID(w.RecoveryEpoch) || w.Kind != kind || w.Generation < 1 || w.OwnerGeneration < 1 {
		return fault.New("invalid_request")
	}
	if w.RecoveryEpoch != r.reads.router.Catalog().Epoch() {
		return fault.New("state_conflict")
	}
	if status.ID != w.OwnerID || status.Generation < 1 || status.Version < 1 || status.AuthVersion < 1 {
		return fault.New("dependency_unavailable")
	}
	switch status.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
	default:
		return fault.New("dependency_unavailable")
	}
	return r.reads.ownedSQL(ctx, w.OwnerID, fn)
}

func (r *RoutedArchives) CreateExportSnapshot(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (wire.Snapshot, error) {
	var result wire.Snapshot
	err := r.owned(ctx, w, status, "EXPORT", func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		result, err = store.CreateExportSnapshot(ctx, w, status)
		if err != nil {
			return err
		}
		if result.Workflow != w || result.At.IsZero() || result.Count < 0 || result.Count > exportMemoryLimit ||
			result.Revision < 0 || !json.Valid(result.Library) {
			return fault.New("state_conflict")
		}
		return nil
	})
	if err != nil {
		return wire.Snapshot{}, err
	}
	return result, nil
}

func (r *RoutedArchives) ExportSnapshotPage(ctx context.Context, q wire.SnapshotQuery, status identity.AccountStatus) (wire.SnapshotPage, error) {
	if q.After < 0 {
		return wire.SnapshotPage{}, fault.New("invalid_request")
	}
	var result wire.SnapshotPage
	err := r.owned(ctx, q.Workflow, status, "EXPORT", func(ctx context.Context, store *Store, tx pgx.Tx) error {
		var err error
		result, err = store.ExportSnapshotPage(ctx, q, status)
		if err != nil {
			return err
		}
		return checkExportPage(ctx, tx, q, result)
	})
	if err != nil {
		return wire.SnapshotPage{}, err
	}
	return result, nil
}

func checkExportPage(ctx context.Context, tx pgx.Tx, q wire.SnapshotQuery, page wire.SnapshotPage) error {
	var count int64
	if err := tx.QueryRow(ctx, `SELECT item_count FROM app.export_snapshots WHERE id=$1 AND owner_id=$2`, q.ID, q.OwnerID).Scan(&count); err != nil {
		return err
	}
	if count < 0 || len(page.Items) > 25 {
		return fault.New("dependency_unavailable")
	}
	ids := make([]string, 0, len(page.Items))
	previous := q.After
	for _, item := range page.Items {
		if !canonicalID(item.MemoryID) || item.MemoryGeneration < 1 || item.Ordinal != previous+1 || item.Ordinal > count {
			return fault.New("dependency_unavailable")
		}
		var content struct {
			Key string `json:"key"`
		}
		if json.Unmarshal(item.Item, &content) != nil || content.Key != item.MemoryID {
			return fault.New("dependency_unavailable")
		}
		assets := make(map[string]bool, len(item.Slots))
		for _, slot := range item.Slots {
			f := slot.Fence
			if attachment.ValidateFence(f) != nil || f.OwnerID != q.OwnerID || f.MemoryID != item.MemoryID ||
				f.MemoryGeneration != item.MemoryGeneration || f.OwnerGeneration != q.OwnerGeneration || f.RecoveryEpoch != q.RecoveryEpoch ||
				slot.Version < 1 || assets[f.AssetID] {
				return fault.New("dependency_unavailable")
			}
			assets[f.AssetID] = true
		}
		ids = append(ids, item.MemoryID)
		previous = item.Ordinal
	}
	if page.Next != 0 && (len(page.Items) == 0 || page.Next != previous || page.Next >= count) ||
		page.Next == 0 && previous < count {
		return fault.New("dependency_unavailable")
	}
	return rejectForeignArchiveRows(ctx, tx, "app.memories", ids, q.OwnerID)
}

func rejectForeignArchiveRows(ctx context.Context, tx pgx.Tx, table string, ids []string, owner string) error {
	var foreign bool
	// table is chosen exclusively from closed application constants.
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM `+table+` WHERE id=ANY($1::uuid[]) AND owner_id<>$2::uuid)`, ids, owner).Scan(&foreign); err != nil {
		return err
	}
	if foreign {
		return fault.New("dependency_unavailable")
	}
	return nil
}

func (r *RoutedArchives) ExportInclusion(ctx context.Context, q wire.InclusionQuery, status identity.AccountStatus) (wire.Inclusion, error) {
	if !canonicalID(q.MemoryID) || q.AssetID != "" && !canonicalID(q.AssetID) {
		return wire.Inclusion{}, fault.New("invalid_request")
	}
	var result wire.Inclusion
	err := r.owned(ctx, q.Workflow, status, "EXPORT", func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		result, err = store.ExportInclusion(ctx, q, status)
		return err
	})
	if err != nil {
		return wire.Inclusion{}, err
	}
	return result, nil
}

func (r *RoutedArchives) CloseExportSnapshot(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (wire.CloseReceipt, error) {
	var result wire.CloseReceipt
	err := r.owned(ctx, w, status, "EXPORT", func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		result, err = store.CloseExportSnapshot(ctx, w, status)
		if err == nil && (result.Workflow != w || !result.Closed) {
			return fault.New("state_conflict")
		}
		return err
	})
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	return result, nil
}

func (r *RoutedArchives) ImportLibrary(ctx context.Context, q wire.ImportLibraryRequest, status identity.AccountStatus) (wire.ImportLibraryReceipt, error) {
	var result wire.ImportLibraryReceipt
	err := r.owned(ctx, q.Workflow, status, "IMPORT", func(ctx context.Context, store *Store, tx pgx.Tx) error {
		var err error
		result, err = store.ImportLibrary(ctx, q, status)
		if err != nil {
			return err
		}
		if len(result.Mappings) != len(q.Nodes) {
			return fault.New("state_conflict")
		}
		groups := map[string][]string{}
		for i, mapping := range result.Mappings {
			if mapping.Kind != q.Nodes[i].Kind || mapping.Key != q.Nodes[i].Key || !canonicalID(mapping.ID) {
				return fault.New("state_conflict")
			}
			groups[mapping.Kind] = append(groups[mapping.Kind], mapping.ID)
		}
		for kind, table := range map[string]string{"category": "app.access_categories", "tag": "app.tags", "collection": "app.collections"} {
			if err = rejectForeignArchiveRows(ctx, tx, table, groups[kind], q.OwnerID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return wire.ImportLibraryReceipt{}, err
	}
	return result, nil
}

func (r *RoutedArchives) ImportMemory(ctx context.Context, q wire.ImportMemoryRequest, status identity.AccountStatus) (wire.ImportMemoryReceipt, error) {
	var result wire.ImportMemoryReceipt
	err := r.owned(ctx, q.Workflow, status, "IMPORT", func(ctx context.Context, store *Store, tx pgx.Tx) error {
		var err error
		result, err = store.ImportMemory(ctx, q, status)
		if err != nil {
			return err
		}
		if result.Workflow != q.Workflow || result.Key != q.Key || !canonicalID(result.MemoryID) || result.MemoryGeneration < 1 {
			return fault.New("state_conflict")
		}
		if err = checkOwnerRow(ctx, tx, "app.memories", result.MemoryID, q.OwnerID); err != nil {
			return err
		}
		return requireOwnedMemoryGraph(ctx, tx, q.OwnerID, result.MemoryID)
	})
	if err != nil {
		return wire.ImportMemoryReceipt{}, err
	}
	return result, nil
}

func (r *RoutedArchives) ImportFile(ctx context.Context, q wire.ImportFileRequest, status identity.AccountStatus) (uploadwire.Preparation, error) {
	var result uploadwire.Preparation
	err := r.owned(ctx, q.Workflow, status, "IMPORT", func(ctx context.Context, store *Store, tx pgx.Tx) error {
		var err error
		result, err = store.ImportFile(ctx, q, status)
		if err != nil {
			return err
		}
		if !validOwnedPreparation(q.RecoveryEpoch, q.OwnerID, result.Fence.UploadID, result) ||
			result.Import == nil || *result.Import != q.ImportFileRef {
			return fault.New("state_conflict")
		}
		if err = checkOwnerRow(ctx, tx, "app.attachment_slots", result.Fence.AssetID, q.OwnerID); err != nil {
			return err
		}
		return requireOwnedMemoryGraph(ctx, tx, q.OwnerID, result.Fence.MemoryID)
	})
	if err != nil {
		return uploadwire.Preparation{}, err
	}
	return result, nil
}

func (r *RoutedArchives) CloseImport(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (wire.CloseReceipt, error) {
	var result wire.CloseReceipt
	err := r.owned(ctx, w, status, "IMPORT", func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		result, err = store.CloseImport(ctx, w, status)
		if err == nil && (result.Workflow != w || !result.Closed || !result.Complete) {
			return fault.New("state_conflict")
		}
		return err
	})
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	return result, nil
}

var (
	_ exports.Repository     = (*RoutedArchives)(nil)
	_ imports.Repository     = (*RoutedArchives)(nil)
	_ imports.FileRepository = (*RoutedArchives)(nil)
)
