package postgres

import (
	"context"
	"encoding/json"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	economy "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// A command stores only fields that authorize its effect. Inspection timestamps
// and physical diagnostic text do not change the public request's binding.
type ownerMetadataSource struct {
	Fence   wire.Fence `json:"fence"`
	Version int64      `json:"version"`
}

type ownerMaterialData struct {
	Caption   *string              `json:"caption,omitempty"`
	Name      *string              `json:"name,omitempty"`
	VariantID string               `json:"variant_id,omitempty"`
	Cancel    bool                 `json:"cancel,omitempty"`
	Source    *ownerMetadataSource `json:"source,omitempty"`
}

func (d ownerCommandData) validateMaterial(scope string) error {
	in := d.Material
	if in == nil || !canonicalID(d.ID) || d.Version < 1 || d.Input != nil || d.Library != nil ||
		d.Upload != nil || d.Media != nil || d.Action != "" {
		return fault.New("invalid_request")
	}
	path := "/api/v1/media/" + d.ID
	switch d.Kind {
	case "UPDATE_MEDIA":
		if scope != "PATCH "+path || in.Source != nil || in.VariantID != "" || in.Cancel || len(d.Patch) != 0 {
			return fault.New("invalid_request")
		}
		if in.Caption != nil && (!utf8.ValidString(*in.Caption) || utf8.RuneCountInString(*in.Caption) > 2000) ||
			in.Name != nil && (!utf8.ValidString(*in.Name) || utf8.RuneCountInString(*in.Name) > 255) {
			return fault.New("validation_failed")
		}
	case "DELETE_MEDIA", "RETRY_MEDIA", "REPROCESS_MEDIA":
		if in.Caption != nil || in.Name != nil || in.Source != nil || in.VariantID != "" || in.Cancel || len(d.Patch) != 0 {
			return fault.New("invalid_request")
		}
		expected := "DELETE " + path
		if d.Kind == "RETRY_MEDIA" {
			expected = "POST " + path + "/retry"
		} else if d.Kind == "REPROCESS_MEDIA" {
			expected = "POST " + path + "/reprocess"
		}
		if scope != expected {
			return fault.New("invalid_request")
		}
	case "ADMIT_ECONOMY":
		if in.Caption != nil || in.Name != nil || in.Source != nil || len(d.Patch) != 0 {
			return fault.New("invalid_request")
		}
		method := "POST "
		if in.Cancel {
			method = "DELETE "
			if in.VariantID != "" {
				return fault.New("invalid_request")
			}
		} else if !canonicalID(in.VariantID) {
			return fault.New("invalid_request")
		}
		if scope != method+path+"/economy" {
			return fault.New("invalid_request")
		}
	case "APPLY_MEDIA_METADATA":
		if in.Caption != nil || in.Name != nil || in.VariantID != "" || in.Cancel || in.Source == nil ||
			in.Source.Version < 1 || attachment.ValidateFence(in.Source.Fence) != nil || in.Source.Fence.MemoryID != d.ID ||
			scope != "POST /api/v1/memories/"+d.ID+"/apply-metadata" || len(d.Patch) == 0 {
			return fault.New("invalid_request")
		}
		var patch memory.Patch
		if decodeOwnerJSON(d.Patch, &patch) != nil || patch.Title.Set || patch.Body.Set || patch.CategoryID.Set ||
			patch.TagIDs.Set || patch.CollectionIDs.Set || patch.Location.Set && patch.Location.Value == nil ||
			patch.Capture.Set && patch.Capture.Value == nil {
			return fault.New("invalid_request")
		}
	default:
		return fault.New("invalid_request")
	}
	return nil
}

func (d ownerCommandData) checkMaterialOwner(ctx context.Context, tx pgx.Tx, w ownerCommandWorkflow) error {
	if (d.Kind == "APPLY_MEDIA_METADATA" || d.Kind == "ADMIT_ECONOMY") && w.actor != w.target {
		return fault.New("operation_not_allowed")
	}
	if err := checkOwnerRow(ctx, tx, d.ownerTable(), d.ID, w.target); err != nil {
		return err
	}
	memoryID := d.ID
	if d.Kind == "APPLY_MEDIA_METADATA" {
		if d.Material.Source.Fence.OwnerID != w.target || d.Material.Source.Fence.RecoveryEpoch != w.epoch {
			return fault.New("resource_not_found")
		}
	} else if err := tx.QueryRow(ctx, `SELECT memory_id::text FROM app.attachment_slots WHERE id=$1 AND owner_id=$2`, d.ID, w.target).Scan(&memoryID); err != nil {
		return err
	}
	return requireOwnedMemoryGraph(ctx, tx, w.target, memoryID)
}

func (d ownerCommandData) applyMaterial(ctx context.Context, store *Store, c memory.Command, keys security.Keyring) (memory.Mutation, error) {
	in := d.Material
	switch d.Kind {
	case "UPDATE_MEDIA":
		return store.UpdateMedia(ctx, c, d.ID, d.Version, in.Caption, in.Name)
	case "DELETE_MEDIA":
		return store.DeleteMedia(ctx, c, d.ID, d.Version, keys)
	case "RETRY_MEDIA":
		return store.RetryMedia(ctx, c, d.ID, d.Version)
	case "REPROCESS_MEDIA":
		return store.ReprocessMedia(ctx, c, d.ID, d.Version)
	case "ADMIT_ECONOMY":
		return store.AdmitEconomyCommand(ctx, c, d.ID, d.Version, in.VariantID, in.Cancel)
	case "APPLY_MEDIA_METADATA":
		var patch memory.Patch
		if decodeOwnerJSON(d.Patch, &patch) != nil {
			return memory.Mutation{}, fault.New("state_conflict")
		}
		source := wire.LogicalStatus{Fence: in.Source.Fence, Version: in.Source.Version, State: "READY"}
		return store.ApplyMediaMetadata(ctx, c, d.ID, d.Version, source, patch, keys)
	}
	return memory.Mutation{}, fault.New("state_conflict")
}

func (d ownerCommandData) checkEconomyResult(ctx context.Context, tx pgx.Tx, w ownerCommandWorkflow, result memory.Mutation) error {
	if result.Status != 202 || !result.Pending || result.OperationID != "" {
		return fault.New("state_conflict")
	}
	var raw []byte
	var digest string
	if err := tx.QueryRow(ctx, `SELECT admission,admission_hash FROM app.economy_commands
    WHERE id=$1 AND owner_id=$2 AND asset_id=$3 AND state='PENDING'`, result.ID, w.target, d.ID).Scan(&raw, &digest); err != nil {
		return err
	}
	var admission economy.Admission
	if json.Unmarshal(raw, &admission) != nil {
		return fault.New("state_conflict")
	}
	encoded, err := json.Marshal(admission)
	if err != nil {
		return err
	}
	if admission.ID != result.ID || admission.Fence.OwnerID != w.target || admission.Fence.AssetID != d.ID ||
		admission.Fence.RecoveryEpoch != w.epoch || admission.Version != d.Version ||
		admission.VariantID != d.Material.VariantID || admission.Cancel != d.Material.Cancel || digest != privacy.HexHash(encoded) {
		return fault.New("state_conflict")
	}
	return nil
}

func cloneMaterialString(value *string) *string {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func (r *RoutedCommands) UpdateMedia(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command,
	id string, version int64, caption, name *string) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "UPDATE_MEDIA", ID: id, Version: version,
		Material: &ownerMaterialData{Caption: cloneMaterialString(caption), Name: cloneMaterialString(name)}})
}

func (r *RoutedCommands) DeleteMedia(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "DELETE_MEDIA", ID: id, Version: version, Material: &ownerMaterialData{}})
}

func (r *RoutedCommands) RetryMedia(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "RETRY_MEDIA", ID: id, Version: version, Material: &ownerMaterialData{}})
}

func (r *RoutedCommands) ReprocessMedia(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "REPROCESS_MEDIA", ID: id, Version: version, Material: &ownerMaterialData{}})
}

func (r *RoutedCommands) AdmitEconomyCommand(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command,
	id string, version int64, variant string, cancel bool) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "ADMIT_ECONOMY", ID: id, Version: version,
		Material: &ownerMaterialData{VariantID: variant, Cancel: cancel}})
}

func (r *RoutedCommands) ApplyMediaMetadata(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command,
	id string, version int64, source wire.LogicalStatus, patch memory.Patch) (memory.Mutation, error) {
	if source.State != "READY" {
		return memory.Mutation{}, fault.New("state_conflict")
	}
	raw, err := encodeOwnerPatch(patch)
	if err != nil {
		return memory.Mutation{}, err
	}
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "APPLY_MEDIA_METADATA", ID: id, Version: version, Patch: raw,
		Material: &ownerMaterialData{Source: &ownerMetadataSource{Fence: source.Fence, Version: source.Version}}})
}
