package shardstage

import (
	"encoding/json"
	"errors"
	"fmt"

	wire "memoryplanet/contracts/uploads"
)

// UploadRow proves which live upload owns a stored preparation. Each service
// obtains these fields from its own frozen, authoritative tables.
type UploadRow struct {
	ID          string                     `json:"id"`
	Owner       string                     `json:"owner"`
	Asset       string                     `json:"asset"`
	Memory      string                     `json:"memory"`
	Source      string                     `json:"source_epoch"`
	Active      bool                       `json:"active"`
	Preparation wire.Preparation           `json:"-"`
	Record      map[string]json.RawMessage `json:"record"`
}

// RewriteUploadPreparation validates the stable foreign keys before changing the epoch.
// Offline history is left unchanged, including scrubbed or cancelled uploads.
func RewriteUploadPreparation(raw json.RawMessage, target string, check func(UploadRow, wire.Preparation) error) (json.RawMessage, error) {
	var row UploadRow
	if err := json.Unmarshal(raw, &row); err != nil || row.Record == nil {
		return nil, errors.New("invalid staged upload row")
	}
	if !row.Active {
		return json.Marshal(row.Record)
	}
	if err := json.Unmarshal(row.Record["preparation"], &row.Preparation); err != nil {
		return nil, fmt.Errorf("upload %s has an invalid preparation", row.ID)
	}
	f := row.Preparation.Fence
	if f.UploadID != row.ID || f.OwnerID != row.Owner || f.AssetID != row.Asset || f.MemoryID != row.Memory {
		return nil, fmt.Errorf("upload %s preparation references another resource", row.ID)
	}
	preparation, err := wire.RebindPreparation(row.Preparation, row.Source, target)
	if err != nil {
		return nil, fmt.Errorf("upload %s: %w", row.ID, err)
	}
	if check != nil {
		if err := check(row, preparation); err != nil {
			return nil, fmt.Errorf("upload %s: %w", row.ID, err)
		}
	}
	encoded, err := json.Marshal(preparation)
	if err != nil {
		return nil, errors.New("cannot encode staged upload preparation")
	}
	row.Record["preparation"] = encoded
	return json.Marshal(row.Record)
}
