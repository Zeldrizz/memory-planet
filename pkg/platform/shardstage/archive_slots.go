package shardstage

import (
	"encoding/json"
	"errors"
)

// ExportSlots keeps the sealed snapshot and only changes its serving fence.
// The item and slot descriptors retain the original identifiers and order.
func ExportSlots(epoch string) func(json.RawMessage) (json.RawMessage, error) {
	return func(raw json.RawMessage) (json.RawMessage, error) {
		var row struct {
			Record map[string]json.RawMessage `json:"record"`
			Owner  string                     `json:"owner"`
			Memory string                     `json:"memory"`
			Source string                     `json:"source_epoch"`
			Active bool                       `json:"active"`
		}
		if err := json.Unmarshal(raw, &row); err != nil || row.Record == nil {
			return nil, errors.New("invalid staged export item")
		}
		if !row.Active {
			return json.Marshal(row.Record)
		}
		var slots []map[string]json.RawMessage
		if err := json.Unmarshal(row.Record["slots"], &slots); err != nil || slots == nil {
			return nil, errors.New("invalid sealed export slots")
		}
		encodedEpoch, err := json.Marshal(epoch)
		if err != nil {
			return nil, err
		}
		type binding struct {
			Owner  string `json:"owner_id"`
			Memory string `json:"memory_id"`
			Epoch  string `json:"recovery_epoch"`
		}
		for _, slot := range slots {
			var source binding
			var fence map[string]json.RawMessage
			if json.Unmarshal(slot["fence"], &source) != nil || json.Unmarshal(slot["fence"], &fence) != nil ||
				source != (binding{row.Owner, row.Memory, row.Source}) || fence == nil {
				return nil, errors.New("source export slot has a different owner, memory or epoch")
			}
			fence["recovery_epoch"] = encodedEpoch
			encoded, err := json.Marshal(fence)
			if err != nil {
				return nil, err
			}
			slot["fence"] = encoded
		}
		encoded, err := json.Marshal(slots)
		if err != nil {
			return nil, err
		}
		row.Record["slots"] = encoded
		return json.Marshal(row.Record)
	}
}
