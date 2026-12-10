// Package binding validates asynchronous logical attachment confirmations.
package binding

import (
	"bytes"
	"encoding/json"
	"io"

	"github.com/google/uuid"
	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/events"
)

func FromEvent(e wire.Envelope) (attachments.Binding, error) {
	var data attachments.Binding
	if e.Validate() != nil || e.Producer != "memories" || e.Type != "memories.attachment.bound.v1" || e.AggregateType != "attachment" {
		return data, events.ErrUnsupportedEvent
	}
	var payload struct {
		AssetID  string          `json:"asset_id"`
		MemoryID string          `json:"memory_id"`
		Revision json.RawMessage `json:"revision"`
	}
	decoder := json.NewDecoder(bytes.NewReader(e.Data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&payload) != nil || decoder.Decode(new(any)) != io.EOF ||
		payload.AssetID != e.AggregateID || !validID(payload.MemoryID) {
		return data, events.ErrUnsupportedEvent
	}
	// Omission is allowed; an explicit null or zero is not an integer revision
	// from the contract. The envelope remains the authoritative source.
	if len(payload.Revision) != 0 {
		var supplied int64
		if json.Unmarshal(payload.Revision, &supplied) != nil || supplied != e.AggregateVersion {
			return data, events.ErrUnsupportedEvent
		}
	}
	data = attachments.Binding{AssetID: payload.AssetID, MemoryID: payload.MemoryID, Revision: e.AggregateVersion}
	return data, nil
}

func validID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
