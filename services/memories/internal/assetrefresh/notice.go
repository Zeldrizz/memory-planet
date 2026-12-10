// Package assetrefresh applies a Media notification through an authoritative
// result read. Messages contain identifiers, never file paths or descriptors.
package assetrefresh

import (
	"bytes"
	"encoding/json"
	"io"

	wire "memoryplanet/contracts/events"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

const Kind = "ASSET_REFRESH"

type Notice struct {
	EventID    string `json:"event_id"`
	Generation int64  `json:"generation"`
	Revision   int64  `json:"revision"`
	Epoch      string `json:"recovery_epoch"`
}

func FromEvent(e wire.Envelope) (Notice, error) {
	if e.Validate() != nil || e.Producer != "media" || e.Type != "media.asset.ready.v1" || e.AggregateType != "asset" {
		return Notice{}, events.ErrUnsupportedEvent
	}
	var data struct {
		AssetID string `json:"asset_id"`
		State   string `json:"state"`
	}
	if decode(e.Data, &data) != nil || data.AssetID != e.AggregateID || data.State != "READY" {
		return Notice{}, events.ErrUnsupportedEvent
	}
	return Notice{EventID: e.ID, Generation: e.Generation, Revision: e.AggregateVersion, Epoch: e.RecoveryEpoch}, nil
}

func FromJob(job jobs.Job) (Notice, error) {
	var n Notice
	if job.Kind != Kind || job.AggregateType != "asset" || !attachment.ValidID(job.OwnerID) || !attachment.ValidID(job.AggregateID) || len(job.Payload) > 2048 || decode(job.Payload, &n) != nil ||
		!attachment.ValidID(n.EventID) || !attachment.ValidID(n.Epoch) || n.Revision < 1 || n.Generation < 1 || job.Generation != n.Generation {
		return Notice{}, fault.New("invalid_request")
	}
	return n, nil
}

func decode(raw []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return fault.New("invalid_request")
	}
	return nil
}
