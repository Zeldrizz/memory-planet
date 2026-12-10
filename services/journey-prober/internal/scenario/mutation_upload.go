package scenario

import (
	"context"
	"encoding/json"
	"time"

	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/probefile"
	"memoryplanet/journey-prober/internal/publicapi"
)

type uploadState struct {
	ID        string `json:"upload_id"`
	MemoryID  string `json:"memory_id"`
	State     string `json:"state"`
	Bytes     int64  `json:"expected_bytes"`
	SHA256    string `json:"expected_sha256"`
	PartSize  int64  `json:"part_size"`
	PartCount int    `json:"part_count"`
}

func (m *Mutations) quota(ctx context.Context) (pending.Quota, error) {
	var wire struct {
		Committed *int64 `json:"committed_bytes"`
		Reserved  *int64 `json:"reserved_bytes"`
		Pending   *int64 `json:"pending_cleanup_bytes"`
	}
	if _, err := m.owner.JSON(ctx, "GET", "/api/v1/me/storage", nil, &wire, publicapi.Call{}); err != nil {
		return pending.Quota{}, err
	}
	if wire.Committed == nil || wire.Reserved == nil || wire.Pending == nil || *wire.Committed < 0 || *wire.Reserved < 0 || *wire.Pending < 0 {
		return pending.Quota{}, ErrResponse
	}
	return pending.Quota{Committed: *wire.Committed, Reserved: *wire.Reserved, Pending: *wire.Pending}, nil
}

func (m *Mutations) upload(ctx context.Context, p *pending.Plan) (pending.Outcome, error) {
	result := pending.Outcome{}
	if err := m.create(ctx, p); err != nil {
		return result, err
	}
	baseline, err := m.quota(ctx)
	if err != nil {
		return result, err
	}
	// Only this scenario writes files. Existing reservations or cleanup would
	// make the account's baseline ambiguous rather than a reliable measurement.
	if baseline.Reserved != 0 || baseline.Pending != 0 {
		return result, ErrResponse
	}
	p.Quota = &baseline
	if err = m.state.Save(p); err != nil {
		return result, err
	}
	started := time.Now()
	result.Measured = true
	err = m.transfer(ctx, p, &result.StatusPolls)
	result.Elapsed = time.Since(started)
	result.Finished = m.now().UTC()
	return result, err
}

func (m *Mutations) transfer(ctx context.Context, p *pending.Plan, polls *uint32) error {
	var raw json.RawMessage
	_, err := m.owner.JSON(ctx, "POST", "/api/v1/memories/"+p.MemoryID+"/uploads?owner_id="+m.fixture.OwnerID,
		map[string]any{"filename": "probe.png", "expected_bytes": len(m.payload), "declared_mime": "image/png", "expected_sha256": m.checksum}, &raw, publicapi.Call{Key: p.Key("admit"), Want: []int{201}})
	if err != nil {
		return err
	}
	var envelope struct {
		Upload json.RawMessage `json:"upload"`
	}
	if json.Unmarshal(raw, &envelope) != nil {
		return ErrResponse
	}
	if len(envelope.Upload) > 0 {
		raw = envelope.Upload
	}
	var state uploadState
	if json.Unmarshal(raw, &state) != nil || !m.validUpload(state, *p) {
		return ErrResponse
	}
	p.UploadID = state.ID
	if err = m.state.Save(p); err != nil {
		return err
	}
	endpoint := "/api/v1/uploads/" + state.ID + "?owner_id=" + m.fixture.OwnerID
	read := func() error {
		*polls++
		_, err := m.owner.JSON(ctx, "GET", endpoint, nil, &state, publicapi.Call{})
		if err != nil {
			return err
		}
		if !m.validUpload(state, *p) {
			return ErrResponse
		}
		return nil
	}
	if state.State != "UPLOADING" {
		if err = poll(ctx, func() (bool, error) {
			if err := read(); err != nil {
				return false, err
			}
			return state.State == "UPLOADING", nil
		}); err != nil {
			return err
		}
	}
	if state.PartCount != 1 || state.PartSize < probefile.Bytes {
		return ErrResponse
	}
	part := map[string]any{"part_number": 1, "bytes": len(m.payload), "sha256": m.checksum}
	var signed struct {
		Parts []struct {
			Number  int               `json:"part_number"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"parts"`
	}
	base := "/api/v1/uploads/" + p.UploadID
	if _, err = m.owner.JSON(ctx, "POST", base+"/part-urls?owner_id="+m.fixture.OwnerID, map[string]any{"parts": []any{part}}, &signed, publicapi.Call{}); err != nil {
		return err
	}
	if len(signed.Parts) != 1 || signed.Parts[0].Number != 1 {
		return ErrResponse
	}
	etag, err := m.owner.PutPart(ctx, signed.Parts[0].URL, signed.Parts[0].Headers, m.payload)
	if err != nil {
		return err
	}
	part["etag"] = etag
	if _, err = m.owner.JSON(ctx, "POST", base+"/complete?owner_id="+m.fixture.OwnerID, map[string]any{"parts": []any{part}, "expected_sha256": m.checksum}, nil, publicapi.Call{Key: p.Key("complete"), Want: []int{200, 202, 204}}); err != nil {
		return err
	}
	return poll(ctx, func() (bool, error) {
		if err := read(); err != nil {
			return false, err
		}
		return state.State == "STORED", nil
	})
}
func (m *Mutations) validUpload(state uploadState, p pending.Plan) bool {
	if !validID(state.ID) || p.UploadID != "" && p.UploadID != state.ID || state.MemoryID != p.MemoryID || state.Bytes != probefile.Bytes || state.SHA256 != m.checksum {
		return false
	}
	switch state.State {
	case "", "FAILED", "CANCELLED", "EXPIRED", "REJECTED", "ABORTED", "ABORTING":
		return false
	}
	return true
}

// Only a valid asynchronous intermediate state is polled. HTTP failures are
// returned immediately, not retried until a measured action happens to pass.
func poll(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		ready, err := check()
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
