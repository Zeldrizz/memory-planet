package journal

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"slices"
	"strconv"
	"sync"

	wire "memoryplanet/contracts/privacy"
)

func peerCursors(cursor string) ([2]string, error) {
	var cursors [2]string
	if cursor == "" {
		return cursors, nil
	}
	if len(cursor) > 1024 {
		return cursors, ErrCursor
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err != nil {
		return cursors, ErrCursor
	}
	var values []string
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if decoder.Decode(&values) != nil || len(values) != 2 || values[0] == "" || values[1] == "" {
		return cursors, ErrCursor
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		return cursors, ErrCursor
	}
	copy(cursors[:], values)
	return cursors, nil
}

func (p remoteReplica) page(ctx context.Context, cursor string, limit int) (wire.ManifestPage, error) {
	var page wire.ManifestPage
	query := url.Values{"limit": {strconv.Itoa(limit)}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	raw, err := p.read(ctx, "/replica/v1/manifest?"+query.Encode(), 512<<10)
	if err != nil {
		if cursor == "" && errors.Is(err, errReplicaTimeout) {
			return page, ErrSnapshotStale
		}
		return page, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&page) != nil || page.Validate() != nil || len(page.Items) > limit {
		return wire.ManifestPage{}, ErrCorrupt
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		return wire.ManifestPage{}, ErrCorrupt
	}
	return page, nil
}

// Page compares both immutable roots and every returned receipt. Each signed
// local cursor is forwarded to its issuing replica; local insertion sequences
// are never assumed equal across regions.
func (s *Replicated) Page(ctx context.Context, cursor string, limit int) (wire.ManifestPage, error) {
	if limit < 1 || limit > wire.MaxManifestPage {
		return wire.ManifestPage{}, ErrCursor
	}
	cursors, err := peerCursors(cursor)
	if err != nil {
		return wire.ManifestPage{}, err
	}
	var pages [2]wire.ManifestPage
	var failures [2]error
	// Retain the fixed regional index: cursors belong to one physical store.
	first, second := s.replicas[0], s.replicas[1]
	var group sync.WaitGroup
	group.Go(func() { pages[0], failures[0] = first.page(ctx, cursors[0], limit) })
	group.Go(func() { pages[1], failures[1] = second.page(ctx, cursors[1], limit) })
	group.Wait()
	if err := ctx.Err(); err != nil {
		return wire.ManifestPage{}, err
	}
	for _, err := range failures {
		if errors.Is(err, ErrCursor) {
			return wire.ManifestPage{}, ErrCursor
		}
		if errors.Is(err, ErrSnapshotStale) {
			return wire.ManifestPage{}, ErrSnapshotStale
		}
		if err != nil {
			return wire.ManifestPage{}, ErrUnavailable
		}
	}
	a, b := pages[0], pages[1]
	if a.SnapshotID != b.SnapshotID || a.Count != b.Count || a.Digest != b.Digest ||
		(a.NextCursor == nil) != (b.NextCursor == nil) || !slices.Equal(a.Items, b.Items) {
		return wire.ManifestPage{}, ErrCorrupt
	}
	if a.NextCursor != nil {
		raw, err := json.Marshal([2]string{*a.NextCursor, *b.NextCursor})
		if err != nil {
			return wire.ManifestPage{}, err
		}
		combined := base64.RawURLEncoding.EncodeToString(raw)
		if len(combined) > 1024 {
			return wire.ManifestPage{}, ErrCorrupt
		}
		a.NextCursor = &combined
	}
	return a, nil
}
