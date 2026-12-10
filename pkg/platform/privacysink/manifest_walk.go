package privacysink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

type manifestRequestKey struct{}

var ErrManifestPending = errors.New("privacy manifest publication pending")

// WalkManifest verifies the entire immutable stream with bounded memory. A
// callback may stage receipts, but must not publish replay effects before this
// method returns a successful summary. Only a pending first page is retried.
func (c Client) WalkManifest(ctx context.Context, visit func([]wire.Receipt) error) (wire.ManifestSummary, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Minute)
		defer cancel()
	}
	ctx = context.WithValue(ctx, manifestRequestKey{}, uuid.NewString())
	var verifier wire.ManifestVerifier
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return wire.ManifestSummary{}, err
		}
		query := url.Values{"limit": {"1024"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		raw, err := c.read(ctx, "/internal/v1/manifest?"+query.Encode(), 512<<10)
		if cursor == "" && errors.Is(err, ErrManifestPending) {
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return wire.ManifestSummary{}, ctx.Err()
			case <-timer.C:
			}
			continue
		}
		if err != nil {
			return wire.ManifestSummary{}, err
		}
		var page wire.ManifestPage
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&page) != nil {
			return wire.ManifestSummary{}, ErrReceipt
		}
		var trailing any
		if decoder.Decode(&trailing) != io.EOF {
			return wire.ManifestSummary{}, ErrReceipt
		}
		if verifier.Add(page) != nil {
			return wire.ManifestSummary{}, ErrReceipt
		}
		if visit != nil {
			receipts := make([]wire.Receipt, len(page.Items))
			for i, item := range page.Items {
				receipts[i] = item.Receipt
			}
			if err := visit(receipts); err != nil {
				return wire.ManifestSummary{}, err
			}
		}
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
	}
	if err := ctx.Err(); err != nil {
		return wire.ManifestSummary{}, err
	}
	return verifier.Summary()
}
