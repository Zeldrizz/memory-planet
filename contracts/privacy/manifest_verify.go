package privacy

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"strings"

	"github.com/google/uuid"
)

var ErrManifest = errors.New("invalid journal manifest")

type ManifestSummary struct {
	SnapshotID string `json:"snapshot_id"`
	Count      uint64 `json:"count"`
	Digest     string `json:"digest"`
}

// ManifestVerifier checks a page stream in constant memory. Callers must not
// open restored data until Summary succeeds, including the final root check.
type ManifestVerifier struct {
	summary  ManifestSummary
	hash     hash.Hash
	previous string
	received uint64
	finished bool
	failed   bool
}

func (v *ManifestVerifier) Add(page ManifestPage) error {
	if v.failed || v.finished {
		v.failed = true
		return ErrManifest
	}
	if err := v.add(page); err != nil {
		v.failed = true
		return err
	}
	return nil
}

func (v *ManifestVerifier) add(page ManifestPage) error {
	id, err := uuid.Parse(page.SnapshotID)
	if err != nil || id == uuid.Nil || id.String() != page.SnapshotID || len(page.Digest) != 64 || strings.Trim(page.Digest, "0123456789abcdef") != "" || page.Items == nil || len(page.Items) > MaxManifestPage {
		return ErrManifest
	}
	summary := ManifestSummary{SnapshotID: page.SnapshotID, Count: page.Count, Digest: page.Digest}
	if v.hash == nil {
		v.summary = summary
		v.hash = sha256.New()
	} else if summary != v.summary {
		return ErrManifest
	}
	if v.received > page.Count || uint64(len(page.Items)) > page.Count-v.received || (page.Count != 0 && len(page.Items) == 0) {
		return ErrManifest
	}
	if page.NextCursor != nil && (len(*page.NextCursor) == 0 || len(*page.NextCursor) > 1024) {
		return ErrManifest
	}
	for _, item := range page.Items {
		if item.Digest != item.Reference || (v.previous != "" && item.ID <= v.previous) {
			return ErrManifest
		}
		raw, err := ReceiptBytes(item.Receipt)
		if err != nil {
			return ErrManifest
		}
		v.hash.Write(raw[:])
		v.previous = item.ID
		v.received++
	}
	if page.NextCursor != nil {
		if v.received >= page.Count {
			return ErrManifest
		}
		return nil
	}
	if v.received != page.Count || hex.EncodeToString(v.hash.Sum(nil)) != page.Digest {
		return ErrManifest
	}
	v.finished = true
	return nil
}

func (v *ManifestVerifier) Summary() (ManifestSummary, error) {
	if v.failed || !v.finished {
		return ManifestSummary{}, ErrManifest
	}
	return v.summary, nil
}
