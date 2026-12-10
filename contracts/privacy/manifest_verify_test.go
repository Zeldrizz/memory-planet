package privacy

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func manifestTestPages() []ManifestPage {
	first := ManifestReceipt{Receipt: Receipt{ID: "10000000-0000-4000-8000-000000000001", Reference: strings.Repeat("a", 64)}, Digest: strings.Repeat("a", 64)}
	second := ManifestReceipt{Receipt: Receipt{ID: "20000000-0000-4000-8000-000000000002", Reference: strings.Repeat("b", 64)}, Digest: strings.Repeat("b", 64)}
	hash := sha256.New()
	for _, item := range []ManifestReceipt{first, second} {
		raw, _ := ReceiptBytes(item.Receipt)
		hash.Write(raw[:])
	}
	cursor := "signed-cursor"
	id := uuid.NewString()
	digest := hex.EncodeToString(hash.Sum(nil))
	return []ManifestPage{
		{SnapshotID: id, NextCursor: &cursor, Items: []ManifestReceipt{first}, Count: 2, Digest: digest},
		{SnapshotID: id, Items: []ManifestReceipt{second}, Count: 2, Digest: digest},
	}
}

func TestManifestVerifierChecksCompleteOrderedSnapshot(t *testing.T) {
	pages := manifestTestPages()
	var verifier ManifestVerifier
	if err := verifier.Add(pages[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.Summary(); err == nil {
		t.Fatal("partial stream passed")
	}
	if err := verifier.Add(pages[1]); err != nil {
		t.Fatal(err)
	}
	summary, err := verifier.Summary()
	if err != nil || summary.Count != 2 || summary.Digest != pages[0].Digest {
		t.Fatal(summary, err)
	}
	if err := verifier.Add(pages[1]); err == nil {
		t.Fatal("trailing page accepted")
	}
}

func TestManifestVerifierRejectsBrokenStream(t *testing.T) {
	cases := map[string]func([]ManifestPage){
		"changed-snapshot": func(p []ManifestPage) { p[1].SnapshotID = uuid.NewString() },
		"changed-count":    func(p []ManifestPage) { p[1].Count = 3 },
		"wrong-root": func(p []ManifestPage) {
			for i := range p {
				p[i].Digest = strings.Repeat("f", 64)
			}
		},
		"early-end":           func(p []ManifestPage) { p[0].NextCursor = nil },
		"duplicate":           func(p []ManifestPage) { p[1].Items[0] = p[0].Items[0] },
		"bad-uuid":            func(p []ManifestPage) { p[1].Items[0].ID = "../bad" },
		"mismatching-receipt": func(p []ManifestPage) { p[1].Items[0].Digest = strings.Repeat("c", 64) },
		"uppercase-digest": func(p []ManifestPage) {
			p[1].Items[0].Digest = strings.Repeat("B", 64)
			p[1].Items[0].Reference = p[1].Items[0].Digest
		},
		"empty-nonfinal":   func(p []ManifestPage) { p[0].Items = nil },
		"cursor-after-end": func(p []ManifestPage) { p[1].NextCursor = p[0].NextCursor },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			pages := manifestTestPages()
			mutate(pages)
			var verifier ManifestVerifier
			for _, page := range pages {
				if err := verifier.Add(page); err != nil {
					break
				}
			}
			if _, err := verifier.Summary(); err == nil {
				t.Fatal("invalid snapshot stream accepted")
			}
		})
	}
	var empty ManifestVerifier
	page := ManifestPage{SnapshotID: uuid.NewString(), Items: []ManifestReceipt{}, Digest: HexHash(nil)}
	if err := empty.Add(page); err != nil {
		t.Fatal(err)
	}
	if summary, err := empty.Summary(); err != nil || summary.Count != 0 {
		t.Fatal(summary, err)
	}
}
