package privacysink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

func capturePages(count int) ([]wire.ManifestPage, []wire.Receipt) {
	receipts := make([]wire.Receipt, 0, count)
	hash := sha256.New()
	for i := range count {
		id := fmt.Sprintf("%08x-0000-4000-8000-%012x", i+1, i+1)
		receipt := wire.Receipt{ID: id, Reference: wire.HexHash([]byte(id))}
		receipts = append(receipts, receipt)
		raw, _ := wire.ReceiptBytes(receipt)
		hash.Write(raw[:])
	}
	root := hex.EncodeToString(hash.Sum(nil))
	snapshot := uuid.NewString()
	pages := make([]wire.ManifestPage, 0, 2)
	for offset := 0; offset < count || (count == 0 && offset == 0); offset += wire.MaxManifestPage {
		end := min(count, offset+wire.MaxManifestPage)
		items := make([]wire.ManifestReceipt, 0, end-offset)
		for _, receipt := range receipts[offset:end] {
			items = append(items, wire.ManifestReceipt{Receipt: receipt, Digest: receipt.Reference})
		}
		page := wire.ManifestPage{SnapshotID: snapshot, Items: items, Count: uint64(count), Digest: root}
		if end < count {
			cursor := fmt.Sprint(len(pages) + 1)
			page.NextCursor = &cursor
		}
		pages = append(pages, page)
		if count == 0 {
			break
		}
	}
	return pages, receipts
}

func pageClient(t *testing.T, pages []wire.ManifestPage) Client {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		number := 0
		if value := r.URL.Query().Get("cursor"); value != "" {
			if _, err := fmt.Sscan(value, &number); err != nil {
				w.WriteHeader(400)
				return
			}
		}
		if r.URL.Path != "/internal/v1/manifest" || r.URL.Query().Get("limit") != "1024" || number < 0 || number >= len(pages) {
			w.WriteHeader(400)
			return
		}
		if err := json.NewEncoder(w).Encode(pages[number]); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	return Client{Endpoint: server.URL, HTTP: server.Client()}
}

func TestCapturedManifestSpillsReceiptsAndPriorityToDisk(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	pages, receipts := capturePages(wire.MaxManifestPage + 7)
	client := pageClient(t, pages)
	captured, err := client.Manifest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer captured.Close()
	directory := captured.directory
	if info, err := os.Stat(directory); err != nil || info.Mode().Perm() != 0700 {
		t.Fatal("capture is not private", err)
	}
	if captured.Summary().Count != uint64(len(receipts)) || captured.Summary().Digest != pages[0].Digest {
		t.Fatal(captured.Summary())
	}
	for _, receipt := range receipts {
		if reference, err := captured.Reference(receipt.ID); err != nil || reference != receipt.Reference {
			t.Fatal("indexed receipt lost", err)
		}
	}
	classified := 0
	if err := captured.Walk(t.Context(), false, func(receipt wire.Receipt) error {
		priority := byte(classified % 4)
		classified++
		return captured.SetPriority(receipt.ID, priority)
	}); err != nil {
		t.Fatal(err)
	}
	expected := append([]wire.Receipt(nil), receipts...)
	priorities := map[string]int{}
	for i, receipt := range receipts {
		priorities[receipt.ID] = i % 4
	}
	sort.Slice(expected, func(i, j int) bool {
		a, b := expected[i].ID, expected[j].ID
		if priorities[a] != priorities[b] {
			return priorities[a] < priorities[b]
		}
		return a < b
	})
	seen := 0
	if err := captured.Walk(t.Context(), true, func(receipt wire.Receipt) error {
		if receipt != expected[seen] {
			t.Fatal("priority order changed", seen)
		}
		seen++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != len(receipts) {
		t.Fatal("batch boundary omitted receipts", seen)
	}
	if err := captured.SetPriority(receipts[0].ID, 1); err == nil {
		t.Fatal("replay order changed after it was frozen")
	}
	if _, err := captured.Reference(uuid.NewString()); !errors.Is(err, ErrReceipt) {
		t.Fatal("missing receipt accepted", err)
	}
	if err := captured.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(directory); !os.IsNotExist(err) {
		t.Fatal("staging directory leaked", err)
	}
	if captured.Validate() == nil {
		t.Fatal("closed index remained valid")
	}
}

func TestBrokenPageStreamCannotSealOrLeakCapture(t *testing.T) {
	mutations := map[string]func([]wire.ManifestPage){
		"final-digest": func(p []wire.ManifestPage) {
			p[1].Items[0].Reference = strings.Repeat("f", 64)
			p[1].Items[0].Digest = p[1].Items[0].Reference
		},
		"early-end":    func(p []wire.ManifestPage) { p[0].NextCursor = nil },
		"duplicate":    func(p []wire.ManifestPage) { p[1].Items[0] = p[0].Items[0] },
		"new-snapshot": func(p []wire.ManifestPage) { p[1].SnapshotID = uuid.NewString() },
	}
	for name, change := range mutations {
		t.Run(name, func(t *testing.T) {
			directory := t.TempDir()
			t.Setenv("TMPDIR", directory)
			pages, _ := capturePages(wire.MaxManifestPage + 1)
			change(pages)
			client := pageClient(t, pages)
			captured, err := client.Manifest(t.Context())
			if err == nil || captured != nil {
				t.Fatal("unverified capture was published", err)
			}
			entries, err := filepath.Glob(filepath.Join(directory, "memoryplanet-manifest-*"))
			if err != nil || len(entries) != 0 {
				t.Fatal("failed capture leaked receipts", entries, err)
			}
		})
	}
}

func TestPendingManifestWaitRespectsCallerCancellation(t *testing.T) {
	directory := t.TempDir()
	t.Setenv("TMPDIR", directory)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client := Client{Endpoint: server.URL, HTTP: server.Client()}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	captured, err := client.Manifest(ctx)
	if captured != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("pending capture ignored cancellation", err)
	}
	entries, err := filepath.Glob(filepath.Join(directory, "memoryplanet-manifest-*"))
	if err != nil || len(entries) != 0 {
		t.Fatal("canceled capture leaked", entries, err)
	}
}

func TestManifestRetriesKeepOneAttemptAndNewWalkUsesAnother(t *testing.T) {
	pages, _ := capturePages(1)
	var mu sync.Mutex
	seen := map[string]int{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := r.Header.Get(wire.ManifestRequestHeader)
		id, err := uuid.Parse(attempt)
		if err != nil || id == uuid.Nil || id.String() != attempt {
			t.Error("missing canonical manifest attempt")
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		seen[attempt]++
		count := seen[attempt]
		mu.Unlock()
		if count == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(503)
			return
		}
		_ = json.NewEncoder(w).Encode(pages[0])
	}))
	defer server.Close()
	client := Client{Endpoint: server.URL, HTTP: server.Client()}
	for range 2 {
		if _, err := client.WalkManifest(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatal("independent walks reused an abandoned attempt", len(seen))
	}
	for _, requests := range seen {
		if requests != 2 {
			t.Fatal("first-page retry changed its request ID", requests)
		}
	}
}
