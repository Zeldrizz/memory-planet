package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	wire "memoryplanet/contracts/privacy"
)

func appendSnapshotFixtures(t *testing.T, store *Store, count int) []Envelope {
	t.Helper()
	events := make([]Envelope, 0, count)
	for range count {
		event := fixture()
		if _, err := store.Append(event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	return events
}

func openSnapshotStore(t *testing.T) (*Store, string) {
	t.Helper()
	directory := privateJournalDirectory(t)
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store, directory
}

func readAllSnapshotPages(t *testing.T, store *Store, first wire.ManifestPage, limit int) wire.ManifestSummary {
	t.Helper()
	var verifier wire.ManifestVerifier
	page := first
	for {
		if err := verifier.Add(page); err != nil {
			t.Fatal(err)
		}
		if page.NextCursor == nil {
			break
		}
		var err error
		page, err = store.ManifestPage(t.Context(), *page.NextCursor, limit)
		if err != nil {
			t.Fatal(err)
		}
	}
	summary, err := verifier.Summary()
	if err != nil {
		t.Fatal(err)
	}
	return summary
}

func TestSnapshotPagesKeepOneCutAcrossAppendAndRestart(t *testing.T) {
	store, directory := openSnapshotStore(t)
	appendSnapshotFixtures(t, store, 7)
	if _, err := store.ManifestPage(t.Context(), "", 2); !errors.Is(err, ErrSnapshotStale) {
		t.Fatal("unpublished view accepted", err)
	}
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	first, err := store.ManifestPage(t.Context(), "", 2)
	if err != nil || len(first.Items) != 2 || first.NextCursor == nil {
		t.Fatal(first, err)
	}
	appendSnapshotFixtures(t, store, 2)
	if _, err := store.ManifestPage(t.Context(), "", 2); !errors.Is(err, ErrSnapshotStale) {
		t.Fatal("tail omitted from a fresh view", err)
	}
	old := readAllSnapshotPages(t, store, first, 1)
	if old.Count != 7 {
		t.Fatal("continuation moved to a newer cut", old)
	}
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	current, err := store.ManifestPage(t.Context(), "", 3)
	if err != nil {
		t.Fatal(err)
	}
	if next := readAllSnapshotPages(t, store, current, 3); next.Count != 9 || next.Digest == old.Digest {
		t.Fatal(next)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if after := readAllSnapshotPages(t, restarted, first, 2); after != old {
		t.Fatal("cursor changed after restart", after)
	}
}

func TestSnapshotContentIdentityIgnoresReplicaInsertionOrder(t *testing.T) {
	first, _ := openSnapshotStore(t)
	second, _ := openSnapshotStore(t)
	events := appendSnapshotFixtures(t, first, 8)
	for i := len(events) - 1; i >= 0; i-- {
		if _, err := second.Append(events[i]); err != nil {
			t.Fatal(err)
		}
	}
	var pages [2]wire.ManifestPage
	for i, store := range []*Store{first, second} {
		if err := store.PrepareManifest(t.Context()); err != nil {
			t.Fatal(err)
		}
		page, err := store.ManifestPage(t.Context(), "", 3)
		if err != nil {
			t.Fatal(err)
		}
		pages[i] = page
	}
	one := readAllSnapshotPages(t, first, pages[0], 3)
	two := readAllSnapshotPages(t, second, pages[1], 1)
	if one != two {
		t.Fatal("equal replica sets have different manifest roots", one, two)
	}
	if _, err := second.ManifestPage(t.Context(), *pages[0].NextCursor, 3); !errors.Is(err, ErrCursor) {
		t.Fatal("foreign store cursor accepted", err)
	}
}

func TestEmptySnapshotAndCanceledPublication(t *testing.T) {
	store, directory := openSnapshotStore(t)
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	first, err := store.ManifestPage(t.Context(), "", wire.MaxManifestPage)
	if err != nil || first.Items == nil || len(first.Items) != 0 || first.Count != 0 || first.NextCursor != nil || first.Digest != wire.HexHash(nil) {
		t.Fatal(first, err)
	}
	old, err := os.ReadFile(filepath.Join(directory, "manifest.current"))
	if err != nil {
		t.Fatal(err)
	}
	appendSnapshotFixtures(t, store, 12)
	canceled := &cancelDuringSnapshot{Context: t.Context(), remaining: 5}
	if err := store.PrepareManifest(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("publication did not stop on cancellation", err)
	}
	after, err := os.ReadFile(filepath.Join(directory, "manifest.current"))
	if err != nil || !bytes.Equal(old, after) {
		t.Fatal("canceled build replaced the completed snapshot", err)
	}
	temporary, err := filepath.Glob(filepath.Join(directory, "snapshots", ".snapshot-*"))
	if err != nil || len(temporary) != 0 {
		t.Fatal("temporary snapshot leaked", temporary, err)
	}
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	current, err := store.ManifestPage(t.Context(), "", 4)
	if err != nil || readAllSnapshotPages(t, store, current, 4).Count != 12 {
		t.Fatal(current, err)
	}
}

type cancelDuringSnapshot struct {
	context.Context
	remaining int
}

func (c *cancelDuringSnapshot) Err() error {
	c.remaining--
	if c.remaining <= 0 {
		return context.Canceled
	}
	return c.Context.Err()
}

func TestSnapshotBatchDoesNotIncludeLaterUUIDs(t *testing.T) {
	store, _ := openSnapshotStore(t)
	for _, id := range []string{"10000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000002"} {
		event := fixture()
		event.ID = id
		if _, err := store.Append(event); err != nil {
			t.Fatal(err)
		}
	}
	cut, err := store.snapshotCut()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"01000000-0000-4000-8000-000000000003", "90000000-0000-4000-8000-000000000004"} {
		event := fixture()
		event.ID = id
		if _, err := store.Append(event); err != nil {
			t.Fatal(err)
		}
	}
	records, _, done, err := store.snapshotBatchAfter(t.Context(), nil, cut.Sequence)
	if err != nil || !done || len(records) != 2 {
		t.Fatal(records, done, err)
	}
	if records[0].ID != "10000000-0000-4000-8000-000000000001" || records[1].ID != "50000000-0000-4000-8000-000000000002" {
		t.Fatal("new UUID leaked into the captured cut", records)
	}
	// The read transaction ended before returning: another durable append works.
	appendSnapshotFixtures(t, store, 1)
}

func TestSnapshotRejectsTamperLossAndTruncation(t *testing.T) {
	for _, kind := range []string{"cursor", "missing-metadata", "truncated-data", "changed-record", "changed-root", "busy", "writer"} {
		t.Run(kind, func(t *testing.T) {
			store, directory := openSnapshotStore(t)
			appendSnapshotFixtures(t, store, 4)
			if err := store.PrepareManifest(t.Context()); err != nil {
				t.Fatal(err)
			}
			first, err := store.ManifestPage(t.Context(), "", 2)
			if err != nil {
				t.Fatal(err)
			}
			cursor := *first.NextCursor
			binaryPath := snapshotFilename(directory, first.SnapshotID, "bin")
			switch kind {
			case "cursor":
				replacement := "A"
				if cursor[:1] == replacement {
					replacement = "B"
				}
				cursor = replacement + cursor[1:]
			case "missing-metadata":
				if err := os.Remove(snapshotFilename(directory, first.SnapshotID, "json")); err != nil {
					t.Fatal(err)
				}
			case "truncated-data":
				if err := os.Truncate(binaryPath, snapshotRecordBytes*3); err != nil {
					t.Fatal(err)
				}
			case "changed-record":
				raw, err := os.ReadFile(binaryPath)
				if err != nil {
					t.Fatal(err)
				}
				raw[3*snapshotRecordBytes+20] ^= 1
				if err := os.WriteFile(binaryPath, raw, 0600); err != nil {
					t.Fatal(err)
				}
				page, err := store.ManifestPage(t.Context(), cursor, 2)
				if err != nil {
					return
				}
				var verifier wire.ManifestVerifier
				if err := verifier.Add(first); err != nil {
					t.Fatal(err)
				}
				if err := verifier.Add(page); err == nil {
					t.Fatal("tampered page passed the complete root check")
				}
				return
			case "changed-root":
				m, err := readSnapshotMetadata(snapshotFilename(directory, first.SnapshotID, "json"))
				if err != nil {
					t.Fatal(err)
				}
				m.Digest = strings.Repeat("a", 64)
				if err := writeSnapshotTestMetadata(directory, m); err != nil {
					t.Fatal(err)
				}
			case "busy":
				store.snapshotMu.Lock()
				err := store.PrepareManifest(t.Context())
				store.snapshotMu.Unlock()
				if !errors.Is(err, ErrSnapshotBusy) {
					t.Fatal(err)
				}
				return
			case "writer":
				other, err := Open(directory)
				if err == nil {
					other.Close()
					t.Fatal("snapshot command could acquire a live writer directory")
				}
				return
			}
			if _, err := store.ManifestPage(t.Context(), cursor, 2); err == nil {
				t.Fatal("damaged snapshot accepted")
			}
		})
	}
}

func TestSnapshotDigestUsesBinaryUUIDAndEncryptedDigest(t *testing.T) {
	store, directory := openSnapshotStore(t)
	appendSnapshotFixtures(t, store, 5)
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	page, err := store.ManifestPage(t.Context(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	for _, item := range page.Items {
		raw, err := wire.ReceiptBytes(item.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		hash.Write(raw[:])
	}
	if hex.EncodeToString(hash.Sum(nil)) != page.Digest {
		t.Fatal("root does not use the specified binary format")
	}
	raw, err := os.ReadFile(snapshotFilename(directory, page.SnapshotID, "bin"))
	if err != nil || len(raw) != 5*snapshotRecordBytes || wire.HexHash(raw) != page.Digest {
		t.Fatal(len(raw), err)
	}
	for _, limit := range []int{0, -1, wire.MaxManifestPage + 1} {
		if _, err := store.ManifestPage(t.Context(), "", limit); !errors.Is(err, ErrCursor) {
			t.Fatal("unbounded page accepted", limit, err)
		}
	}
	// Identical publication reuses the exact immutable artifact.
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(snapshotFilename(directory, page.SnapshotID, "bin"))
	if err != nil || !bytes.Equal(raw, after) {
		t.Fatal("repeat changed snapshot bytes", err)
	}
}

func writeSnapshotTestMetadata(directory string, m snapshotMetadata) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return os.WriteFile(snapshotFilename(directory, m.ID, "json"), raw, 0600)
}

func TestSnapshotPagesCrossTheIndexBatchBoundary(t *testing.T) {
	store, _ := openSnapshotStore(t)
	appendSnapshotFixtures(t, store, snapshotBatch+3)
	if err := store.PrepareManifest(t.Context()); err != nil {
		t.Fatal(err)
	}
	first, err := store.ManifestPage(t.Context(), "", snapshotBatch)
	if err != nil || len(first.Items) != snapshotBatch || first.NextCursor == nil {
		t.Fatal(len(first.Items), err)
	}
	second, err := store.ManifestPage(t.Context(), *first.NextCursor, snapshotBatch)
	if err != nil || len(second.Items) != 3 || second.NextCursor != nil {
		t.Fatal(len(second.Items), err)
	}
	var verifier wire.ManifestVerifier
	if err := verifier.Add(first); err != nil {
		t.Fatal(err)
	}
	if err := verifier.Add(second); err != nil {
		t.Fatal(err)
	}
	if summary, err := verifier.Summary(); err != nil || summary.Count != snapshotBatch+3 {
		t.Fatal(summary, err)
	}
}
