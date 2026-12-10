package journal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// Cancel at a deterministic audit checkpoint without depending on disk speed.
type auditContext struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

func (c *auditContext) Err() error {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

func cancelDuringAudit(t *testing.T, checks int) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &auditContext{Context: ctx, cancel: cancel, remaining: checks}
}

func TestCanceledOpenCreatesNoDirectory(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "journal")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	store, err := OpenContext(ctx, directory)
	if store != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled initialization accepted: %v", err)
	}
	if _, err := os.Lstat(directory); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("canceled initialization created its data directory")
	}
}

func TestCanceledIndexAuditPreservesReceiptsAndReleasesWriter(t *testing.T) {
	directory := privateJournalDirectory(t)
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	for range 64 {
		if _, err := store.Append(fixture()); err != nil {
			t.Fatal(err)
		}
	}
	expected, err := store.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(directory, indexFilename))
	if err != nil {
		t.Fatal(err)
	}

	opened, err := OpenContext(cancelDuringAudit(t, 12), directory)
	if opened != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("incomplete audit accepted: %v", err)
	}
	after, err := os.ReadFile(filepath.Join(directory, indexFilename))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("canceled audit changed its receipt index", err)
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal("writer was not released", err)
	}
	defer reopened.Close()
	actual, err := reopened.Manifest()
	if err != nil || actual.Count != expected.Count || actual.Digest != expected.Digest {
		t.Fatal("canceled audit lost acknowledged receipts", err)
	}
}

func TestCanceledLegacyImportResumesWithoutPublishingPartialIndex(t *testing.T) {
	directory := privateJournalDirectory(t)
	original := make(map[string][]byte)
	for range 64 {
		event := fixture()
		raw, err := event.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, event.ID+".json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		original[event.ID] = raw
	}
	store, err := OpenContext(cancelDuringAudit(t, 12), directory)
	if store != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("partial legacy import accepted: %v", err)
	}
	marker, err := loadIndexMarker(t.Context(), directory)
	if err != nil || marker.State != "PREPARING" {
		t.Fatal("incomplete import was published as ready", err)
	}
	if _, err := os.Lstat(filepath.Join(directory, indexFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("partial import replaced the authoritative index")
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	actual, err := reopened.Manifest()
	if err != nil || actual.Count != len(original) {
		t.Fatal("import omitted receipts", err)
	}
	for id, expected := range original {
		actual, _, err := reopened.Read(id)
		if err != nil || !bytes.Equal(expected, actual) {
			t.Fatal("import changed encrypted bytes", err)
		}
	}
}

func TestLegacyHashHonorsCancellationBetweenReads(t *testing.T) {
	directory := privateJournalDirectory(t)
	if err := os.WriteFile(filepath.Join(directory, "receipts.index"), bytes.Repeat([]byte("x"), 256<<10), 0600); err != nil {
		t.Fatal(err)
	}
	digest, err := hashLegacyIndex(cancelDuringAudit(t, 3), directory)
	if digest != "" || !errors.Is(err, context.Canceled) {
		t.Fatalf("hash ignored cancellation: %v", err)
	}
}

func TestSuccessfulOpenHasIndependentLifetime(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	store, err := OpenContext(ctx, privateJournalDirectory(t))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cancel()
	if _, err := store.Append(fixture()); err != nil {
		t.Fatal("startup context cancellation closed an initialized store", err)
	}
}
