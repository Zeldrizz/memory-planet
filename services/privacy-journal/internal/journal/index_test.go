package journal

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

func privateJournalDirectory(t *testing.T) string {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "journal")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	return directory
}

func writeLegacyJournal(t *testing.T, directory string, event Envelope) ([]byte, Receipt) {
	t.Helper()
	raw, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	receipt := Receipt{ID: event.ID, Reference: wire.HexHash(raw)}
	if err = os.WriteFile(filepath.Join(directory, event.ID+".json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	index, err := json.Marshal(map[string]string{receipt.ID: receipt.Reference})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(directory, "receipts.index"), index, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(directory, "index.required"), []byte(legacyIndexMarker), 0600); err != nil {
		t.Fatal(err)
	}
	return raw, receipt
}

func TestIndexedUpgradePreservesAcknowledgedLegacyBytes(t *testing.T) {
	directory := privateJournalDirectory(t)
	event := fixture()
	event.SchemaVersion = 0
	event.Producer = ""
	raw, receipt := writeLegacyJournal(t, directory, event)
	oldIndex, err := os.ReadFile(filepath.Join(directory, "receipts.index"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	read, _, err := store.Read(event.ID)
	if err != nil || !bytes.Equal(raw, read) {
		t.Fatal("legacy encrypted bytes changed", err)
	}
	if _, err := store.Append(fixture()); err != nil {
		t.Fatal(err)
	}
	currentIndex, err := os.ReadFile(filepath.Join(directory, "receipts.index"))
	if err != nil || !bytes.Equal(oldIndex, currentIndex) {
		t.Fatal("append rewrote the frozen legacy index", err)
	}
	if err = store.index.View(func(tx *bolt.Tx) error {
		indexed, err := lookupIndex(tx, receipt.ID)
		if err != nil || indexed.Receipt != receipt || indexed.Layout != legacyFile {
			return ErrCorrupt
		}
		return nil
	}); err != nil {
		t.Fatal("legacy receipt was not preserved in the disk index", err)
	}
}

func TestInterruptedIndexBootstrapRecoversWithoutTruncation(t *testing.T) {
	for _, published := range []bool{false, true} {
		t.Run(map[bool]string{false: "partial-temporary", true: "published-before-ready-marker"}[published], func(t *testing.T) {
			directory := privateJournalDirectory(t)
			event := fixture()
			_, receipt := writeLegacyJournal(t, directory, event)
			marker, err := loadIndexMarker(context.Background(), directory)
			if err != nil {
				t.Fatal(err)
			}
			if marker.State != "PREPARING" {
				t.Fatal("bootstrap lacks a durable preparation marker")
			}
			if published {
				if err = (&Store{dir: directory}).buildIndex(context.Background(), marker); err != nil {
					t.Fatal(err)
				}
			} else {
				path := filepath.Join(directory, ".receipts-"+marker.StoreID+".building")
				if err = os.WriteFile(path, []byte("interrupted index pages"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			store, err := Open(directory)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			actual, err := store.Append(event)
			if err != nil || actual != receipt {
				t.Fatal("bootstrap restart changed or lost its receipt", err)
			}
			manifest, err := store.Manifest()
			if err != nil || manifest.Count != 1 {
				t.Fatal("bootstrap published an incomplete or duplicate index", err)
			}
			ready, err := loadIndexMarker(context.Background(), directory)
			if err != nil || ready.State != "READY" || ready.StoreID != marker.StoreID {
				t.Fatal("bootstrap authority changed", err)
			}
		})
	}
}

func TestIndexCannotBeReboundOrReconstructedAfterAcknowledgement(t *testing.T) {
	for _, failure := range []string{"marker-missing", "index-missing", "wrong-store-id", "both-missing"} {
		t.Run(failure, func(t *testing.T) {
			directory := privateJournalDirectory(t)
			store, err := Open(directory)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = store.Append(fixture()); err != nil {
				t.Fatal(err)
			}
			if err = store.Close(); err != nil {
				t.Fatal(err)
			}
			switch failure {
			case "marker-missing":
				if err = os.Remove(filepath.Join(directory, "index.required")); err != nil {
					t.Fatal(err)
				}
			case "index-missing":
				if err = os.Remove(filepath.Join(directory, indexFilename)); err != nil {
					t.Fatal(err)
				}
			case "wrong-store-id":
				marker, err := loadIndexMarker(context.Background(), directory)
				if err != nil {
					t.Fatal(err)
				}
				marker.StoreID = uuid.NewString()
				if err = writeIndexMarker(directory, marker); err != nil {
					t.Fatal(err)
				}
			case "both-missing":
				for _, name := range []string{"index.required", indexFilename} {
					if err = os.Remove(filepath.Join(directory, name)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if opened, err := Open(directory); err == nil {
				opened.Close()
				t.Fatal("acknowledged history was silently reinitialized")
			}
		})
	}
}

func TestIncompleteOrCorruptLegacyIndexIsRejected(t *testing.T) {
	for _, failure := range []string{"missing-file", "wrong-hash", "duplicate-id", "missing-index"} {
		t.Run(failure, func(t *testing.T) {
			directory := privateJournalDirectory(t)
			event := fixture()
			_, receipt := writeLegacyJournal(t, directory, event)
			switch failure {
			case "missing-file":
				if err := os.Remove(filepath.Join(directory, event.ID+".json")); err != nil {
					t.Fatal(err)
				}
			case "wrong-hash":
				if err := os.WriteFile(filepath.Join(directory, event.ID+".json"), []byte("{}"), 0600); err != nil {
					t.Fatal(err)
				}
			case "duplicate-id":
				raw := []byte(`{"` + receipt.ID + `":"` + receipt.Reference + `","` + receipt.ID + `":"` + receipt.Reference + `"}`)
				if err := os.WriteFile(filepath.Join(directory, "receipts.index"), raw, 0600); err != nil {
					t.Fatal(err)
				}
			case "missing-index":
				if err := os.Remove(filepath.Join(directory, "receipts.index")); err != nil {
					t.Fatal(err)
				}
			}
			if store, err := Open(directory); err == nil {
				store.Close()
				t.Fatal("incomplete legacy authority was imported")
			}
		})
	}
}

func TestPrefixedAppendRecoversAnUnindexedDurableFile(t *testing.T) {
	directory := privateJournalDirectory(t)
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	event := fixture()
	raw, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err = store.prepareEventDirectory(event.ID); err != nil {
		t.Fatal(err)
	}
	path := store.eventPath(event.ID, prefixedFile)
	if err = publishEvent(path, raw); err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.Read(event.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("unindexed partial write was exposed", err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	first, err := store.Append(event)
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Append(event)
	if err != nil || first != second || first.Reference != wire.HexHash(raw) {
		t.Fatal("retry changed an immutable receipt", err)
	}
	if err = store.index.View(func(tx *bolt.Tx) error {
		record, err := lookupIndex(tx, event.ID)
		if err != nil || record.Sequence != 1 || tx.Bucket(receiptBucket).Sequence() != 1 {
			return ErrCorrupt
		}
		return nil
	}); err != nil {
		t.Fatal("partial write or replay duplicated a sequence", err)
	}
}

func TestIndexTransactionRollbackDoesNotPublishAReceipt(t *testing.T) {
	store, err := Open(privateJournalDirectory(t))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	event := fixture()
	raw, _ := event.Encode()
	interrupted := errors.New("synthetic failure before index commit")
	err = store.index.Update(func(tx *bolt.Tx) error {
		if err := insertIndex(tx, Receipt{ID: event.ID, Reference: wire.HexHash(raw)}, prefixedFile); err != nil {
			return err
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	if err = store.index.View(func(tx *bolt.Tx) error {
		if _, err := lookupIndex(tx, event.ID); !errors.Is(err, ErrNotFound) {
			return ErrCorrupt
		}
		if tx.Bucket(receiptBucket).Sequence() != 0 {
			return ErrCorrupt
		}
		return nil
	}); err != nil {
		t.Fatal("uncommitted index receipt survived rollback", err)
	}
	actual, err := store.Append(event)
	if err != nil || actual.Reference != wire.HexHash(raw) {
		t.Fatal("rollback prevented a later valid append", err)
	}
}

func TestReverseIndexCorruptionCannotHideOrManufactureEntries(t *testing.T) {
	directory := privateJournalDirectory(t)
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	event := fixture()
	if _, err = store.Append(event); err != nil {
		t.Fatal(err)
	}
	if err = store.index.Update(func(tx *bolt.Tx) error {
		var sequence [8]byte
		binary.BigEndian.PutUint64(sequence[:], 2)
		id := uuid.MustParse(event.ID)
		return tx.Bucket(sequenceBucket).Put(sequence[:], id[:])
	}); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if opened, err := Open(directory); err == nil {
		opened.Close()
		t.Fatal("phantom sequence was accepted")
	}
}

func TestEventPrefixAndSparseIndexStayOrderedAcrossRestart(t *testing.T) {
	directory := privateJournalDirectory(t)
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	events := make([]Envelope, 0, 128)
	for range 128 {
		event := fixture()
		events = append(events, event)
		if _, err = store.Append(event); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(filepath.Join(directory, "events", eventPrefix(event.ID), event.ID+".json")); err != nil {
			t.Fatal("event not stored under its bounded prefix", err)
		}
		if _, err = os.Stat(filepath.Join(directory, event.ID+".json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("new write used the unbounded flat layout")
		}
	}
	before, err := store.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(before.Items); i++ {
		if before.Items[i-1].ID >= before.Items[i].ID {
			t.Fatal("index cursor is not in canonical UUID order")
		}
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	after, err := store.Manifest()
	if err != nil || after.Digest != before.Digest || after.Count != len(events) {
		t.Fatal("restart changed sparse index receipts", err)
	}
}

func TestNewRootHierarchyAndLockFileAreSafe(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "new-parent", "journal")
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Append(fixture()); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Dir(directory), directory} {
		info, err := os.Stat(path)
		if err != nil || info.Mode().Perm() != 0700 {
			t.Fatal("new journal parent is not private", err)
		}
	}
	reopened, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	reopened.Close()
	for _, kind := range []string{"symlink", "hardlink"} {
		t.Run(kind, func(t *testing.T) {
			directory := privateJournalDirectory(t)
			external := filepath.Join(t.TempDir(), "do-not-touch")
			original := []byte("unrelated private file")
			if err := os.WriteFile(external, original, 0600); err != nil {
				t.Fatal(err)
			}
			lock := filepath.Join(directory, "writer.lock")
			var err error
			if kind == "symlink" {
				err = os.Symlink(external, lock)
			} else {
				err = os.Link(external, lock)
			}
			if err != nil {
				t.Fatal(err)
			}
			if opened, err := Open(directory); err == nil {
				opened.Close()
				t.Fatal("aliased writer lock accepted")
			}
			raw, err := os.ReadFile(external)
			if err != nil || !bytes.Equal(raw, original) {
				t.Fatal("journal touched an unrelated file", err)
			}
		})
	}
}
