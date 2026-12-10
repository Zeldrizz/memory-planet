package journal

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

func fixture() Envelope {
	return Envelope{
		ID:            uuid.NewString(),
		KeyID:         "v1",
		Digest:        wire.HexHash([]byte("synthetic intent")),
		Ciphertext:    make([]byte, 32),
		SchemaVersion: 2,
		Producer:      "memories",
	}
}

func TestLegacyReceiptAndRestart(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "journal")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	legacy := fixture()
	legacy.SchemaVersion = 0
	legacy.Producer = ""
	// Encode the old four-field format separately from the new contract.
	type oldEnvelope struct {
		ID         string `json:"id"`
		KeyID      string `json:"key_id"`
		Digest     string `json:"digest"`
		Ciphertext []byte `json:"ciphertext"`
	}
	oldBytes, err := json.Marshal(oldEnvelope{legacy.ID, legacy.KeyID, legacy.Digest, legacy.Ciphertext})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, legacy.ID+".json"), oldBytes, 0600); err != nil {
		t.Fatal(err)
	}
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(directory); err == nil {
		t.Fatal("second writer accepted")
	}
	first, err := store.Manifest()
	if err != nil || first.Count != 1 || first.Items[0].Reference != wire.HexHash(oldBytes) {
		t.Fatalf("legacy receipt changed: %v", err)
	}
	data, _, err := store.Read(legacy.ID)
	if err != nil || !bytes.Equal(data, oldBytes) {
		t.Fatalf("legacy bytes changed: %v", err)
	}
	current := fixture()
	var group sync.WaitGroup
	for range 4 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := store.Append(current); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	expected, err := store.Manifest()
	if err != nil || expected.Count != 2 {
		t.Fatalf("duplicate append: %v", err)
	}
	modified := current
	modified.Ciphertext = append([]byte(nil), current.Ciphertext...)
	modified.Ciphertext[0] = 1
	if _, err := store.Append(modified); err == nil {
		t.Fatal("immutable record overwritten")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(fixture()); err == nil {
		t.Fatal("closed store accepted write")
	}
	store, err = Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	after, err := store.Manifest()
	if err != nil || after.Digest != expected.Digest {
		t.Fatalf("restart changed receipts: %v", err)
	}
}

func TestMissingAcknowledgedDataFailsClosed(t *testing.T) {
	for _, missing := range []string{"event", "index"} {
		t.Run(missing, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "journal")
			store, err := Open(directory)
			if err != nil {
				t.Fatal(err)
			}
			event := fixture()
			if _, err := store.Append(event); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			path := store.eventPath(event.ID, prefixedFile)
			if missing == "index" {
				path = filepath.Join(directory, indexFilename)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if reopened, err := Open(directory); err == nil {
				reopened.Close()
				t.Fatal("loss of acknowledged data ignored")
			}
		})
	}
}

func TestCorruptEventCannotBeServed(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "journal")
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	event := fixture()
	if _, err := store.Append(event); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.eventPath(event.ID, prefixedFile), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(event.ID); err == nil {
		t.Fatal("corrupt event served")
	}
	if _, err := store.Manifest(); err == nil {
		t.Fatal("corrupt event omitted from manifest")
	}
}
