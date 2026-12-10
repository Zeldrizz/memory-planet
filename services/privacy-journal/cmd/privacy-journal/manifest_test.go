package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/privacy-journal/internal/journal"
)

func TestOfflineManifestRequiresExistingClosedWriter(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "journal")
	var output bytes.Buffer
	if err := offlineManifest(t.Context(), []string{"--directory", directory}, &output); err == nil {
		t.Fatal("command created an unapproved empty journal")
	}
	if _, err := os.Stat(directory); !os.IsNotExist(err) {
		t.Fatal("missing-directory check mutated the filesystem")
	}
	store, err := journal.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		event := wire.Envelope{ID: uuid.NewString(), KeyID: "test", Digest: strings.Repeat("a", 64), Ciphertext: make([]byte, 28), SchemaVersion: 2, Producer: "memories"}
		if _, err := store.Append(event); err != nil {
			t.Fatal(err)
		}
	}
	if err := offlineManifest(t.Context(), []string{"--directory", directory}, &output); err == nil {
		t.Fatal("command raced a running replica")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	args := []string{"--directory", directory, "--limit", "2"}
	var pages bytes.Buffer
	for {
		output.Reset()
		if err := offlineManifest(t.Context(), args, &output); err != nil {
			t.Fatal(err)
		}
		var page wire.ManifestPage
		if err := json.Unmarshal(output.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		pages.Write(output.Bytes())
		if page.NextCursor == nil {
			break
		}
		args = []string{"--directory", directory, "--limit", "2", "--cursor", *page.NextCursor}
	}
	output.Reset()
	if err := verifyManifestStream(t.Context(), bytes.NewReader(pages.Bytes()), &output); err != nil {
		t.Fatal(err)
	}
	var summary wire.ManifestSummary
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil || summary.Count != 5 {
		t.Fatal(summary, err)
	}
	var complete bytes.Buffer
	if err := offlineManifest(t.Context(), []string{"--directory", directory, "--limit", "2", "--all"}, &complete); err != nil {
		t.Fatal(err)
	}
	var verified bytes.Buffer
	if err := verifyManifestStream(t.Context(), &complete, &verified); err != nil {
		t.Fatal(err)
	}
	// An incomplete or oversized page stream produces no successful attestation.
	for _, input := range []string{"", strings.Split(pages.String(), "\n")[0] + "\n", strings.Repeat("x", 513<<10), pages.String() + "{}\n"} {
		output.Reset()
		if err := verifyManifestStream(t.Context(), strings.NewReader(input), &output); err == nil || output.Len() != 0 {
			t.Fatal("invalid stream produced an attestation", err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := verifyManifestStream(canceled, bytes.NewReader(pages.Bytes()), &output); err == nil {
		t.Fatal("canceled verification succeeded")
	}
}
