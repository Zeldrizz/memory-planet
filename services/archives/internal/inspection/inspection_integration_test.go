//go:build sandboxintegration && linux && amd64

package inspection

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/format"
	"memoryplanet/platform/fault"
)

type Library = format.Library
type LibraryNode = format.LibraryNode
type Item = format.Item
type File = format.File
type Header = format.Header

func digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

func fixture(t *testing.T, mutate func(map[string][]byte)) string {
	t.Helper()
	category := uuid.NewString()
	asset := uuid.NewString()
	content := []byte("an original attachment\n")
	library := Library{
		Categories:  []LibraryNode{{Key: category, Name: "Private"}},
		Tags:        []LibraryNode{},
		Collections: []LibraryNode{},
	}
	item := Item{
		Key:         uuid.NewString(),
		Version:     1,
		State:       "DRAFT",
		Title:       "Remember",
		Category:    category,
		Tags:        []string{},
		Collections: []string{},
		Files: []File{
			{
				Key:         asset,
				Path:        "files/" + asset,
				Name:        "note.txt",
				DisplayName: "Note",
				Kind:        "ATTACHMENT",
				Bytes:       int64(len(content)),
				SHA256:      digest(content),
			},
		},
	}
	lib, _ := json.Marshal(library)
	line, _ := json.Marshal(item)
	line = append(line, '\n')
	head, _ := json.Marshal(
		Header{
			Format:         "memory-planet",
			Version:        1,
			ExportedAt:     time.Now().UTC(),
			MemoriesSHA256: digest(line),
			MemoriesBytes:  int64(len(line)),
			MemoryCount:    1,
			LibrarySHA256:  digest(lib),
			LibraryBytes:   int64(len(lib)),
		},
	)
	entries := map[string][]byte{
		"manifest.json":   head,
		"library.json":    lib,
		"memories.ndjson": line,
		"files/" + asset:  content,
	}
	if mutate != nil {
		mutate(entries)
	}
	target := filepath.Join(t.TempDir(), "library.zip")
	out, e := os.Create(target)
	if e != nil {
		t.Fatal(e)
	}
	z := zip.NewWriter(out)
	for name, b := range entries {
		w, e := z.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = w.Write(b); e != nil {
			t.Fatal(e)
		}
	}
	if e = z.Close(); e != nil {
		t.Fatal(e)
	}
	out.Close()
	return target
}

func TestIsolatedInspection(t *testing.T) {
	inspector := Inspector{Binary: os.Getenv("MP_ARCHIVE_INSPECTOR")}
	if inspector.Binary == "" {
		t.Fatal("real sandbox parser binary required")
	}
	if err := inspector.Check(context.Background(), t.TempDir()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(map[string][]byte)
	}{
		{name: "valid"},
		{name: "traversal", mutate: func(m map[string][]byte) { m["../escape"] = []byte("bad") }},
		{name: "corruption", mutate: func(m map[string][]byte) { m["memories.ndjson"][0] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			report, err := inspector.Inspect(context.Background(), fixture(t, tc.mutate), dir, true)
			if tc.mutate != nil {
				if fault.Code(err) != "invalid_archive" {
					t.Fatalf("invalid ZIP accepted: %v", err)
				}
				return
			}
			if err != nil || report.Files != 1 || report.Memories != 1 {
				t.Fatalf("valid ZIP: %+v %v", report, err)
			}
			entries, err := os.ReadDir(filepath.Join(dir, "files"))
			if err != nil || len(entries) != 1 {
				t.Fatal("extracted file missing", err)
			}
			b, err := os.ReadFile(filepath.Join(dir, "files", entries[0].Name()))
			if err != nil || string(b) != "an original attachment\n" {
				t.Fatal("extracted file changed", err)
			}
		})
	}
}
