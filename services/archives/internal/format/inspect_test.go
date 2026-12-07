package format

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
)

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

func TestInspectRoundTripAndHostileEntries(t *testing.T) {
	good := fixture(t, nil)
	output := filepath.Join(t.TempDir(), "result")
	report, e := Inspect(good, output, true)
	if e != nil || report.Files != 1 || report.Memories != 1 {
		t.Fatal("inspect", e)
	}
	files, e := os.ReadDir(filepath.Join(output, "files"))
	if e != nil || len(files) != 1 {
		t.Fatal(e)
	}
	original, e := os.ReadFile(filepath.Join(output, "files", files[0].Name()))
	if e != nil || !bytes.Equal(original, []byte("an original attachment\n")) {
		t.Fatal("original changed", e)
	}
	for _, tc := range []struct {
		name   string
		mutate func(map[string][]byte)
	}{
		{"traversal", func(m map[string][]byte) { m["../escape"] = []byte("bad") }},
		{"unknown payload", func(m map[string][]byte) { m["secret.env"] = []byte("bad") }},
		{"file corruption", func(m map[string][]byte) {
			for k := range m {
				if len(k) > 6 && k[:6] == "files/" {
					m[k][0] ^= 1
				}
			}
		}},
		{"metadata corruption", func(m map[string][]byte) { m["memories.ndjson"] = append(m["memories.ndjson"], ' ') }},
		{"future version", func(m map[string][]byte) {
			var h Header
			json.Unmarshal(m["manifest.json"], &h)
			h.Version = 99
			m["manifest.json"], _ = json.Marshal(h)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, e := Inspect(fixture(t, tc.mutate), filepath.Join(t.TempDir(), "out"), false); e == nil {
				t.Fatal("unsafe archive accepted")
			}
		})
	}
}
