// Package format defines the portable library format. It contains no sessions,
// recipients, storage URLs or credentials; imported content starts private.
package format

import (
	"fmt"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const FormatVersion = 1
const MaxManifestBytes int64 = 512 << 20
const MaxLineBytes = 2 << 20
const MaxMemories = 100000
const MaxFiles = 200000
const MaxArchiveBytes int64 = 32 << 30
const MaxExpandedBytes int64 = 32 << 30

type Header struct {
	Format         string      `json:"format"`
	Version        int         `json:"schema_version"`
	ExportedAt     time.Time   `json:"exported_at"`
	MemoriesSHA256 string      `json:"memories_sha256"`
	MemoriesBytes  int64       `json:"memories_bytes"`
	MemoryCount    int         `json:"memory_count"`
	LibrarySHA256  string      `json:"library_sha256"`
	LibraryBytes   int64       `json:"library_bytes"`
	Skipped        []Exclusion `json:"skipped_memories,omitempty"`
}

type Exclusion struct {
	Key    string `json:"key"`
	Reason string `json:"reason"`
}

type LibraryNode struct {
	Key         string `json:"key"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type Library struct {
	Categories  []LibraryNode `json:"categories"`
	Tags        []LibraryNode `json:"tags"`
	Collections []LibraryNode `json:"collections"`
}

type File struct {
	SourceQuality string `json:"source_quality,omitempty"`
	Key           string `json:"key"`
	Path          string `json:"path"`
	Name          string `json:"filename"`
	DisplayName   string `json:"display_name"`
	Caption       string `json:"caption"`
	Kind          string `json:"kind"`
	Bytes         int64  `json:"bytes"`
	SHA256        string `json:"sha256"`
}

type Item struct {
	Key         string       `json:"key"`
	Version     int64        `json:"source_version"`
	State       string       `json:"source_state"`
	Title       string       `json:"title"`
	Body        string       `json:"body_markdown"`
	Location    *Location    `json:"location"`
	Capture     *CaptureTime `json:"capture_time"`
	Category    string       `json:"category_key"`
	Tags        []string     `json:"tag_keys"`
	Collections []string     `json:"collection_keys"`
	Files       []File       `json:"files"`
	Skipped     []string     `json:"skipped_files,omitempty"`
}

type Report struct {
	Header           Header `json:"header"`
	Files            int    `json:"file_count"`
	Bytes            int64  `json:"original_bytes"`
	Memories         int    `json:"memory_count"`
	ReservationBytes int64  `json:"required_library_bytes"`
}

func validKey(id string) bool { v, e := uuid.Parse(id); return e == nil && v.String() == id }
func (h Header) Validate() error {
	if h.Format != "memory-planet" || h.Version != FormatVersion || h.ExportedAt.IsZero() ||
		h.MemoriesBytes < 0 ||
		h.MemoriesBytes > MaxManifestBytes ||
		h.LibraryBytes < 2 ||
		h.LibraryBytes > 16<<20 ||
		h.MemoryCount < 0 ||
		h.MemoryCount > MaxMemories ||
		!validHash(h.MemoriesSHA256) ||
		!validHash(h.LibrarySHA256) {
		return fmt.Errorf("invalid_archive_manifest")
	}
	return nil
}

func (l Library) Validate() error {
	for index, nodes := range [][]LibraryNode{l.Categories, l.Tags, l.Collections} {
		if len(nodes) > 10000 {
			return fmt.Errorf("archive_library_limit")
		}
		limit := 100
		if index == 2 {
			limit = 200
		}
		seen := map[string]bool{}
		for _, n := range nodes {
			if !validKey(n.Key) || seen[n.Key] || strings.TrimSpace(n.Name) == "" ||
				!utf8.ValidString(n.Name) ||
				utf8.RuneCountInString(n.Name) > limit ||
				utf8.RuneCountInString(n.Description) > 2000 {
				return fmt.Errorf("invalid_archive_library")
			}
			seen[n.Key] = true
		}
	}
	return nil
}

func (i *Item) Validate(l Library) error {
	return i.validate(indexLibrary(l))
}

type libraryIndex struct {
	categories, tags, collections map[string]bool
}

func indexLibrary(l Library) libraryIndex {
	index := func(nodes []LibraryNode) map[string]bool {
		known := make(map[string]bool, len(nodes))
		for _, n := range nodes {
			known[n.Key] = true
		}
		return known
	}
	return libraryIndex{index(l.Categories), index(l.Tags), index(l.Collections)}
}

func (i *Item) validate(l libraryIndex) error {
	if !validKey(i.Key) || i.Version < 1 || (i.State != "DRAFT" && i.State != "PUBLISHED") {
		return fmt.Errorf("invalid_archive_memory")
	}
	in := memoryFields{Title: i.Title, Body: i.Body, Location: i.Location, Capture: i.Capture}
	if e := in.Validate(); e != nil {
		return fmt.Errorf("invalid_archive_memory")
	}
	i.Location = in.Location
	i.Capture = in.Capture
	keys := func(known map[string]bool, refs []string) bool {
		seen := map[string]bool{}
		for _, r := range refs {
			if !known[r] || seen[r] {
				return false
			}
			seen[r] = true
		}
		return true
	}
	if !keys(l.categories, []string{i.Category}) || !keys(l.tags, i.Tags) ||
		!keys(l.collections, i.Collections) ||
		len(i.Tags) > 100 ||
		len(i.Collections) > 100 ||
		len(i.Files) > 1000 {
		return fmt.Errorf("invalid_archive_references")
	}
	seen := map[string]bool{}
	for _, f := range i.Files {
		if (f.SourceQuality != "" && f.SourceQuality != "ORIGINAL" && f.SourceQuality != "OPTIMIZED") ||
			!validKey(f.Key) ||
			seen[f.Key] ||
			f.Path != "files/"+f.Key ||
			path.Clean(f.Path) != f.Path ||
			!validHash(f.SHA256) ||
			utf8.RuneCountInString(f.Caption) > 2000 ||
			utf8.RuneCountInString(f.DisplayName) > 255 {
			return fmt.Errorf("invalid_archive_file")
		}
		seen[f.Key] = true
		in := fileFields{Filename: f.Name, Bytes: f.Bytes, SHA256: f.SHA256}
		if in.Validate(2<<30) != nil || in.Kind() != f.Kind {
			return fmt.Errorf("invalid_archive_file")
		}
	}
	return nil
}
