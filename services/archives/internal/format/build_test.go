package format

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
)

type sourceFixture struct {
	page     wire.SnapshotPage
	physical wire.Source
	data     string
	excluded bool
}

func (s sourceFixture) Page(context.Context, int64) (wire.SnapshotPage, error) { return s.page, nil }
func (s sourceFixture) Included(context.Context, string, string) (bool, error) {
	return !s.excluded, nil
}
func (s sourceFixture) Resolve(context.Context, wire.Slot) (wire.Source, error) {
	return s.physical, nil
}
func (s sourceFixture) Open(context.Context, wire.Source) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(s.data)), nil
}
func TestBuildPortableArchiveAndRejectCorruptedSource(t *testing.T) {
	for _, test := range []struct {
		name                     string
		corrupt, excluded, small bool
	}{{name: "roundtrip"}, {name: "deleted memory", excluded: true}, {name: "checksum failure", corrupt: true}, {name: "capacity exhausted", small: true}} {
		t.Run(test.name, func(t *testing.T) {
			category, memory, asset := uuid.NewString(), uuid.NewString(), uuid.NewString()
			library, _ := json.Marshal(
				Library{
					Categories:  []LibraryNode{{Key: category, Name: "Private"}},
					Tags:        []LibraryNode{},
					Collections: []LibraryNode{},
				},
			)
			item, _ := json.Marshal(
				Item{
					Key:         memory,
					Version:     1,
					State:       "DRAFT",
					Title:       "A moment",
					Category:    category,
					Tags:        []string{},
					Collections: []string{},
				},
			)
			data := "portable attachment"
			hash := sha256.Sum256([]byte(data))
			source := sourceFixture{
				data:     data,
				excluded: test.excluded,
				physical: wire.Source{
					PinID:         uuid.NewString(),
					AssetID:       asset,
					MemoryID:      memory,
					Bytes:         int64(len(data)),
					SHA256:        hex.EncodeToString(hash[:]),
					Filename:      "note.txt",
					SourceQuality: "ORIGINAL",
				},
			}
			source.page = wire.SnapshotPage{
				Items: []wire.SnapshotItem{
					{
						Ordinal:  1,
						MemoryID: memory,
						Item:     item,
						Slots: []wire.Slot{
							{
								Fence:       attachments.Fence{AssetID: asset, MemoryID: memory},
								Kind:        "ATTACHMENT",
								DisplayName: "Note",
							},
						},
					},
				},
			}
			if test.corrupt {
				source.data = "corrupt attachment!"
			}
			limit := int64(1 << 20)
			if test.small {
				limit = 5
			}
			dir := t.TempDir()
			snapshot := wire.Snapshot{Count: 1, At: time.Now().UTC(), Library: library}
			out, err := Build(context.Background(), snapshot, source, dir, limit)
			if test.corrupt {
				if fault.Code(err) != "archive_original_integrity" {
					t.Fatal(err)
				}
				return
			}
			if test.small {
				if fault.Code(err) != "archive_capacity_exceeded" {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			out.File.Close()
			report, err := Inspect(filepath.Join(dir, "library.zip"), filepath.Join(dir, "inspected"), true)
			if err != nil {
				t.Fatal("cannot import generated archive", err)
			}
			if test.excluded {
				if report.Memories != 0 || report.Files != 0 || len(report.Header.Skipped) != 1 {
					t.Fatal(report)
				}
			} else {
				if report.Memories != 1 || report.Files != 1 {
					t.Fatal(report)
				}
				bytes, err := os.ReadFile(filepath.Join(dir, "inspected", "files", asset))
				if err != nil || string(bytes) != data {
					t.Fatal("roundtrip bytes", err)
				}
			}
		})
	}
}
