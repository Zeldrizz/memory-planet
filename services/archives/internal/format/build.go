package format

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

type ExportSource interface {
	Page(context.Context, int64) (wire.SnapshotPage, error)
	Included(context.Context, string, string) (bool, error)
	Resolve(context.Context, wire.Slot) (wire.Source, error)
	Open(context.Context, wire.Source) (io.ReadCloser, error)
}
type Built struct {
	File   *os.File
	Bytes  int64
	SHA256 string
	Counts map[string]int64
}
type boundedWriter struct {
	ctx    context.Context
	w      io.Writer
	n, max int64
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > w.max-w.n {
		return 0, fault.New("archive_capacity_exceeded")
	}
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

// Build writes only trusted UUID paths; source bytes are streamed and hashed.
// The caller owns the private scratch directory and closes/removes the result.
func Build(
	ctx context.Context,
	snapshot wire.Snapshot,
	source ExportSource,
	dir string,
	limit int64,
) (Built, error) {
	var out Built
	var library Library
	if json.Unmarshal(snapshot.Library, &library) != nil || library.Validate() != nil {
		return out, fault.New("archive_metadata_invalid")
	}
	out.Counts = map[string]int64{
		"memories":         0,
		"files":            0,
		"skipped_memories": 0,
		"skipped_files":    0,
		"original_bytes":   0,
	}
	file, err := os.OpenFile(filepath.Join(dir, "library.zip"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return out, err
	}
	success := false
	defer func() {
		if !success {
			file.Close()
		}
	}()
	bytes := &boundedWriter{ctx: ctx, w: file, max: min(limit, MaxArchiveBytes)}
	z := zip.NewWriter(bytes)
	metadata, err := os.OpenFile(filepath.Join(dir, "memories.ndjson"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return out, err
	}
	defer metadata.Close()
	hash := sha256.New()
	meta := &boundedWriter{ctx: ctx, w: io.MultiWriter(metadata, hash), max: MaxManifestBytes}
	header := Header{Format: "memory-planet", Version: FormatVersion, ExportedAt: snapshot.At}
	index := indexLibrary(library)
	var after int64
	for {
		page, err := source.Page(ctx, after)
		if err != nil {
			return out, err
		}
		for _, entry := range page.Items {
			if entry.Ordinal != after+1 || entry.Ordinal > snapshot.Count {
				return out, fault.New("archive_snapshot_invalid")
			}
			after = entry.Ordinal
			var item Item
			if err = json.Unmarshal(entry.Item, &item); err != nil || item.Key != entry.MemoryID {
				return out, fault.New("archive_metadata_invalid")
			}
			allowed, err := source.Included(ctx, item.Key, "")
			if err != nil {
				return out, err
			}
			if !allowed {
				header.Skipped = append(header.Skipped, Exclusion{item.Key, "deleted_before_inclusion"})
				out.Counts["skipped_memories"]++
				continue
			}
			item.Files = []File{}
			for _, slot := range entry.Slots {
				physical, err := source.Resolve(ctx, slot)
				if err != nil {
					return out, err
				}
				if physical.Skipped != "" {
					item.Skipped = append(item.Skipped, slot.Fence.AssetID+":"+physical.Skipped)
					continue
				}
				if physical.AssetID != slot.Fence.AssetID || physical.MemoryID != item.Key ||
					!validKey(physical.PinID) ||
					!validHash(physical.SHA256) {
					return out, fault.New("archive_snapshot_invalid")
				}
				allowed, err = source.Included(ctx, item.Key, physical.AssetID)
				if err != nil {
					return out, err
				}
				if !allowed {
					item.Skipped = append(item.Skipped, physical.AssetID+":deleted_before_inclusion")
					continue
				}
				f := File{
					Key:           physical.AssetID,
					Path:          "files/" + physical.AssetID,
					Name:          physical.Filename,
					DisplayName:   slot.DisplayName,
					Caption:       slot.Caption,
					Kind:          slot.Kind,
					Bytes:         physical.Bytes,
					SHA256:        physical.SHA256,
					SourceQuality: physical.SourceQuality,
				}
				if out.Counts["files"] >= MaxFiles || f.Bytes < 1 || f.Bytes > 2<<30 {
					return out, fault.New("archive_metadata_limit")
				}
				reader, err := source.Open(ctx, physical)
				if err != nil {
					return out, err
				}
				target, err := z.CreateHeader(&zip.FileHeader{Name: f.Path, Method: zip.Store})
				if err != nil {
					reader.Close()
					return out, err
				}
				digest := sha256.New()
				n, err := io.CopyBuffer(
					io.MultiWriter(target, digest),
					io.LimitReader(reader, f.Bytes+1),
					make([]byte, 64<<10),
				)
				reader.Close()
				if err != nil {
					return out, err
				}
				if n != f.Bytes || hex.EncodeToString(digest.Sum(nil)) != f.SHA256 {
					return out, fault.New("archive_original_integrity")
				}
				item.Files = append(item.Files, f)
				out.Counts["files"]++
				out.Counts["original_bytes"] += n
			}
			if err = item.validate(index); err != nil {
				return out, fault.New("archive_metadata_invalid")
			}
			line, err := json.Marshal(item)
			if err != nil {
				return out, err
			}
			if len(line)+1 >= MaxLineBytes {
				return out, fault.New("archive_metadata_limit")
			}
			if _, err = meta.Write(append(line, '\n')); err != nil {
				return out, err
			}
			out.Counts["memories"]++
			out.Counts["skipped_files"] += int64(len(item.Skipped))
		}
		if page.Next == 0 {
			if after != snapshot.Count {
				return out, fault.New("archive_snapshot_invalid")
			}
			break
		}
		if page.Next != after || len(page.Items) == 0 {
			return out, fault.New("archive_snapshot_invalid")
		}
	}
	header.MemoryCount = int(out.Counts["memories"])
	header.MemoriesBytes = meta.n
	header.MemoriesSHA256 = hex.EncodeToString(hash.Sum(nil))
	if _, err = metadata.Seek(0, io.SeekStart); err != nil {
		return out, err
	}
	target, err := z.CreateHeader(&zip.FileHeader{Name: "memories.ndjson", Method: zip.Store})
	if err != nil {
		return out, err
	}
	if _, err = io.Copy(target, metadata); err != nil {
		return out, err
	}
	lib, err := json.Marshal(library)
	if err != nil {
		return out, err
	}
	if len(lib) > 16<<20 {
		return out, fault.New("archive_library_limit")
	}
	header.LibrarySHA256 = digest(lib)
	header.LibraryBytes = int64(len(lib))
	if err = zipEntry(z, "library.json", lib); err != nil {
		return out, err
	}
	raw, err := json.Marshal(header)
	if err != nil {
		return out, err
	}
	if err = zipEntry(z, "manifest.json", raw); err != nil {
		return out, err
	}
	if err = z.Close(); err != nil {
		return out, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return out, err
	}
	hash.Reset()
	n, err := io.CopyBuffer(hash, file, make([]byte, 64<<10))
	if err != nil {
		return out, err
	}
	if n != bytes.n {
		return out, fault.New("storage_integrity_error")
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return out, err
	}
	out.File = file
	out.Bytes = n
	out.SHA256 = hex.EncodeToString(hash.Sum(nil))
	out.Counts["archive_bytes"] = n
	success = true
	return out, nil
}
func zipEntry(z *zip.Writer, name string, data []byte) error {
	w, err := z.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}
