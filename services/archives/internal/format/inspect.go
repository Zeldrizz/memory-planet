package format

import (
	"archive/zip"
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
)

// Inspect is invoked only in the OS sandbox for user-supplied archives. No ZIP
// path is used as a filesystem path: only validated UUIDs address extracted files.
func Inspect(input, output string, extract bool) (Report, error) {
	var report Report
	z, e := zip.OpenReader(input)
	if e != nil {
		return report, invalid("invalid_zip")
	}
	defer z.Close()
	if len(z.File) > MaxFiles+3 {
		return report, invalid("archive_entry_limit")
	}
	entries := map[string]*zip.File{}
	var expanded uint64
	for _, f := range z.File {
		if entries[f.Name] != nil || !f.Mode().IsRegular() ||
			(f.Method != zip.Store && f.Method != zip.Deflate) {
			return report, invalid("unsafe_archive_entry")
		}
		allowed := f.Name == "manifest.json" || f.Name == "library.json" || f.Name == "memories.ndjson"
		if !allowed {
			allowed = len(f.Name) == 42 && f.Name[:6] == "files/" && validKey(f.Name[6:])
		}
		if !allowed || f.UncompressedSize64 > uint64(MaxExpandedBytes)-expanded {
			return report, invalid("archive_expansion_limit")
		}
		expanded += f.UncompressedSize64
		if f.UncompressedSize64 > 1<<20 && f.UncompressedSize64/1000 > f.CompressedSize64 {
			return report, invalid("archive_compression_ratio")
		}
		entries[f.Name] = f
	}
	header, e := readSmall(entries["manifest.json"], 16<<20)
	if e != nil {
		return report, e
	}
	if e = decodeStrict(header, &report.Header); e != nil || report.Header.Validate() != nil {
		return report, invalid("invalid_archive_manifest")
	}
	libBytes, e := readSmall(entries["library.json"], 16<<20)
	if e != nil {
		return report, e
	}
	if int64(len(libBytes)) != report.Header.LibraryBytes || digest(libBytes) != report.Header.LibrarySHA256 {
		return report, invalid("archive_library_integrity")
	}
	var library Library
	if decodeStrict(libBytes, &library) != nil || library.Validate() != nil {
		return report, invalid("invalid_archive_library")
	}
	libraryKeys := indexLibrary(library)
	metadata := entries["memories.ndjson"]
	if metadata == nil || metadata.UncompressedSize64 != uint64(report.Header.MemoriesBytes) {
		return report, invalid("archive_memory_integrity")
	}
	if e = os.MkdirAll(output, 0700); e != nil {
		return report, e
	}
	if extract {
		if e = os.Mkdir(filepath.Join(output, "files"), 0700); e != nil {
			return report, e
		}
	}
	dest, e := os.OpenFile(filepath.Join(output, "memories.ndjson"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return report, e
	}
	defer dest.Close()
	source, e := metadata.Open()
	if e != nil {
		return report, invalid("archive_memory_read")
	}
	defer source.Close()
	hash := sha256.New()
	scanner := bufio.NewScanner(io.TeeReader(source, hash))
	scanner.Buffer(make([]byte, 64<<10), MaxLineBytes)
	records := map[string]bool{}
	files := map[string]File{}
	encoder := json.NewEncoder(&metadataWriter{target: dest, remaining: MaxManifestBytes})
	for scanner.Scan() {
		var item Item
		if decodeStrict(scanner.Bytes(), &item) != nil || item.validate(libraryKeys) != nil ||
			records[item.Key] {
			return report, invalid("invalid_archive_memory")
		}
		records[item.Key] = true
		report.Memories++
		if report.Memories > MaxMemories {
			return report, invalid("archive_memory_limit")
		}
		for _, f := range item.Files {
			if _, ok := files[f.Path]; ok {
				return report, invalid("duplicate_archive_file")
			}
			entry := entries[f.Path]
			if entry == nil || entry.UncompressedSize64 != uint64(f.Bytes) {
				return report, invalid("archive_file_missing")
			}
			files[f.Path] = f
			report.Bytes += f.Bytes
			report.ReservationBytes += (fileFields{Filename: f.Name, Bytes: f.Bytes}).Reservation()
			report.Files++
			if report.Files > MaxFiles {
				return report, invalid("archive_file_limit")
			}
		}
		if e = encoder.Encode(item); e != nil {
			return report, e
		}
	}
	if scanner.Err() != nil || report.Memories != report.Header.MemoryCount ||
		hex.EncodeToString(hash.Sum(nil)) != report.Header.MemoriesSHA256 {
		return report, invalid("archive_memory_integrity")
	}
	if len(entries) != len(files)+3 {
		return report, invalid("unreferenced_archive_file")
	}
	for name, file := range files {
		r, e := entries[name].Open()
		if e != nil {
			return report, invalid("archive_file_read")
		}
		h := sha256.New()
		var out *os.File
		var target io.Writer = h
		if extract {
			out, e = os.OpenFile(
				filepath.Join(output, "files", file.Key),
				os.O_CREATE|os.O_EXCL|os.O_WRONLY,
				0600,
			)
			if e != nil {
				r.Close()
				return report, e
			}
			target = io.MultiWriter(h, out)
		}
		n, e := io.Copy(target, io.LimitReader(r, file.Bytes+1))
		closeErr := r.Close()
		if out != nil {
			if err := out.Close(); e == nil {
				e = err
			}
		}
		if e != nil || closeErr != nil || n != file.Bytes || hex.EncodeToString(h.Sum(nil)) != file.SHA256 {
			return report, invalid("archive_file_integrity")
		}
	}
	if e = writeJSONFile(filepath.Join(output, "library.json"), library); e != nil {
		return report, e
	}
	if e = writeJSONFile(filepath.Join(output, "report.json"), report); e != nil {
		return report, e
	}
	return report, nil
}

func readSmall(f *zip.File, max int64) ([]byte, error) {
	if f == nil || f.UncompressedSize64 > uint64(max) {
		return nil, invalid("archive_manifest_limit")
	}
	r, e := f.Open()
	if e != nil {
		return nil, invalid("archive_manifest_read")
	}
	defer r.Close()
	b, e := io.ReadAll(io.LimitReader(r, max+1))
	if e != nil || int64(len(b)) > max {
		return nil, invalid("archive_manifest_read")
	}
	return b, nil
}

func decodeStrict(b []byte, target any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if e := d.Decode(target); e != nil {
		return e
	}
	if d.Decode(new(any)) != io.EOF {
		return invalid("trailing_json")
	}
	return nil
}

func digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func writeJSONFile(path string, value any) error {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer f.Close()
	return json.NewEncoder(&metadataWriter{target: f, remaining: 16 << 20}).Encode(value)
}

// Normalization can expand escaped strings. Its output obeys the same byte
// limits as the input so worker disk admission remains an actual upper bound.
type metadataWriter struct {
	target    io.Writer
	remaining int64
}

func (w *metadataWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.remaining {
		return 0, invalid("archive_metadata_limit")
	}
	n, err := w.target.Write(p)
	w.remaining -= int64(n)
	return n, err
}
