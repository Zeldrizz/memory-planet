package journal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

const legacyIndexMarker = "memory-planet-journal-index-v1\n"

type indexMarker struct {
	Version      int    `json:"version"`
	StoreID      string `json:"store_id"`
	State        string `json:"state"`
	Source       string `json:"source"`
	LegacyDigest string `json:"legacy_digest,omitempty"`
}

func loadIndexMarker(ctx context.Context, directory string) (indexMarker, error) {
	var marker indexMarker
	path := filepath.Join(directory, "index.required")
	raw, err := readSmallFile(path, 4096)
	if err == nil && string(raw) != legacyIndexMarker {
		if json.Unmarshal(raw, &marker) != nil || marker.Version != 2 || (marker.State != "PREPARING" && marker.State != "READY") ||
			(marker.Source != "legacy-index" && marker.Source != "legacy-files") {
			return marker, ErrCorrupt
		}
		id, err := uuid.Parse(marker.StoreID)
		if err != nil || id == uuid.Nil || id.String() != marker.StoreID {
			return marker, ErrCorrupt
		}
		if marker.Source == "legacy-index" && len(marker.LegacyDigest) != 64 {
			return marker, ErrCorrupt
		}
		return marker, nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return marker, err
	}
	// A present legacy marker forbids silently rebuilding a missing old index.
	legacyRequired := err == nil
	if _, err := os.Lstat(filepath.Join(directory, indexFilename)); err == nil || !errors.Is(err, os.ErrNotExist) {
		return marker, ErrCorrupt
	}
	if err = rejectUnindexedPrefixFiles(directory); err != nil {
		return marker, err
	}
	marker = indexMarker{Version: 2, StoreID: uuid.NewString(), State: "PREPARING", Source: "legacy-files"}
	digest, err := hashLegacyIndex(ctx, directory)
	if err == nil {
		marker.Source = "legacy-index"
		marker.LegacyDigest = digest
	} else if !errors.Is(err, os.ErrNotExist) || legacyRequired {
		return marker, ErrCorrupt
	}
	if err = writeIndexMarker(directory, marker); err != nil {
		return marker, err
	}
	return marker, nil
}

func hashLegacyIndex(ctx context.Context, directory string) (string, error) {
	file, err := os.Open(filepath.Join(directory, "receipts.index"))
	if err != nil {
		return "", err
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return "", ErrCorrupt
	}
	digest := sha256.New()
	if _, err = io.Copy(digest, startupReader{ctx: ctx, source: file}); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func rejectUnindexedPrefixFiles(directory string) error {
	// New-layout envelopes can exist only after READY. Losing both marker and
	// index is not permission to reinterpret their remaining tail as genesis.
	_, err := os.Lstat(filepath.Join(directory, "events"))
	if err == nil {
		return ErrCorrupt
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func writeIndexMarker(directory string, marker indexMarker) error {
	raw, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	return durableReplace(directory, "index.required", raw)
}

func (s *Store) buildIndex(ctx context.Context, marker indexMarker) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	temporary := filepath.Join(s.dir, ".receipts-"+marker.StoreID+".building")
	if info, err := os.Lstat(temporary); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return ErrCorrupt
		}
		if err = os.Remove(temporary); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	index, err := openIndex(temporary)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = index.Close()
		}
	}()
	if err = index.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{receiptBucket, sequenceBucket, metadataBucket} {
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		return tx.Bucket(metadataBucket).Put([]byte("store_id"), []byte(marker.StoreID))
	}); err != nil {
		return err
	}
	// Import in bounded transactions; a crash before final rename can only
	// leave a PREPARING index, never a partial index accepted as authoritative.
	batch := make([]Receipt, 0, 256)
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		err := index.Update(func(tx *bolt.Tx) error {
			for _, receipt := range batch {
				if _, err := lookupIndex(tx, receipt.ID); !errors.Is(err, ErrNotFound) {
					return ErrCorrupt
				}
				if err := insertIndex(tx, receipt, legacyFile); err != nil {
					return err
				}
			}
			return nil
		})
		batch = batch[:0]
		return err
	}
	appendReceipt := func(receipt Receipt) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, event, err := readEnvelope(filepath.Join(s.dir, receipt.ID+".json"), receipt.ID)
		if err != nil || event.ID != receipt.ID || wire.HexHash(raw) != receipt.Reference {
			return ErrCorrupt
		}
		if err = syncExistingFile(filepath.Join(s.dir, receipt.ID+".json")); err != nil {
			return err
		}
		batch = append(batch, receipt)
		if len(batch) == cap(batch) {
			return flush()
		}
		return nil
	}
	if marker.Source == "legacy-index" {
		if err = importLegacyIndex(ctx, s.dir, marker.LegacyDigest, appendReceipt); err != nil {
			return err
		}
	} else if err = importLegacyFiles(ctx, s.dir, appendReceipt); err != nil {
		return err
	}
	if err = flush(); err != nil {
		return err
	}
	if err = index.Update(func(tx *bolt.Tx) error { return tx.Bucket(metadataBucket).Put([]byte("complete"), []byte("1")) }); err != nil {
		return err
	}
	if err = index.Close(); err != nil {
		return err
	}
	closed = true
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(temporary, filepath.Join(s.dir, indexFilename)); err != nil {
		return err
	}
	return syncDirectory(s.dir)
}

func importLegacyIndex(ctx context.Context, directory, digest string, appendReceipt func(Receipt) error) error {
	file, err := os.Open(filepath.Join(directory, "receipts.index"))
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	decoder := json.NewDecoder(io.TeeReader(startupReader{ctx: ctx, source: file}, hash))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return ErrCorrupt
	}
	for decoder.More() {
		if err := ctx.Err(); err != nil {
			return err
		}
		token, err := decoder.Token()
		if err != nil {
			return ErrCorrupt
		}
		id, ok := token.(string)
		if !ok {
			return ErrCorrupt
		}
		var reference string
		if decoder.Decode(&reference) != nil {
			return ErrCorrupt
		}
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil || parsed.String() != id {
			return ErrCorrupt
		}
		if err = appendReceipt(Receipt{ID: id, Reference: reference}); err != nil {
			return err
		}
	}
	if token, err = decoder.Token(); err != nil || token != json.Delim('}') {
		return ErrCorrupt
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF || hex.EncodeToString(hash.Sum(nil)) != digest {
		return ErrCorrupt
	}
	return nil
}

func importLegacyFiles(ctx context.Context, directory string, appendReceipt func(Receipt) error) error {
	root, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := root.Readdirnames(256)
		if err != nil && err != io.EOF {
			return err
		}
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !strings.HasSuffix(name, ".json") {
				continue
			}
			id := strings.TrimSuffix(name, ".json")
			raw, _, err := readEnvelope(filepath.Join(directory, name), id)
			if err != nil {
				return err
			}
			if err = appendReceipt(Receipt{ID: id, Reference: wire.HexHash(raw)}); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}

// A legacy digest or JSON scan must not hide cancellation behind a large file.
type startupReader struct {
	ctx    context.Context
	source io.Reader
}

func (r startupReader) Read(buffer []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.source.Read(buffer)
}
