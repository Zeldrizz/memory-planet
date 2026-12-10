package journal

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

const snapshotRecordBytes = 48
const snapshotBatch = 1024

var ErrSnapshotBusy = errors.New("journal snapshot publisher busy")
var ErrSnapshotStale = errors.New("journal has an unpublished snapshot tail")
var ErrCursor = errors.New("invalid journal manifest cursor")

// snapshotMetadata binds a durable file to this physical store and its exact
// append watermark. Different replica insertion orders may share one content ID.
type snapshotMetadata struct {
	Version  int    `json:"version"`
	ID       string `json:"snapshot_id"`
	StoreID  string `json:"store_id"`
	Sequence uint64 `json:"sequence"`
	Count    uint64 `json:"count"`
	Digest   string `json:"digest"`
}

func snapshotID(digest []byte) string {
	var id uuid.UUID
	copy(id[:], digest)
	id[6] = (id[6] & 0x0f) | 0x80 // Content-derived UUIDv8; SHA-256 remains the integrity check.
	id[8] = (id[8] & 0x3f) | 0x80
	return id.String()
}

func (m snapshotMetadata) validate() error {
	id, err := uuid.Parse(m.ID)
	storeID, storeErr := uuid.Parse(m.StoreID)
	digest, hashErr := hex.DecodeString(m.Digest)
	if err != nil || storeErr != nil || hashErr != nil || len(digest) != sha256.Size ||
		hex.EncodeToString(digest) != m.Digest || m.Version != 1 || id == uuid.Nil || id.String() != m.ID || storeID == uuid.Nil || storeID.String() != m.StoreID ||
		m.Sequence != m.Count || m.ID != snapshotID(digest) || m.Count > (1<<63-1)/snapshotRecordBytes {
		return ErrCorrupt
	}
	return nil
}

func (s *Store) snapshotCut() (snapshotMetadata, error) {
	var m snapshotMetadata
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.index == nil || s.lock == nil {
		return m, errors.New("journal closed")
	}
	err := s.index.Update(func(tx *bolt.Tx) error {
		metadata := tx.Bucket(metadataBucket)
		receipts := tx.Bucket(receiptBucket)
		if metadata == nil || receipts == nil {
			return ErrCorrupt
		}
		key := metadata.Get([]byte("cursor_key"))
		if key == nil {
			key = make([]byte, sha256.Size)
			if _, err := rand.Read(key); err != nil {
				return err
			}
			if err := metadata.Put([]byte("cursor_key"), key); err != nil {
				return err
			}
		} else if len(key) != sha256.Size {
			return ErrCorrupt
		}
		m = snapshotMetadata{Version: 1, StoreID: string(metadata.Get([]byte("store_id"))), Sequence: receipts.Sequence(), Count: receipts.Sequence()}
		return nil
	})
	return m, err
}

// snapshotBatchAfter releases both the writer mutex and bbolt read transaction
// after at most 1024 inspected keys. A slow disk or a large snapshot therefore
// does not pin the write transaction or mmap while envelopes are being verified.
func (s *Store) snapshotBatchAfter(ctx context.Context, after []byte, cut uint64) ([]indexRecord, []byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.index == nil || s.lock == nil {
		return nil, nil, false, errors.New("journal closed")
	}
	records := make([]indexRecord, 0, snapshotBatch)
	var last []byte
	done := false
	err := s.index.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(receiptBucket)
		if bucket == nil || bucket.Sequence() < cut {
			return ErrCorrupt
		}
		cursor := bucket.Cursor()
		key, value := cursor.First()
		if len(after) != 0 {
			key, value = cursor.Seek(after)
			if bytes.Equal(key, after) {
				key, value = cursor.Next()
			}
		}
		for inspected := 0; key != nil && inspected < snapshotBatch; inspected++ {
			record, err := decodeRecord(key, value)
			if err != nil {
				return err
			}
			indexed, err := lookupIndex(tx, record.ID)
			if err != nil || indexed != record {
				return ErrCorrupt
			}
			last = append(last[:0], key...)
			if record.Sequence <= cut {
				records = append(records, record)
			}
			key, value = cursor.Next()
		}
		done = key == nil
		return nil
	})
	return records, last, done, err
}

// PrepareManifest is an explicit publisher operation, separate from a bounded
// page read. The offline operator command uses it with the replica closed to
// writers. It may also capture a live append-only cut: later appends are excluded
// and first-page reads refuse a stale cut. This is not a cross-region fence.
func (s *Store) PrepareManifest(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.snapshotMu.TryLock() {
		return ErrSnapshotBusy
	}
	defer s.snapshotMu.Unlock()
	m, err := s.snapshotCut()
	if err != nil {
		return err
	}
	if err = privateDirectory(s.dir, "snapshots"); err != nil {
		return err
	}
	directory := filepath.Join(s.dir, "snapshots")
	file, err := os.CreateTemp(directory, ".snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	hash := sha256.New()
	output := bufio.NewWriterSize(io.MultiWriter(file, hash), 64<<10)
	var after []byte
	var count uint64
	for {
		records, last, done, err := s.snapshotBatchAfter(ctx, after, m.Sequence)
		if err != nil {
			return err
		}
		for _, record := range records {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, _, err := s.readRecord(record); err != nil {
				return err
			}
			raw, err := wire.ReceiptBytes(record.Receipt)
			if err != nil {
				return ErrCorrupt
			}
			if _, err = output.Write(raw[:]); err != nil {
				return err
			}
			count++
		}
		if done {
			break
		}
		after = last
	}
	if count != m.Count {
		return ErrCorrupt
	}
	if err = output.Flush(); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	digest := hash.Sum(nil)
	m.Digest = hex.EncodeToString(digest)
	m.ID = snapshotID(digest)
	if err = m.validate(); err != nil {
		return err
	}
	path := filepath.Join(directory, m.ID+".bin")
	if err = os.Link(file.Name(), path); errors.Is(err, os.ErrExist) {
		err = verifySnapshotFile(path, m)
	}
	if err != nil {
		return err
	}
	if err = syncDirectory(directory); err != nil {
		return err
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err = publishSnapshotMetadata(directory, m.ID+".json", raw); err != nil {
		return err
	}
	// Publication of this pointer is last: interrupted builds cannot replace the
	// previous complete snapshot with a truncated file or partially written JSON.
	return durableReplace(s.dir, "manifest.current", raw)
}

func publishSnapshotMetadata(directory, name string, raw []byte) error {
	path := filepath.Join(directory, name)
	existing, err := readSmallFile(path, 4096)
	if err == nil {
		if !bytes.Equal(existing, raw) {
			return ErrCorrupt
		}
		return syncExistingFile(path)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return publishEvent(path, raw)
}

func openSnapshotFile(path string, m snapshotMetadata) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(m.Count)*snapshotRecordBytes {
		return nil, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func verifySnapshotFile(path string, m snapshotMetadata) error {
	file, err := openSnapshotFile(path, m)
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		return err
	}
	if hex.EncodeToString(hash.Sum(nil)) != m.Digest {
		return ErrCorrupt
	}
	return nil
}

func readSnapshotMetadata(path string) (snapshotMetadata, error) {
	var m snapshotMetadata
	raw, err := readSmallFile(path, 4096)
	if err != nil {
		return m, err
	}
	if json.Unmarshal(raw, &m) != nil || m.validate() != nil {
		return m, ErrCorrupt
	}
	return m, nil
}

func snapshotFilename(directory, id, extension string) string {
	return filepath.Join(directory, "snapshots", fmt.Sprintf("%s.%s", id, extension))
}
