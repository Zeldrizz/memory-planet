package journal

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
)

const indexFilename = "receipts.db"
const indexedValueBytes = 41 // sequence(8), encrypted envelope hash(32), file layout(1)
const legacyFile byte = 0
const prefixedFile byte = 1

var receiptBucket = []byte("receipts")
var sequenceBucket = []byte("sequence")
var metadataBucket = []byte("metadata")

type indexRecord struct {
	Receipt
	Sequence uint64
	Layout   byte
}

func openIndex(path string) (*bolt.DB, error) {
	// Neither acknowledgement durability nor remap safety relies on NoSync.
	return bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond,
		InitialMmapSize: 64 << 20, FreelistType: bolt.FreelistMapType})
}

func decodeRecord(key, value []byte) (indexRecord, error) {
	var result indexRecord
	if len(key) != 16 || len(value) != indexedValueBytes {
		return result, ErrCorrupt
	}
	id, err := uuid.FromBytes(key)
	if err != nil || id == uuid.Nil || value[40] > prefixedFile {
		return result, ErrCorrupt
	}
	result = indexRecord{Receipt: Receipt{ID: id.String(), Reference: hex.EncodeToString(value[8:40])},
		Sequence: binary.BigEndian.Uint64(value[:8]), Layout: value[40]}
	if result.Sequence == 0 {
		return indexRecord{}, ErrCorrupt
	}
	return result, nil
}

func lookupIndex(tx *bolt.Tx, id string) (indexRecord, error) {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id {
		return indexRecord{}, ErrNotFound
	}
	bucket := tx.Bucket(receiptBucket)
	sequence := tx.Bucket(sequenceBucket)
	if bucket == nil || sequence == nil {
		return indexRecord{}, ErrCorrupt
	}
	value := bucket.Get(parsed[:])
	if value == nil {
		return indexRecord{}, ErrNotFound
	}
	record, err := decodeRecord(parsed[:], value)
	if err != nil || record.Sequence > bucket.Sequence() {
		return indexRecord{}, ErrCorrupt
	}
	var order [8]byte
	binary.BigEndian.PutUint64(order[:], record.Sequence)
	if string(sequence.Get(order[:])) != string(parsed[:]) {
		return indexRecord{}, ErrCorrupt
	}
	return record, nil
}

func insertIndex(tx *bolt.Tx, receipt Receipt, layout byte) error {
	parsed, err := uuid.Parse(receipt.ID)
	digest, decodeErr := hex.DecodeString(receipt.Reference)
	if err != nil || parsed == uuid.Nil || parsed.String() != receipt.ID || decodeErr != nil || len(digest) != 32 || layout > prefixedFile {
		return ErrCorrupt
	}
	old, err := lookupIndex(tx, receipt.ID)
	if err == nil {
		if old.Receipt != receipt || old.Layout != layout {
			return ErrConflict
		}
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	bucket := tx.Bucket(receiptBucket)
	sequence, err := bucket.NextSequence()
	if err != nil || sequence == 0 {
		return ErrCorrupt
	}
	var value [indexedValueBytes]byte
	binary.BigEndian.PutUint64(value[:8], sequence)
	copy(value[8:40], digest)
	value[40] = layout
	if err = bucket.Put(parsed[:], value[:]); err != nil {
		return err
	}
	return tx.Bucket(sequenceBucket).Put(value[:8], parsed[:])
}

func (s *Store) recordReceipt(receipt Receipt, layout byte) error {
	// One B+tree transaction synchronizes just changed pages and metadata.
	// Replays neither append an index entry nor advance its sequence.
	return s.index.Update(func(tx *bolt.Tx) error { return insertIndex(tx, receipt, layout) })
}

func (s *Store) verifyIndex(ctx context.Context, storeID string) error {
	return s.index.View(func(tx *bolt.Tx) error {
		metadata := tx.Bucket(metadataBucket)
		receipts := tx.Bucket(receiptBucket)
		sequence := tx.Bucket(sequenceBucket)
		if metadata == nil || receipts == nil || sequence == nil ||
			string(metadata.Get([]byte("store_id"))) != storeID || string(metadata.Get([]byte("complete"))) != "1" {
			return ErrCorrupt
		}
		var count uint64
		cursor := receipts.Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			record, err := decodeRecord(key, value)
			if err != nil {
				return err
			}
			indexed, err := lookupIndex(tx, record.ID)
			if err != nil || indexed != record {
				return ErrCorrupt
			}
			if _, _, err = s.readRecord(record); err != nil {
				return err
			}
			count++
		}
		if count != receipts.Sequence() {
			return ErrCorrupt
		}
		// Check the reverse index as well: phantom sequence entries must not
		// manufacture a later watermark or hide a missing acknowledged UUID.
		var expected uint64
		order := sequence.Cursor()
		for key, id := order.First(); key != nil; key, id = order.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			expected++
			if len(key) != 8 || binary.BigEndian.Uint64(key) != expected || len(id) != 16 {
				return ErrCorrupt
			}
			value := receipts.Get(id)
			if len(value) != indexedValueBytes || binary.BigEndian.Uint64(value[:8]) != expected {
				return ErrCorrupt
			}
		}
		if expected != count {
			return ErrCorrupt
		}
		return nil
	})
}

func (s *Store) loadIndex(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	marker, err := loadIndexMarker(ctx, s.dir)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, indexFilename)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if marker.State == "READY" {
			return fmt.Errorf("required journal index missing")
		}
		if err = s.buildIndex(ctx, marker); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return ErrCorrupt
	}
	s.index, err = openIndex(path)
	if err != nil {
		return errors.New("journal index unavailable")
	}
	if err = s.verifyIndex(ctx, marker.StoreID); err != nil {
		s.index.Close()
		s.index = nil
		return err
	}
	if marker.State != "READY" {
		marker.State = "READY"
		if err = writeIndexMarker(s.dir, marker); err != nil {
			s.index.Close()
			s.index = nil
			return err
		}
	}
	return nil
}
