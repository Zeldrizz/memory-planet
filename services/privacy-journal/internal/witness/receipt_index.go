package witness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"

	wire "memoryplanet/contracts/privacy"
)

var receiptsBucket = []byte("receipts")

// receiptIndex is disposable working storage. Only independently published S3
// objects are recovery authority; this index never acknowledges an append.
type receiptIndex struct {
	directory string
	db        *bolt.DB
}

func newReceiptIndex() (*receiptIndex, error) {
	directory, err := os.MkdirTemp("", "memoryplanet-witness-index-")
	if err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(directory, "receipts.db"), 0600, &bolt.Options{NoSync: true, NoFreelistSync: true})
	if err != nil {
		os.RemoveAll(directory)
		return nil, err
	}
	index := &receiptIndex{directory: directory, db: db}
	if err := db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket(receiptsBucket); return err }); err != nil {
		index.Close()
		return nil, err
	}
	return index, nil
}

func (i *receiptIndex) Close() {
	_ = i.db.Close()
	_ = os.RemoveAll(i.directory)
}

// insert commits bounded batches. Replayed transport slots may repeat the same
// immutable receipt; checkpoint streams themselves must contain unique UUIDs.
func (i *receiptIndex) insert(ctx context.Context, receipts []wire.Receipt, replay bool) error {
	return i.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(receiptsBucket)
		for _, receipt := range receipts {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw, err := wire.ReceiptBytes(receipt)
			if err != nil {
				return ErrCorrupt
			}
			if existing := bucket.Get(raw[:16]); existing != nil {
				if !replay || !bytes.Equal(existing, raw[16:]) {
					return ErrCorrupt
				}
				continue
			}
			if err := bucket.Put(raw[:16], raw[16:]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (i *receiptIndex) walk(ctx context.Context, visit func([]byte, []byte) error) error {
	return i.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(receiptsBucket).Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(key) != 16 || len(value) != 32 || bytes.Equal(key, make([]byte, 16)) {
				return ErrCorrupt
			}
			if err := visit(key, value); err != nil {
				return err
			}
		}
		return nil
	})
}

func summaryFromDigest(raw []byte, count uint64) wire.ManifestSummary {
	var id uuid.UUID
	copy(id[:], raw)
	id[6] = (id[6] & 0x0f) | 0x80
	id[8] = (id[8] & 0x3f) | 0x80
	return wire.ManifestSummary{SnapshotID: id.String(), Count: count, Digest: hex.EncodeToString(raw)}
}

func (i *receiptIndex) summary(ctx context.Context) (wire.ManifestSummary, error) {
	hash := sha256.New()
	var count uint64
	err := i.walk(ctx, func(key, value []byte) error { hash.Write(key); hash.Write(value); count++; return nil })
	if err != nil {
		return wire.ManifestSummary{}, err
	}
	return summaryFromDigest(hash.Sum(nil), count), nil
}

func decodeReceipt(raw []byte) (wire.Receipt, error) {
	if len(raw) != 48 {
		return wire.Receipt{}, ErrCorrupt
	}
	id, err := uuid.FromBytes(raw[:16])
	if err != nil || id == uuid.Nil {
		return wire.Receipt{}, ErrCorrupt
	}
	return wire.Receipt{ID: id.String(), Reference: hex.EncodeToString(raw[16:])}, nil
}
