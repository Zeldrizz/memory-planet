package witness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

// Heads captures independently committed partition tips. The immutable prefix
// below each tip can be traversed after writers advance or the site is fenced.
func (l *Ledger) Heads(ctx context.Context) ([]Head, string, error) {
	if _, _, err := l.readCatalogue(ctx); err != nil {
		return nil, "", err
	}
	heads, err := l.heads(ctx)
	if err != nil {
		return nil, "", err
	}
	return heads, hashVector(heads), nil
}

// Summary derives receipt coverage from the independent chains, never from a
// count supplied by either data volume. Duplicate transport attempts may add a
// log slot, but identical event IDs occupy one receipt in the resulting index.
func (l *Ledger) Summary(ctx context.Context, heads []Head) (wire.ManifestSummary, error) {
	var summary wire.ManifestSummary
	if len(heads) != l.config.Partitions {
		return summary, ErrCorrupt
	}
	directory, err := os.MkdirTemp("", "memoryplanet-witness-index-")
	if err != nil {
		return summary, err
	}
	defer os.RemoveAll(directory)
	index, err := bolt.Open(filepath.Join(directory, "receipts.db"), 0600, &bolt.Options{NoSync: true, NoFreelistSync: true})
	if err != nil {
		return summary, err
	}
	defer index.Close()
	bucketName := []byte("receipts")
	if err := index.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket(bucketName); return err }); err != nil {
		return summary, err
	}
	var count uint64
	for partition, head := range heads {
		if head.validate(l.config, partition) != nil {
			return summary, ErrCorrupt
		}
		tail, epoch := head.Tail, head.Epoch
		for sequence := head.Sequence; sequence > 0; sequence-- {
			if err := ctx.Err(); err != nil {
				return summary, err
			}
			entry, err := l.readNode(ctx, tail, partition, sequence, epoch)
			if err != nil {
				return summary, err
			}
			if sequence == head.Sequence && (entry.ID != head.LastID || entry.Reference != head.LastReference) {
				return summary, ErrCorrupt
			}
			receipt := wire.Receipt{ID: entry.ID, Reference: entry.Reference}
			raw, err := wire.ReceiptBytes(receipt)
			if err != nil {
				return summary, ErrCorrupt
			}
			err = index.Update(func(tx *bolt.Tx) error {
				bucket := tx.Bucket(bucketName)
				existing := bucket.Get(raw[:16])
				if existing != nil {
					if len(existing) != 32 || hex.EncodeToString(existing) != entry.Reference {
						return ErrCorrupt
					}
					return nil
				}
				if err := bucket.Put(raw[:16], raw[16:]); err != nil {
					return err
				}
				count++
				return nil
			})
			if err != nil {
				return summary, err
			}
			tail, epoch = entry.Previous, entry.Epoch
		}
		if tail != zeroHash {
			return summary, ErrCorrupt
		}
	}
	digest := sha256.New()
	err = index.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(bucketName).Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(key) != 16 || len(value) != 32 {
				return ErrCorrupt
			}
			digest.Write(key)
			digest.Write(value)
		}
		return nil
	})
	if err != nil {
		return summary, err
	}
	raw := digest.Sum(nil)
	var id uuid.UUID
	copy(id[:], raw)
	id[6] = (id[6] & 0x0f) | 0x80
	id[8] = (id[8] & 0x3f) | 0x80
	return wire.ManifestSummary{SnapshotID: id.String(), Count: count, Digest: hex.EncodeToString(raw)}, nil
}

func (l *Ledger) readNode(ctx context.Context, hash string, partition int, sequence, epoch uint64) (node, error) {
	var entry node
	if !validHash(hash) || hash == zeroHash {
		return entry, ErrCorrupt
	}
	raw, _, err := l.objects.get(ctx, "nodes/"+hash[:2]+"/"+hash, 64<<10)
	if err != nil {
		return entry, err
	}
	if wire.HexHash(raw) != hash || decodeCanonical(raw, &entry) != nil {
		return entry, ErrCorrupt
	}
	if entry.Version != 1 ||
		entry.LedgerID != l.config.LedgerID ||
		entry.Partition != partition ||
		entry.Sequence != sequence ||
		entry.Epoch == 0 ||
		entry.Epoch > epoch ||
		!siteName.MatchString(entry.Site) ||
		!validUUID(entry.ID) ||
		l.partition(entry.ID) != partition ||
		!validHash(entry.Reference) ||
		!validHash(entry.Previous) {
		return entry, ErrCorrupt
	}
	if (sequence == 1) != (entry.Previous == zeroHash) {
		return entry, ErrCorrupt
	}
	return entry, nil
}

// VerifySnapshot compares the full independent receipt set with a candidate
// data snapshot. A matching pair of rolled-back volumes is insufficient.
func (l *Ledger) VerifySnapshot(ctx context.Context, candidate wire.ManifestSummary) error {
	heads, _, err := l.Heads(ctx)
	if err != nil {
		return err
	}
	expected, err := l.Summary(ctx, heads)
	if err != nil {
		return err
	}
	if expected != candidate {
		return ErrCorrupt
	}
	return nil
}
