package privacysink

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

var capturedReceipts = []byte("receipts")
var capturedOrder = []byte("priority")

// ManifestIndex is a private temporary receipt index, not an authority or a
// journal replica. It becomes readable only after the full network root passes.
type ManifestIndex struct {
	mu             sync.RWMutex
	db             *bolt.DB
	directory      string
	summary        wire.ManifestSummary
	sealed         bool
	priorityFrozen bool
}

func (c Client) Manifest(ctx context.Context) (*ManifestIndex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directory, err := os.MkdirTemp("", "memoryplanet-manifest-*")
	if err != nil {
		return nil, err
	}
	result := &ManifestIndex{directory: directory}
	complete := false
	defer func() {
		if !complete {
			result.Close()
		}
	}()
	// This index is disposable staging. Losing it keeps the restore target
	// closed and restarts capture; it never acknowledges producer durability.
	result.db, err = bolt.Open(filepath.Join(directory, "receipts.db"), 0600, &bolt.Options{NoSync: true, NoFreelistSync: true})
	if err != nil {
		return nil, err
	}
	if err = result.db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{capturedReceipts, capturedOrder} {
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	var count uint64
	summary, err := c.WalkManifest(ctx, func(receipts []wire.Receipt) error {
		return result.db.Update(func(tx *bolt.Tx) error {
			bucket, order := tx.Bucket(capturedReceipts), tx.Bucket(capturedOrder)
			for _, receipt := range receipts {
				raw, err := wire.ReceiptBytes(receipt)
				if err != nil || bucket.Get(raw[:16]) != nil {
					return ErrReceipt
				}
				var value [33]byte
				copy(value[:32], raw[16:])
				value[32] = 3
				var key [17]byte
				key[0] = 3
				copy(key[1:], raw[:16])
				if err := bucket.Put(raw[:16], value[:]); err != nil {
					return err
				}
				if err := order.Put(key[:], raw[16:]); err != nil {
					return err
				}
				count++
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	if count != summary.Count {
		return nil, ErrReceipt
	}
	result.summary = summary
	result.sealed = true
	complete = true
	return result, nil
}

func (m *ManifestIndex) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	if m.db != nil {
		err = m.db.Close()
		m.db = nil
	}
	if m.directory != "" {
		err = errors.Join(err, os.RemoveAll(m.directory))
		m.directory = ""
	}
	m.sealed = false
	return err
}
func (m *ManifestIndex) Validate() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.db == nil || !m.sealed {
		return ErrReceipt
	}
	return nil
}
func (m *ManifestIndex) Summary() wire.ManifestSummary {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.summary
}
func (m *ManifestIndex) Reference(id string) (string, error) {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return "", ErrReceipt
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.db == nil || !m.sealed {
		return "", ErrReceipt
	}
	var reference string
	err = m.db.View(func(tx *bolt.Tx) error {
		value := tx.Bucket(capturedReceipts).Get(parsed[:])
		if len(value) != 33 {
			return ErrReceipt
		}
		reference = hex.EncodeToString(value[:32])
		return nil
	})
	return reference, err
}

func (m *ManifestIndex) SetPriority(id string, priority byte) error {
	if priority > 3 {
		return ErrReceipt
	}
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return ErrReceipt
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.db == nil || !m.sealed || m.priorityFrozen {
		return ErrReceipt
	}
	return m.db.Update(func(tx *bolt.Tx) error {
		receipts, order := tx.Bucket(capturedReceipts), tx.Bucket(capturedOrder)
		old := receipts.Get(parsed[:])
		if len(old) != 33 || old[32] > 3 {
			return ErrReceipt
		}
		var value [33]byte
		copy(value[:], old)
		var key [17]byte
		key[0] = value[32]
		copy(key[1:], parsed[:])
		if err := order.Delete(key[:]); err != nil {
			return err
		}
		key[0] = priority
		value[32] = priority
		if err := order.Put(key[:], value[:32]); err != nil {
			return err
		}
		return receipts.Put(parsed[:], value[:])
	})
}

// Walk releases each bbolt read transaction before invoking callbacks. The
// verification pass may therefore update priorities without pinning a mmap.
func (m *ManifestIndex) Walk(ctx context.Context, byPriority bool, visit func(wire.Receipt) error) error {
	if byPriority {
		m.mu.Lock()
		m.priorityFrozen = true
		m.mu.Unlock()
	}
	var after []byte
	var total uint64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		receipts, last, done, err := m.batch(after, byPriority)
		if err != nil {
			return err
		}
		for _, receipt := range receipts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(receipt); err != nil {
				return err
			}
			total++
		}
		if done {
			break
		}
		after = last
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if total != m.Summary().Count {
		return ErrReceipt
	}
	return nil
}

func (m *ManifestIndex) batch(after []byte, byPriority bool) ([]wire.Receipt, []byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.db == nil || !m.sealed {
		return nil, nil, false, ErrReceipt
	}
	receipts := make([]wire.Receipt, 0, wire.MaxManifestPage)
	var last []byte
	done := false
	err := m.db.View(func(tx *bolt.Tx) error {
		name := capturedReceipts
		if byPriority {
			name = capturedOrder
		}
		bucket := tx.Bucket(name)
		if bucket == nil || tx.Bucket(capturedReceipts) == nil || tx.Bucket(capturedOrder) == nil {
			return ErrReceipt
		}
		cursor := bucket.Cursor()
		key, value := cursor.First()
		if len(after) != 0 {
			key, value = cursor.Seek(after)
			if bytes.Equal(key, after) {
				key, value = cursor.Next()
			}
		}
		for key != nil && len(receipts) < wire.MaxManifestPage {
			idBytes, reference := key, value
			if byPriority {
				if len(key) != 17 || key[0] > 3 || len(value) != 32 {
					return ErrReceipt
				}
				idBytes = key[1:]
				receipt := tx.Bucket(capturedReceipts).Get(idBytes)
				if len(receipt) != 33 || receipt[32] != key[0] || !bytes.Equal(receipt[:32], value) {
					return ErrReceipt
				}
			} else {
				if len(key) != 16 || len(value) != 33 || value[32] > 3 {
					return ErrReceipt
				}
				reference = value[:32]
				var ordered [17]byte
				ordered[0] = value[32]
				copy(ordered[1:], key)
				if !bytes.Equal(tx.Bucket(capturedOrder).Get(ordered[:]), reference) {
					return ErrReceipt
				}
			}
			id, err := uuid.FromBytes(idBytes)
			if err != nil || id == uuid.Nil {
				return ErrReceipt
			}
			receipts = append(receipts, wire.Receipt{ID: id.String(), Reference: hex.EncodeToString(reference)})
			last = append(last[:0], key...)
			key, value = cursor.Next()
		}
		done = key == nil
		return nil
	})
	return receipts, last, done, err
}

var _ wire.ReceiptManifest = (*ManifestIndex)(nil)
