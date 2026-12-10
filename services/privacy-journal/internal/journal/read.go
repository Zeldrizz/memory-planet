package journal

import (
	"encoding/json"
	"errors"

	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

var ErrConflict = errors.New("immutable journal event conflict")
var ErrNotFound = errors.New("journal event not found")
var ErrCorrupt = errors.New("journal integrity failure")

// Read exposes only a durably indexed event, then verifies its actual file.
func (s *Store) Read(id string) ([]byte, Envelope, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.lock == nil || s.index == nil {
		return nil, Envelope{}, errors.New("journal closed")
	}
	var record indexRecord
	err := s.index.View(func(tx *bolt.Tx) error { var err error; record, err = lookupIndex(tx, id); return err })
	if err != nil {
		return nil, Envelope{}, err
	}
	return s.readRecord(record)
}

func (s *Store) readRecord(record indexRecord) ([]byte, Envelope, error) {
	raw, event, err := readEnvelope(s.eventPath(record.ID, record.Layout), record.ID)
	if err != nil || wire.HexHash(raw) != record.Reference {
		return nil, Envelope{}, ErrCorrupt
	}
	return raw, event, nil
}

// Manifest retains the existing complete-result contract for current callers.
// The UUID B+tree cursor supplies order without an in-memory sort or map.
func (s *Store) Manifest() (wire.Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	manifest := wire.Manifest{Items: []wire.Receipt{}}
	if s.closing || s.lock == nil || s.index == nil {
		return manifest, errors.New("journal closed")
	}
	err := s.index.View(func(tx *bolt.Tx) error {
		receipts := tx.Bucket(receiptBucket)
		if receipts == nil {
			return ErrCorrupt
		}
		cursor := receipts.Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			record, err := decodeRecord(key, value)
			if err != nil {
				return err
			}
			verified, err := lookupIndex(tx, record.ID)
			if err != nil || verified != record {
				return ErrCorrupt
			}
			if _, _, err = s.readRecord(record); err != nil {
				return err
			}
			manifest.Items = append(manifest.Items, record.Receipt)
		}
		if uint64(len(manifest.Items)) != receipts.Sequence() {
			return ErrCorrupt
		}
		return nil
	})
	if err != nil {
		return wire.Manifest{}, err
	}
	manifest.Count = len(manifest.Items)
	raw, err := json.Marshal(manifest.Items)
	if err != nil {
		return wire.Manifest{}, err
	}
	manifest.Digest = wire.HexHash(raw)
	return manifest, nil
}
