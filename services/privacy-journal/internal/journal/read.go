package journal

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"

	wire "memoryplanet/contracts/privacy"
)

var ErrConflict = errors.New("immutable journal event conflict")

var ErrNotFound = errors.New("journal event not found")
var ErrCorrupt = errors.New("journal integrity failure")

// Read exposes only a durable, indexed event and verifies its immutable receipt.
func (s *Store) Read(id string) ([]byte, Envelope, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readLocked(id)
}

func (s *Store) readLocked(id string) ([]byte, Envelope, error) {
	var event Envelope
	if s.lock == nil {
		return nil, event, errors.New("journal closed")
	}
	expected, ok := s.index[id]
	if !ok {
		return nil, event, ErrNotFound
	}
	data, err := os.ReadFile(filepath.Join(s.dir, id+".json"))
	if err != nil || wire.HexHash(data) != expected || json.Unmarshal(data, &event) != nil ||
		event.Validate() != nil ||
		event.ID != id {
		return nil, Envelope{}, ErrCorrupt
	}
	return data, event, nil
}

func (s *Store) Manifest() (wire.Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	manifest := wire.Manifest{Items: []wire.Receipt{}}
	if s.lock == nil {
		return manifest, errors.New("journal closed")
	}
	for id, reference := range s.index {
		if _, _, err := s.readLocked(id); err != nil {
			return wire.Manifest{}, err
		}
		manifest.Items = append(manifest.Items, wire.Receipt{ID: id, Reference: reference})
	}
	sort.Slice(manifest.Items, func(i, j int) bool { return manifest.Items[i].ID < manifest.Items[j].ID })
	manifest.Count = len(manifest.Items)
	data, err := json.Marshal(manifest.Items)
	if err != nil {
		return wire.Manifest{}, err
	}
	manifest.Digest = wire.HexHash(data)
	return manifest, nil
}
