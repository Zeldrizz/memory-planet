package journal

import (
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
	"os"
	"path/filepath"
	"strings"
)

// The durable index prevents a missing acknowledged event from looking like a
// shorter, valid history. It is outside database and object-store backups.
func (s *Store) loadIndex() error {
	s.index = map[string]string{}
	b, e := os.ReadFile(filepath.Join(s.dir, "receipts.index"))
	if e == nil {
		if e = json.Unmarshal(b, &s.index); e != nil {
			return e
		}
		for id, digest := range s.index {
			if parsed, e := uuid.Parse(id); e != nil || parsed.String() != id || parsed == uuid.Nil {
				return fmt.Errorf("journal index ID invalid")
			}
			data, e := os.ReadFile(filepath.Join(s.dir, id+".json"))
			if e != nil || wire.HexHash(data) != digest {
				return fmt.Errorf("journal index integrity failure")
			}
		}
		return durableReplace(s.dir, "index.required", []byte("memory-planet-journal-index-v1\n"))
	}
	if !os.IsNotExist(e) {
		return e
	}
	if _, e = os.Stat(filepath.Join(s.dir, "index.required")); !os.IsNotExist(e) {
		return fmt.Errorf("required journal index missing")
	}
	// One-time upgrade of an existing development journal. Deployments must keep
	// the marker and index together thereafter; loss fails closed.
	entries, e := os.ReadDir(s.dir)
	if e != nil {
		return e
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, e := os.ReadFile(filepath.Join(s.dir, entry.Name()))
		if e != nil {
			return e
		}
		var env Envelope
		if json.Unmarshal(data, &env) != nil || env.Validate() != nil || entry.Name() != env.ID+".json" {
			return fmt.Errorf("journal corrupt")
		}
		s.index[env.ID] = wire.HexHash(data)
	}
	if e = s.writeIndex(); e != nil {
		return e
	}
	return durableReplace(s.dir, "index.required", []byte("memory-planet-journal-index-v1\n"))
}

func (s *Store) recordReceipt(r Receipt) error {
	if old, ok := s.index[r.ID]; ok && old != r.Reference {
		return fmt.Errorf("journal receipt conflict")
	}
	old, had := s.index[r.ID]
	s.index[r.ID] = r.Reference
	if e := s.writeIndex(); e != nil {
		if had {
			s.index[r.ID] = old
		} else {
			delete(s.index, r.ID)
		}
		return e
	}
	return nil
}

func (s *Store) writeIndex() error {
	b, e := json.Marshal(s.index)
	if e != nil {
		return e
	}
	return durableReplace(s.dir, "receipts.index", b)
}

func durableReplace(dir, name string, b []byte) error {
	f, e := os.CreateTemp(dir, ".index-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, e = f.Write(b); e != nil {
		return e
	}
	if e = f.Sync(); e != nil {
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	if e = os.Rename(f.Name(), filepath.Join(dir, name)); e != nil {
		return e
	}
	d, e := os.Open(dir)
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}
