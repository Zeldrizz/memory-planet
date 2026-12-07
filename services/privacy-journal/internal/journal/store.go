// Package journal stores encrypted privacy intents independently of application
// database backups. Acknowledgement follows file and directory fsync, not write().
package journal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	wire "memoryplanet/contracts/privacy"
)

type Envelope = wire.Envelope
type Receipt = wire.Receipt

type Store struct {
	dir   string
	mu    sync.Mutex
	index map[string]string
	lock  *os.File
}

func Open(dir string) (*Store, error) {
	if dir == "" {
		return nil, fmt.Errorf("journal directory required")
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		return nil, e
	}
	info, e := os.Stat(dir)
	if e != nil {
		return nil, e
	}
	if info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("journal directory must be private")
	}
	s := &Store{dir: dir}
	s.lock, e = os.OpenFile(filepath.Join(dir, "writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	if e = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		s.lock.Close()
		return nil, fmt.Errorf("journal directory already has a writer")
	}
	if e := s.loadIndex(); e != nil {
		s.Close()
		return nil, e
	}
	return s, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock != nil {
		err := s.lock.Close()
		s.lock = nil
		return err
	}
	return nil
}

func (s *Store) Append(e Envelope) (Receipt, error) {
	if err := e.Validate(); err != nil {
		return Receipt{}, err
	}
	b, err := json.Marshal(e)
	if err != nil {
		return Receipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return Receipt{}, errors.New("journal closed")
	}
	path := filepath.Join(s.dir, e.ID+".json")
	receipt := Receipt{ID: e.ID, Reference: wire.HexHash(b)}
	if old, err := os.ReadFile(path); err == nil {
		if !bytes.Equal(old, b) {
			return Receipt{}, fmt.Errorf("immutable event conflict")
		}
		// A previous attempt may have linked the event before directory fsync
		// or index publication failed. Complete both durability steps on retry.
		if err = s.recordReceipt(receipt); err != nil {
			return Receipt{}, err
		}
		return receipt, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return Receipt{}, err
	}
	file, err := os.CreateTemp(s.dir, ".append-*")
	if err != nil {
		return Receipt{}, err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(b); err != nil {
		file.Close()
		return Receipt{}, err
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return Receipt{}, err
	}
	if err = file.Close(); err != nil {
		return Receipt{}, err
	}
	// link publishes an already durable complete inode and cannot overwrite an ID.
	if err = os.Link(file.Name(), path); err != nil {
		return Receipt{}, err
	}
	directory, err := os.Open(s.dir)
	if err != nil {
		return Receipt{}, err
	}
	defer directory.Close()
	if err = directory.Sync(); err != nil {
		return Receipt{}, err
	}
	if err = s.recordReceipt(receipt); err != nil {
		return Receipt{}, err
	}
	return receipt, nil
}
