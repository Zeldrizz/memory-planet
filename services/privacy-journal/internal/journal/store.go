// Package journal stores encrypted privacy intents independently of application
// backups. Acknowledgement follows file, directory and receipt-index fsync.
package journal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

type Envelope = wire.Envelope
type Receipt = wire.Receipt

type Store struct {
	dir         string
	mu          sync.Mutex
	snapshotMu  sync.Mutex
	index       *bolt.DB
	lock        *os.File
	lifetime    context.Context
	cancel      context.CancelFunc
	closing     bool
	publisher   sync.WaitGroup
	publication *snapshotPublication
}

func Open(directory string) (*Store, error) {
	return OpenContext(context.Background(), directory)
}

// OpenContext bounds initialization with the caller's context. A successful
// Store owns its independent lifetime and must still be closed explicitly.
func OpenContext(ctx context.Context, directory string) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if directory == "" {
		return nil, fmt.Errorf("journal directory required")
	}
	if err := ensureJournalRoot(directory); err != nil {
		return nil, err
	}
	store := &Store{dir: directory}
	store.lifetime, store.cancel = context.WithCancel(context.Background())
	descriptor, err := syscall.Open(filepath.Join(directory, "writer.lock"), syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	store.lock = os.NewFile(uintptr(descriptor), "journal writer lock")
	info, err := store.lock.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		store.lock.Close()
		return nil, ErrCorrupt
	}
	details, ok := info.Sys().(*syscall.Stat_t)
	if !ok || details.Nlink != 1 {
		store.lock.Close()
		return nil, ErrCorrupt
	}
	if err = syscall.Flock(int(store.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		store.lock.Close()
		return nil, fmt.Errorf("journal directory already has a writer")
	}
	if err = store.loadIndex(ctx); err != nil {
		_ = store.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	s.closing = true
	s.cancel()
	s.mu.Unlock()
	s.publisher.Wait()
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	var result error
	if s.index != nil {
		result = s.index.Close()
		s.index = nil
	}
	if s.lock != nil {
		result = errors.Join(result, s.lock.Close())
		s.lock = nil
	}
	return result
}

func (s *Store) Append(event Envelope) (Receipt, error) {
	raw, err := event.Encode()
	if err != nil {
		return Receipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.lock == nil || s.index == nil {
		return Receipt{}, errors.New("journal closed")
	}
	var existing indexRecord
	err = s.index.View(func(tx *bolt.Tx) error { var err error; existing, err = lookupIndex(tx, event.ID); return err })
	if err == nil {
		old, _, err := s.readRecord(existing)
		if err != nil {
			return Receipt{}, err
		}
		if !bytes.Equal(old, raw) {
			return Receipt{}, ErrConflict
		}
		return existing.Receipt, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Receipt{}, err
	}
	receipt := Receipt{ID: event.ID, Reference: wire.HexHash(raw)}
	// An unindexed file may be the durable first half of a canceled append.
	// Preserve its layout on replay, including pre-index legacy envelopes.
	layout := prefixedFile
	old, err := readSmallFile(s.eventPath(event.ID, legacyFile), 2<<20)
	if err == nil {
		if _, otherErr := os.Lstat(s.eventPath(event.ID, prefixedFile)); !errors.Is(otherErr, os.ErrNotExist) {
			return Receipt{}, ErrCorrupt
		}
		layout = legacyFile
	} else if errors.Is(err, os.ErrNotExist) {
		if err = s.prepareEventDirectory(event.ID); err != nil {
			return Receipt{}, err
		}
		old, err = readSmallFile(s.eventPath(event.ID, layout), 2<<20)
	}
	path := s.eventPath(event.ID, layout)
	if err == nil {
		if !bytes.Equal(old, raw) {
			return Receipt{}, ErrConflict
		}
		if err = syncExistingFile(path); err != nil {
			return Receipt{}, err
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err = publishEvent(path, raw); err != nil {
			return Receipt{}, err
		}
	} else {
		return Receipt{}, err
	}
	if err = s.recordReceipt(receipt, layout); err != nil {
		return Receipt{}, err
	}
	return receipt, nil
}

func syncExistingFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	err = file.Sync()
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return syncDirectory(filepath.Dir(path))
}

func publishEvent(path string, raw []byte) error {
	directory := filepath.Dir(path)
	file, err := os.CreateTemp(directory, ".append-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if _, err = file.Write(raw); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Link(file.Name(), path); err != nil {
		return err
	}
	return syncDirectory(directory)
}
