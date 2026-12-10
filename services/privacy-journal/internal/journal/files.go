package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/google/uuid"
)

func readSmallFile(path string, limit int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, ErrCorrupt
	}
	return raw, nil
}

func readEnvelope(path, id string) ([]byte, Envelope, error) {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id {
		return nil, Envelope{}, ErrCorrupt
	}
	raw, err := readSmallFile(path, 2<<20)
	if err != nil {
		return nil, Envelope{}, err
	}
	var event Envelope
	if json.Unmarshal(raw, &event) != nil || event.Validate() != nil || event.ID != id {
		return nil, Envelope{}, ErrCorrupt
	}
	return raw, event, nil
}

func eventPrefix(id string) string {
	hash := sha256.Sum256([]byte(id))
	return hex.EncodeToString(hash[:2])
}

func (s *Store) eventPath(id string, layout byte) string {
	if layout == legacyFile {
		return filepath.Join(s.dir, id+".json")
	}
	return filepath.Join(s.dir, "events", eventPrefix(id), id+".json")
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func privateDirectory(parent, name string) error {
	path := filepath.Join(parent, name)
	err := os.Mkdir(path, 0700)
	if err == nil {
		return syncDirectory(parent)
	}
	if !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return ErrCorrupt
	}
	return nil
}

func (s *Store) prepareEventDirectory(id string) error {
	if err := privateDirectory(s.dir, "events"); err != nil {
		return err
	}
	return privateDirectory(filepath.Join(s.dir, "events"), eventPrefix(id))
}

func durableReplace(dir, name string, raw []byte) error {
	file, err := os.CreateTemp(dir, ".index-*")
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
	if err = os.Rename(file.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDirectory(dir)
}

// ensureJournalRoot also synchronizes newly created parent entries. Syncing
// only files inside a new directory does not make that directory's name durable.
func ensureJournalRoot(path string) error {
	current := filepath.Clean(path)
	missing := []string{}
	for {
		info, err := os.Lstat(current)
		if err == nil {
			if !info.IsDir() {
				return ErrCorrupt
			}
			if len(missing) == 0 && info.Mode().Perm()&0077 != 0 {
				return ErrCorrupt
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		missing = append(missing, current)
		parent := filepath.Dir(current)
		if parent == current {
			return ErrCorrupt
		}
		current = parent
	}
	for i := len(missing) - 1; i >= 0; i-- {
		path := missing[i]
		if err := privateDirectory(filepath.Dir(path), filepath.Base(path)); err != nil {
			return err
		}
	}
	return nil
}
