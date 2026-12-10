package journey

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

const ArchiveLimit = 16 << 10

type archive struct {
	Version int                        `json:"version"`
	Created time.Time                  `json:"created"`
	Records map[string]json.RawMessage `json:"records"`
}

// Export copies only the bounded calendar totals in one read transaction. No
// transaction remains open during upload; mutation intents and credentials are
// deliberately not part of this independently restorable history.
func (l *Ledger) Export() ([]byte, error) {
	now := l.now().UTC()
	out := archive{Version: 1, Created: now, Records: map[string]json.RawMessage{}}
	err := l.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if err := validateBucket(b, now); err != nil {
			return err
		}
		return b.ForEach(func(k, v []byte) error {
			if !bytes.Equal(k, versionKey) {
				out.Records[string(k)] = append(json.RawMessage(nil), v...)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(out)
	if len(raw) > ArchiveLimit {
		return nil, ErrState
	}
	return raw, err
}

// Restore publishes a new, validated ledger without overwriting an existing
// file. Restoring an older copy can lose positive observations, never turn
// unobserved calendar intervals into successes.
func Restore(path string, raw []byte) error { return restore(path, raw, time.Now().UTC()) }

func restore(path string, raw []byte, now time.Time) error {
	if path == "" || len(raw) > ArchiveLimit {
		return ErrState
	}
	var in archive
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&in) != nil || d.Decode(new(any)) != io.EOF || in.Version != 1 || in.Created.IsZero() || in.Created.After(now) || len(in.Records) > 24 || in.Records == nil {
		return ErrState
	}
	for key, value := range in.Records {
		if _, err := decode([]byte(key), value, in.Created); err != nil {
			return err
		}
	}
	parent := filepath.Dir(path)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(parent, ".annual-restore-*")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer os.Remove(name)
	if err = temp.Close(); err != nil {
		return err
	}
	l, err := open(name, func() time.Time { return now })
	if err != nil {
		return err
	}
	err = l.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		for key, value := range in.Records {
			if e := b.Put([]byte(key), value); e != nil {
				return e
			}
		}
		return prune(b, now)
	})
	closed := l.Close()
	if err == nil {
		err = closed
	}
	if err != nil {
		return err
	}
	if err = os.Link(name, path); err != nil {
		return err
	}
	dir, err := os.Open(parent)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
