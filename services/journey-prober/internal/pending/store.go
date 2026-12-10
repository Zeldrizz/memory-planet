package pending

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"os"
	"time"

	bolt "go.etcd.io/bbolt"
	"memoryplanet/platform/journey"
)

var bucket = []byte("journey-mutations-v1")
var bindingKey = []byte("binding")

type Store struct{ db *bolt.DB }

func Open(path, binding string) (*Store, error) {
	raw, err := hex.DecodeString(binding)
	if err != nil || len(raw) != 32 || hex.EncodeToString(raw) != binding {
		return nil, ErrBinding
	}
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return nil, ErrState
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			if key, _ := tx.Cursor().First(); key != nil {
				return ErrState
			}
			var err error
			b, err = tx.CreateBucket(bucket)
			if err != nil {
				return err
			}
			return b.Put(bindingKey, []byte(binding))
		}
		if !bytes.Equal(b.Get(bindingKey), []byte(binding)) {
			return ErrBinding
		}
		return b.ForEach(func(key, value []byte) error {
			if bytes.Equal(key, bindingKey) {
				return nil
			}
			plan, err := decode(value)
			if err != nil || string(plan.Scenario) != string(key) {
				return ErrState
			}
			return nil
		})
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Load(which journey.Scenario) (*Plan, error) {
	if !ValidScenario(which) {
		return nil, ErrState
	}
	var plan *Plan
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(bucket).Get([]byte(which))
		if raw == nil {
			return nil
		}
		var err error
		plan, err = decode(raw)
		return err
	})
	return plan, err
}

func (s *Store) Begin(plan *Plan) error {
	if plan.Revision != 0 {
		return ErrState
	}
	next := *plan
	next.Revision = 1
	if !next.valid() || next.Outcome != nil || next.Closed || next.MemoryID != "" || next.UploadID != "" || next.Quota != nil || next.GrantETag != "" || next.Cleanup.Kind != "" {
		return ErrState
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return ErrState
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b.Get([]byte(next.Scenario)) != nil {
			return ErrPending
		}
		return b.Put([]byte(next.Scenario), raw)
	})
	if err == nil {
		*plan = next
	}
	return err
}

func (s *Store) Save(plan *Plan) error {
	if plan.Revision == math.MaxUint64 {
		return ErrState
	}
	next := *plan
	next.Revision++
	if !next.valid() {
		return ErrState
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return ErrState
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		previous, err := decode(b.Get([]byte(plan.Scenario)))
		if err != nil {
			return err
		}
		if previous.Revision != plan.Revision || previous.Nonce != plan.Nonce {
			return ErrConflict
		}
		if !previous.Slot.Equal(next.Slot) || !previous.Created.Equal(next.Created) || !bytes.Equal(previous.Draft, next.Draft) ||
			previous.MemoryID != "" && previous.MemoryID != next.MemoryID || previous.UploadID != "" && previous.UploadID != next.UploadID ||
			previous.Quota != nil && (next.Quota == nil || *next.Quota != *previous.Quota) ||
			previous.GrantETag != "" && previous.GrantETag != next.GrantETag || previous.RevokeETag != "" && previous.RevokeETag != next.RevokeETag ||
			previous.OperationID != "" && previous.OperationID != next.OperationID || previous.Closed && !next.Closed {
			return ErrState
		}
		if previous.Outcome != nil {
			old, _ := json.Marshal(previous.Outcome)
			current, _ := json.Marshal(next.Outcome)
			if !bytes.Equal(old, current) {
				return ErrState
			}
		}
		return b.Put([]byte(next.Scenario), raw)
	})
	if err == nil {
		*plan = next
	}
	return err
}

// Release follows successful reconciliation AND consumption of the saved
// outcome by the calendar ledger. Cleanup alone never discards that outcome.
func (s *Store) Release(plan Plan) error {
	if !plan.Closed {
		return ErrPending
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		saved, err := decode(b.Get([]byte(plan.Scenario)))
		if err != nil {
			return err
		}
		if saved.Nonce != plan.Nonce || saved.Revision != plan.Revision {
			return ErrConflict
		}
		if !saved.Closed {
			return ErrPending
		}
		return b.Delete([]byte(plan.Scenario))
	})
}

func decode(raw []byte) (*Plan, error) {
	if len(raw) == 0 || len(raw) > 16<<10 {
		return nil, ErrState
	}
	var plan Plan
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&plan) != nil || decoder.Decode(new(any)) != io.EOF || !plan.valid() {
		return nil, ErrState
	}
	return &plan, nil
}
