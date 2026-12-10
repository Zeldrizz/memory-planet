package journey

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

var bucket = []byte("journey-availability-v1")
var versionKey = []byte("version")

// Ledger has one writer process. bbolt owns the exclusive file lock, commits
// synchronously and makes each increment atomic with the interval identity.
// The directory and persistent volume must be private to the prober.
type Ledger struct {
	db  *bolt.DB
	now func() time.Time
}

type tally struct {
	Good     uint64 `json:"good"`
	Slot     int64  `json:"slot"`
	Finished int64  `json:"finished"`
	Success  bool   `json:"success"`
}

func Open(path string) (*Ledger, error) {
	return open(path, time.Now)
}

func open(path string, now func() time.Time) (*Ledger, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, fmt.Errorf("open journey ledger: %w", err)
	}
	l := &Ledger{db: db, now: now}
	err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			// An existing different database must not be reinterpreted as history.
			if key, _ := tx.Cursor().First(); key != nil {
				return ErrState
			}
			b, err = tx.CreateBucket(bucket)
			if err != nil {
				return err
			}
			return b.Put(versionKey, []byte("1"))
		}
		return validateBucket(b, now().UTC())
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("read journey ledger: %w", err)
	}
	return l, nil
}

func (l *Ledger) Close() error { return l.db.Close() }

// Record accepts at most one observation per scenario and interval. A retry of
// the same durable result is harmless. Older, conflicting, future and stale
// backfills are rejected instead of improving a historical availability total.
// Failed actions may finish in the next interval; successful actions must finish
// within their own interval. Missing intervals need no database rows.
func (l *Ledger) Record(scenario Scenario, slot, finished time.Time, success bool) error {
	now := l.now().UTC()
	if !scenario.valid() || !SlotStart(slot).Equal(slot) ||
		finished.Before(slot) || finished.After(now) || slot.After(now) ||
		!time.Unix(0, finished.UnixNano()).Equal(finished) ||
		(success && !finished.Before(slot.Add(Interval))) {
		return ErrObservation
	}
	year := slot.UTC().Year()
	key := []byte(strconv.Itoa(year) + "/" + string(scenario))
	incoming := tally{Slot: slot.Unix(), Finished: finished.UnixNano(), Success: success}
	return l.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil || !bytes.Equal(b.Get(versionKey), []byte("1")) {
			return ErrState
		}
		if raw := b.Get(key); raw != nil {
			previous, err := decode(key, raw, now)
			if err != nil {
				return err
			}
			if incoming.Slot < previous.Slot {
				return ErrStale
			}
			if incoming.Slot == previous.Slot {
				if incoming.Finished != previous.Finished || incoming.Success != previous.Success {
					return ErrConflict
				}
				return nil
			}
			incoming.Good = previous.Good
		}
		if now.Sub(slot) >= 2*Interval {
			return ErrObservation
		}
		if success {
			incoming.Good++
		}
		encoded, err := json.Marshal(incoming)
		if err != nil {
			return err
		}
		if err := b.Put(key, encoded); err != nil {
			return err
		}
		return prune(b, now)
	})
}

func (l *Ledger) Snapshot() (Snapshot, error) {
	now := l.now().UTC()
	out := Snapshot{}
	err := l.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if err := validateBucket(b, now); err != nil {
			return err
		}
		years := map[int]bool{now.Year(): true}
		latest := map[Scenario]Latest{}
		values := map[string]tally{}
		if err := b.ForEach(func(key, raw []byte) error {
			if bytes.Equal(key, versionKey) {
				return nil
			}
			value, err := decode(key, raw, now)
			if err != nil {
				return err
			}
			year, scenario, _ := parseKey(key)
			if !yearStart(year + 1).After(now.Add(-Retention)) {
				return nil
			}
			years[year] = true
			values[string(key)] = value
			slot := time.Unix(value.Slot, 0).UTC()
			if previous, exists := latest[scenario]; !exists || slot.After(previous.Slot) {
				latest[scenario] = Latest{Scenario: scenario, Slot: slot, Success: value.Success}
			}
			return nil
		}); err != nil {
			return err
		}
		ordered := make([]int, 0, len(years))
		for year := range years {
			ordered = append(ordered, year)
		}
		sort.Ints(ordered)
		for _, year := range ordered {
			for _, scenario := range Scenarios() {
				value := values[strconv.Itoa(year)+"/"+string(scenario)]
				good := value.Good
				if value.Success && now.Before(time.Unix(value.Slot, 0).Add(Interval)) {
					good-- // This successful interval is still in progress.
				}
				out.Annual = append(out.Annual, Annual{Year: year, Scenario: scenario,
					Good: good, Expected: expected(year, now)})
			}
		}
		for _, scenario := range Scenarios() {
			if value, exists := latest[scenario]; exists {
				out.Latest = append(out.Latest, value)
			}
		}
		return nil
	})
	return out, err
}

func parseKey(key []byte) (int, Scenario, error) {
	parts := strings.Split(string(key), "/")
	if len(parts) != 2 || len(parts[0]) != 4 {
		return 0, "", ErrState
	}
	year, err := strconv.Atoi(parts[0])
	scenario := Scenario(parts[1])
	if err != nil || year < 1 || !scenario.valid() {
		return 0, "", ErrState
	}
	return year, scenario, nil
}

func decode(key, raw []byte, now time.Time) (tally, error) {
	value := tally{}
	year, _, err := parseKey(key)
	if err != nil || len(raw) > 256 || len(raw) == 0 {
		return value, ErrState
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&value) != nil || d.Decode(&struct{}{}) != io.EOF {
		return value, ErrState
	}
	slot := time.Unix(value.Slot, 0).UTC()
	finished := time.Unix(0, value.Finished).UTC()
	if slot.Year() != year || !SlotStart(slot).Equal(slot) || slot.After(now) ||
		finished.Before(slot) || finished.After(now) || !finished.Before(slot.Add(2*Interval)) ||
		(value.Success && (!finished.Before(slot.Add(Interval)) || value.Good == 0)) {
		return value, ErrState
	}
	maximum := uint64(slot.Sub(yearStart(year))/Interval) + 1
	if !value.Success {
		maximum--
	}
	if value.Good > maximum {
		return value, ErrState
	}
	return value, nil
}

func validateBucket(b *bolt.Bucket, now time.Time) error {
	if b == nil || !bytes.Equal(b.Get(versionKey), []byte("1")) {
		return ErrState
	}
	count := 0
	return b.ForEach(func(key, raw []byte) error {
		if bytes.Equal(key, versionKey) {
			return nil
		}
		count++
		if count > 24 { // Six scenarios; at most three retained calendar years plus one old year.
			return ErrState
		}
		_, err := decode(key, raw, now)
		return err
	})
}

func prune(b *bolt.Bucket, now time.Time) error {
	var expired [][]byte
	if err := b.ForEach(func(key, _ []byte) error {
		if bytes.Equal(key, versionKey) {
			return nil
		}
		year, _, err := parseKey(key)
		if err != nil {
			return err
		}
		if !yearStart(year + 1).After(now.Add(-Retention)) {
			expired = append(expired, bytes.Clone(key))
		}
		return nil
	}); err != nil {
		return err
	}
	for _, key := range expired {
		if err := b.Delete(key); err != nil {
			return err
		}
	}
	return nil
}
