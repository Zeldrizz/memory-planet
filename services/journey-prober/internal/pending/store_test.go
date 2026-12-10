package pending

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	"memoryplanet/platform/journey"
)

var testBinding = strings.Repeat("a", 64)

func plan() Plan {
	slot := journey.SlotStart(time.Now())
	return Plan{Scenario: journey.Publish, Nonce: uuid.NewString(), Slot: slot, Created: slot.Add(time.Second), Draft: json.RawMessage(`{"title":"frozen intent"}`)}
}
func TestIntentPersistsAndCannotBeReboundOrOverwritten(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pending.db")
	store, err := Open(path, testBinding)
	if err != nil {
		t.Fatal(err)
	}
	p := plan()
	if err = store.Begin(&p); err != nil {
		t.Fatal(err)
	}
	original := p
	key := p.Key("create")
	if err = store.Begin(newPlan()); !errors.Is(err, ErrPending) {
		t.Fatal("overwrote live intent", err)
	}
	p.MemoryID = uuid.NewString()
	if err = store.Save(&p); err != nil {
		t.Fatal(err)
	}
	if err = store.Save(&original); !errors.Is(err, ErrConflict) {
		t.Fatal("stale writer replaced newer state", err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if rebound, err := Open(path, strings.Repeat("b", 64)); !errors.Is(err, ErrBinding) {
		if rebound != nil {
			rebound.Close()
		}
		t.Fatal("rebound a live intent", err)
	}
	store, err = Open(path, testBinding)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	saved, err := store.Load(journey.Publish)
	if err != nil || saved == nil || saved.MemoryID != p.MemoryID || saved.Key("create") != key {
		t.Fatal("lost exact intent", err)
	}
	altered := *saved
	altered.Draft = json.RawMessage(`{"title":"different request"}`)
	if err = store.Save(&altered); !errors.Is(err, ErrState) {
		t.Fatal("changed frozen request", err)
	}
	if err = store.Release(*saved); !errors.Is(err, ErrPending) {
		t.Fatal("forgot unfinished work", err)
	}
	saved.Outcome = &Outcome{Measured: true, Success: true, Elapsed: time.Millisecond, Finished: saved.Created.Add(time.Second)}
	if err = store.Save(saved); err != nil {
		t.Fatal(err)
	}
	altered = *saved
	wrong := *saved.Outcome
	wrong.Success = false
	altered.Outcome = &wrong
	if err = store.Save(&altered); !errors.Is(err, ErrState) {
		t.Fatal("changed saved result", err)
	}
	saved.Closed = true
	if err = store.Save(saved); err != nil {
		t.Fatal(err)
	}
	if err = store.Release(*saved); err != nil {
		t.Fatal(err)
	}
	if saved, err = store.Load(journey.Publish); err != nil || saved != nil {
		t.Fatal("closed plan was retained", err)
	}
}
func newPlan() *Plan { p := plan(); return &p }

func TestCorruptOrUnknownStateFailsInsteadOfBeingReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pending.db")
	store, err := Open(path, testBinding)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bucket).Put([]byte("S3"), []byte(`{"unknown":true}`)) }); err != nil {
		t.Fatal(err)
	}
	store.Close()
	if recovered, err := Open(path, testBinding); !errors.Is(err, ErrState) {
		if recovered != nil {
			recovered.Close()
		}
		t.Fatal("reset corrupt state", err)
	}
}

func TestMutationKeyAndQuotaAreImmutable(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "pending.db"), testBinding)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	p := plan()
	p.Scenario = journey.Upload
	if err = store.Begin(&p); err != nil {
		t.Fatal(err)
	}
	p.MemoryID = uuid.NewString()
	p.Quota = &Quota{Committed: 123}
	if err = store.Save(&p); err != nil {
		t.Fatal(err)
	}
	old := p.Key("admit")
	other := plan()
	if old == other.Key("admit") || old == p.Key("complete") {
		t.Fatal("command identities collided")
	}
	q := p
	replacement := *q.Quota
	replacement.Committed = 0
	q.Quota = &replacement
	if err = store.Save(&q); !errors.Is(err, ErrState) {
		t.Fatal("changed quota baseline", err)
	}
}
