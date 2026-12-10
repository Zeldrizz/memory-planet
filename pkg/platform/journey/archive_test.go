package journey

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestArchiveRestoresTotalsWithoutOriginalVolume(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 45, 0, time.UTC)
	source := filepath.Join(t.TempDir(), "live.db")
	l, err := open(source, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	slot := now.Add(-Interval)
	for _, s := range Scenarios() {
		if err = l.Record(s, slot, slot.Add(time.Second), true); err != nil {
			t.Fatal(err)
		}
	}
	expected, err := l.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := l.Export()
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(source); err != nil {
		t.Fatal(err)
	}
	restored := filepath.Join(t.TempDir(), "restored.db")
	if err = restore(restored, raw, now); err != nil {
		t.Fatal(err)
	}
	l, err = open(restored, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	actual, err := l.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	a, _ := json.Marshal(expected)
	b, _ := json.Marshal(actual)
	if !bytes.Equal(a, b) {
		t.Fatalf("restored totals differ: %s %s", a, b)
	}
	before, _ := os.ReadFile(restored)
	if restore(restored, raw, now) == nil {
		t.Fatal("overwrote existing history")
	}
	after, _ := os.ReadFile(restored)
	if !bytes.Equal(before, after) {
		t.Fatal("existing file changed")
	}
}

func TestArchiveRejectsInvalidOrFutureTotalsBeforePublication(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 45, 0, time.UTC)
	l, err := open(filepath.Join(t.TempDir(), "live.db"), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	raw, err := l.Export()
	if err != nil {
		t.Fatal(err)
	}
	var value archive
	if json.Unmarshal(raw, &value) != nil {
		t.Fatal("decode fixture")
	}
	value.Created = now.Add(time.Hour)
	future, _ := json.Marshal(value)
	value.Created = now
	value.Records["2026/S1"] = json.RawMessage(`{"good":999999999,"slot":1780315230,"finished":1780315231000000000,"success":true}`)
	inflated, _ := json.Marshal(value)
	for _, input := range [][]byte{future, inflated, append(raw, []byte(`{}`)...), []byte(`{"version":2}`)} {
		path := filepath.Join(t.TempDir(), "invalid.db")
		if restore(path, input, now) == nil {
			t.Fatal("accepted invalid snapshot")
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("published invalid snapshot")
		}
	}
}
