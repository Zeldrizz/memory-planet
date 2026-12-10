package journey

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func testLedger(t *testing.T, at *time.Time) (*Ledger, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "availability.db")
	l, err := open(path, func() time.Time { return *at })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, path
}

func annual(t *testing.T, l *Ledger, year int, scenario Scenario) Annual {
	t.Helper()
	snapshot, err := l.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range snapshot.Annual {
		if row.Year == year && row.Scenario == scenario {
			return row
		}
	}
	t.Fatalf("missing year/scenario: %d %s", year, scenario)
	return Annual{}
}

func TestCalendarDenominatorIncludesEveryMissingInterval(t *testing.T) {
	start := yearStart(2028) // Leap year; no fixed 365-day denominator.
	now := start.Add(3 * time.Second)
	l, _ := testLedger(t, &now)
	if err := l.Record(Card, start, now, true); err != nil {
		t.Fatal(err)
	}
	if value := annual(t, l, 2028, Card); value.Good != 0 || value.Expected != 0 {
		t.Fatal("an active interval was counted as already due", value)
	}
	now = start.Add(15 * time.Second)
	if value := annual(t, l, 2028, Card); value.Good != 1 || value.Expected != 1 {
		t.Fatal(value)
	}
	// No requests or evaluator ran for the next three intervals.
	now = start.Add(4*Interval + time.Second)
	if value := annual(t, l, 2028, Card); value.Good != 1 || value.Expected != 4 {
		t.Fatal("missing intervals improved availability", value)
	}
	if value := annual(t, l, 2028, Upload); value.Good != 0 || value.Expected != 4 {
		t.Fatal("a scenario with no observations was treated as successful", value)
	}
	now = yearStart(2029)
	if value := annual(t, l, 2028, Card); value.Expected != 366*24*60*4 || value.Good != 1 {
		t.Fatal("leap-year calendar changed", value)
	}
	if value := annual(t, l, 2029, Card); value.Expected != 0 || value.Good != 0 {
		t.Fatal("new year inherited previous successes", value)
	}
}

func TestSuccessFailureAndGapHaveKnownAvailability(t *testing.T) {
	start := yearStart(2026)
	now := start.Add(time.Second)
	l, _ := testLedger(t, &now)
	for index, good := range []bool{true, false, true} {
		slot := start.Add(time.Duration(index) * Interval)
		now = slot.Add(time.Second)
		if err := l.Record(Globe, slot, now, good); err != nil {
			t.Fatal(err)
		}
	}
	now = start.Add(4 * Interval) // The fourth result is missing.
	value := annual(t, l, 2026, Globe)
	if value.Good != 2 || value.Expected != 4 || 100*value.Good/value.Expected != 50 {
		t.Fatal("want exactly 50% including the absent fourth interval", value)
	}
}

func TestResultIsDurableIdempotentAndExclusiveAcrossReopen(t *testing.T) {
	start := yearStart(2026)
	now := start.Add(2 * time.Second)
	l, path := testLedger(t, &now)
	if err := l.Record(Publish, start, now, true); err != nil {
		t.Fatal(err)
	}
	if other, err := open(path, func() time.Time { return now }); err == nil {
		_ = other.Close()
		t.Fatal("two writers opened the same history")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	now = start.Add(10 * Interval)
	reopened, err := open(path, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Record(Publish, start, start.Add(2*time.Second), true); err != nil {
		t.Fatal("replay of the last durable result was rejected", err)
	}
	if err := reopened.Record(Publish, start, start.Add(3*time.Second), true); !errors.Is(err, ErrConflict) {
		t.Fatal("an immutable result was replaced", err)
	}
	if value := annual(t, reopened, 2026, Publish); value.Good != 1 || value.Expected != 10 {
		t.Fatal("restart lost or doubled a good interval", value)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("ledger file is not private", info, err)
	}
}

func TestObservationBounds(t *testing.T) {
	start := yearStart(2026).Add(Interval)
	cases := []struct {
		name     string
		scenario Scenario
		slot     time.Time
		finished time.Time
		now      time.Time
		success  bool
	}{
		{"unknown scenario", "user-controlled", start, start.Add(time.Second), start.Add(2 * time.Second), true},
		{"unaligned interval", Card, start.Add(time.Second), start.Add(2 * time.Second), start.Add(3 * time.Second), true},
		{"future result", Card, start, start.Add(3 * time.Second), start.Add(2 * time.Second), true},
		{"finished before start", Card, start, start.Add(-time.Second), start.Add(2 * time.Second), false},
		{"success at deadline", Card, start, start.Add(Interval), start.Add(Interval), true},
		{"historical backfill", Card, start, start.Add(time.Second), start.Add(2 * Interval), true},
		{"future interval", Card, start.Add(Interval), start.Add(Interval), start.Add(time.Second), false},
	}
	for _, sample := range cases {
		t.Run(sample.name, func(t *testing.T) {
			l, _ := testLedger(t, &sample.now)
			if err := l.Record(sample.scenario, sample.slot, sample.finished, sample.success); !errors.Is(err, ErrObservation) {
				t.Fatal("invalid observation accepted", err)
			}
		})
	}
}

func TestTimeoutDoesNotBecomeSuccessInNextInterval(t *testing.T) {
	start := yearStart(2026)
	now := start.Add(Interval + time.Second)
	l, _ := testLedger(t, &now)
	if err := l.Record(Upload, start, now, false); err != nil {
		t.Fatal(err)
	}
	if value := annual(t, l, 2026, Upload); value.Good != 0 || value.Expected != 1 {
		t.Fatal(value)
	}
}

func TestConcurrentDuplicateResultsCountOnce(t *testing.T) {
	start := yearStart(2026)
	now := start.Add(time.Second)
	l, _ := testLedger(t, &now)
	var wg sync.WaitGroup
	for range 12 {
		for _, scenario := range Scenarios() {
			wg.Go(func() {
				if err := l.Record(scenario, start, now, true); err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	now = start.Add(Interval)
	for _, scenario := range Scenarios() {
		if value := annual(t, l, 2026, scenario); value.Good != 1 || value.Expected != 1 {
			t.Fatal(value)
		}
	}
}

func TestClockBeforeDurableResultFailsClosed(t *testing.T) {
	start := yearStart(2026)
	now := start.Add(2 * time.Second)
	l, _ := testLedger(t, &now)
	if err := l.Record(Access, start, now, true); err != nil {
		t.Fatal(err)
	}
	now = start.Add(time.Second)
	if _, err := l.Snapshot(); !errors.Is(err, ErrState) {
		t.Fatal("future durable result should not improve current availability", err)
	}
}

func TestCorruptOrForeignHistoryIsNotSilentlyReset(t *testing.T) {
	for _, kind := range []string{"unknown scenario", "inflated total", "unknown field", "unsupported version", "foreign database"} {
		t.Run(kind, func(t *testing.T) {
			now := yearStart(2026).Add(time.Second)
			l, path := testLedger(t, &now)
			if err := l.db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(bucket)
				switch kind {
				case "unknown scenario":
					return b.Put([]byte("2026/private-user"), []byte(`{}`))
				case "inflated total":
					return b.Put([]byte("2026/S1"), []byte(`{"good":99999999,"slot":1767225600,"finished":1767225601000000000,"success":true}`))
				case "unknown field":
					return b.Put([]byte("2026/S1"), []byte(`{"unrecognized":1}`))
				case "unsupported version":
					return b.Put(versionKey, []byte("2"))
				default:
					if err := tx.DeleteBucket(bucket); err != nil {
						return err
					}
					_, err := tx.CreateBucket([]byte("different-application"))
					return err
				}
			}); err != nil {
				t.Fatal(err)
			}
			_ = l.Close()
			if result, err := open(path, func() time.Time { return now }); !errors.Is(err, ErrState) {
				if result != nil {
					_ = result.Close()
				}
				t.Fatal("invalid durable history was reset or accepted", err)
			}
		})
	}
}

func TestOldCalendarTotalsRemainForFourHundredDays(t *testing.T) {
	slot := yearStart(2027).Add(-Interval)
	now := slot.Add(time.Second)
	l, _ := testLedger(t, &now)
	if err := l.Record(Card, slot, now, true); err != nil {
		t.Fatal(err)
	}
	now = yearStart(2027).Add(Retention - time.Second)
	if value := annual(t, l, 2026, Card); value.Good != 1 {
		t.Fatal("annual total expired before 400 days", value)
	}
	now = yearStart(2027).Add(Retention)
	if err := l.Record(Card, SlotStart(now), now, true); err != nil {
		t.Fatal(err)
	}
	if err := l.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucket).Get([]byte("2026/S2C")) != nil {
			t.Fatal("expired year was not pruned")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestUTCYearIsIndependentOfLocalTimeZone(t *testing.T) {
	local := time.Date(2027, time.January, 1, 0, 0, 17, 0, time.FixedZone("local", 3*60*60))
	now := local
	l, _ := testLedger(t, &now)
	slot := SlotStart(local)
	if slot.Year() != 2026 || slot.Location() != time.UTC || slot.Second() != 15 {
		t.Fatal("calendar year or interval follows a local timezone", slot)
	}
	if err := l.Record(List, slot, now, true); err != nil {
		t.Fatal(err)
	}
	now = slot.Add(Interval)
	if value := annual(t, l, 2026, List); value.Good != 1 {
		t.Fatal(value)
	}
}

func TestOlderResultCannotReplaceNewerInterval(t *testing.T) {
	start := yearStart(2026)
	now := start.Add(Interval + 2*time.Second)
	l, _ := testLedger(t, &now)
	if err := l.Record(Card, start.Add(Interval), now, true); err != nil {
		t.Fatal(err)
	}
	if err := l.Record(Card, start, start.Add(time.Second), true); !errors.Is(err, ErrStale) {
		t.Fatal("an out-of-order callback replaced the newer outcome", err)
	}
	now = start.Add(2 * Interval)
	if value := annual(t, l, 2026, Card); value.Good != 1 || value.Expected != 2 {
		t.Fatal(value)
	}
}

func TestCalendarDoesNotInventAnApplicationEpochCutoff(t *testing.T) {
	start := yearStart(1999)
	now := start.Add(time.Second)
	l, _ := testLedger(t, &now)
	if err := l.Record(Card, start, now, true); err != nil {
		t.Fatal(err)
	}
	now = start.Add(Interval)
	if value := annual(t, l, 1999, Card); value.Good != 1 || value.Expected != 1 {
		t.Fatal(value)
	}
}
