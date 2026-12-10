// Package journey keeps calendar-based availability for bounded user journeys.
// A missing observation never removes an expected interval from the denominator.
package journey

import (
	"errors"
	"time"
)

const (
	Interval  = 15 * time.Second
	Retention = 400 * 24 * time.Hour
)

type Scenario string

const (
	Globe   Scenario = "S1"
	List    Scenario = "S2L"
	Card    Scenario = "S2C"
	Publish Scenario = "S3"
	Upload  Scenario = "S4"
	Access  Scenario = "S5"
)

func Scenarios() []Scenario {
	return []Scenario{Globe, List, Card, Publish, Upload, Access}
}

func (s Scenario) valid() bool {
	switch s {
	case Globe, List, Card, Publish, Upload, Access:
		return true
	default:
		return false
	}
}

var (
	ErrObservation = errors.New("invalid journey observation")
	ErrConflict    = errors.New("journey interval already has a different result")
	ErrStale       = errors.New("journey observation is older than its durable result")
	ErrState       = errors.New("invalid durable journey state")
)

// SlotStart uses UTC calendar boundaries, including leap years. A slot belongs
// to the year in which it starts, even if its failed request finishes next year.
func SlotStart(at time.Time) time.Time {
	return at.UTC().Truncate(Interval)
}

func yearStart(year int) time.Time {
	return time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
}

func expected(year int, now time.Time) uint64 {
	start, end := yearStart(year), yearStart(year+1)
	if now.Before(start) {
		return 0
	}
	if now.After(end) {
		now = end
	}
	return uint64(now.Sub(start) / Interval)
}

// Annual is a calendar total, not an extrapolation from the time the prober ran.
// Only completed intervals are visible: an active interval is not yet due.
type Annual struct {
	Year     int
	Scenario Scenario
	Good     uint64
	Expected uint64
}

// Latest identifies the interval explicitly; the success gauge alone is not
// enough to determine whether an observation is fresh.
type Latest struct {
	Scenario Scenario
	Slot     time.Time
	Success  bool
}

type Snapshot struct {
	Annual []Annual
	Latest []Latest
}
