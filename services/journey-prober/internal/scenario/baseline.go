// Package scenario executes the public user journeys against saved control data.
// A normal probe never recreates missing baseline records and hides their loss.
package scenario

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"unicode/utf8"

	"github.com/google/uuid"
)

// LibraryPageSize is the complete page used by the S2L scenario, not an
// application limit. Mutation fixtures use a different tag from these records.
const LibraryPageSize = 50

var (
	ErrFixture  = errors.New("invalid saved journey fixture")
	ErrResponse = errors.New("journey response did not match saved control data")
	ErrScenario = errors.New("unsupported read journey")
)

type Point struct {
	Lon float64 `json:"lon"`
	Lat float64 `json:"lat"`
}

type Bounds struct {
	West  float64 `json:"west"`
	South float64 `json:"south"`
	East  float64 `json:"east"`
	North float64 `json:"north"`
}

// Baseline contains identities and expected data, never passwords or sessions.
// It is prepared explicitly and remains unchanged while probes run.
type Baseline struct {
	Version   int      `json:"version"`
	Namespace string   `json:"namespace"`
	OwnerID   string   `json:"owner_id"`
	TagID     string   `json:"tag_id"`
	Bounds    Bounds   `json:"bounds"`
	Zoom      float64  `json:"zoom"`
	Records   []Record `json:"records"`
}

type Record struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Body  string `json:"body_markdown"`
	Point Point  `json:"point"`
}

func DecodeBaseline(reader io.Reader) (Baseline, error) {
	var baseline Baseline
	raw, err := io.ReadAll(io.LimitReader(reader, (256<<10)+1))
	if err != nil || len(raw) > 256<<10 {
		return Baseline{}, ErrFixture
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&baseline) != nil || decoder.Decode(new(any)) != io.EOF {
		return Baseline{}, ErrFixture
	}
	if err := baseline.Validate(); err != nil {
		return Baseline{}, err
	}
	return baseline, nil
}

func (b Baseline) Validate() error {
	if b.Version != 1 || !validID(b.Namespace) || !validID(b.OwnerID) || !validID(b.TagID) ||
		len(b.Records) != LibraryPageSize || !b.Bounds.valid() || b.Bounds.West >= b.Bounds.East || b.Bounds.South >= b.Bounds.North ||
		!finite(b.Zoom) || b.Zoom < 0 || b.Zoom > 22 {
		return ErrFixture
	}
	seen := make(map[string]bool, LibraryPageSize)
	for _, record := range b.Records {
		if !validID(record.ID) || seen[record.ID] || !b.Bounds.contains(record.Point) ||
			!utf8.ValidString(record.Title) || utf8.RuneCountInString(record.Title) == 0 || utf8.RuneCountInString(record.Title) > 200 ||
			!utf8.ValidString(record.Body) || len(record.Body) == 0 || utf8.RuneCountInString(record.Body) > 100000 {
			return ErrFixture
		}
		seen[record.ID] = true
	}
	return nil
}

func validID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func finite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }
func (b Bounds) valid() bool {
	return finite(b.West) && finite(b.East) && finite(b.South) && finite(b.North) &&
		b.West >= -180 && b.East <= 180 && b.West <= b.East && b.South >= -90 && b.North <= 90 && b.South <= b.North
}
func (b Bounds) contains(p Point) bool {
	return finite(p.Lon) && finite(p.Lat) && p.Lon >= b.West-coordinateTolerance && p.Lon <= b.East+coordinateTolerance && p.Lat >= b.South-coordinateTolerance && p.Lat <= b.North+coordinateTolerance
}
