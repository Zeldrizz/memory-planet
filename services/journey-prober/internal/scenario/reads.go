package scenario

import (
	"context"
	"math"
	"net/url"
	"strconv"
	"time"

	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

type Reads struct {
	client   *publicapi.Client
	baseline Baseline
	records  map[string]Record
}

func NewReads(client *publicapi.Client, baseline Baseline) (*Reads, error) {
	if client == nil || baseline.Validate() != nil || baseline.OwnerID != client.UserID() {
		return nil, ErrFixture
	}
	baseline.Records = append([]Record(nil), baseline.Records...)
	records := make(map[string]Record, len(baseline.Records))
	for _, record := range baseline.Records {
		records[record.ID] = record
	}
	return &Reads{client: client, baseline: baseline, records: records}, nil
}

// Run refreshes authentication before timing the action. Its error still makes
// the interval unavailable. Only a successful action contributes to a latency
// histogram; callers must never turn zero duration plus an error into success.
func (r *Reads) Run(ctx context.Context, which journey.Scenario) (time.Duration, error) {
	var action func(context.Context) error
	switch which {
	case journey.Globe:
		action = r.globe
	case journey.List:
		action = r.list
	case journey.Card:
		action = r.card
	default:
		return 0, ErrScenario
	}
	if err := r.client.Authenticate(ctx); err != nil {
		return 0, err
	}
	started := time.Now()
	err := action(ctx)
	return time.Since(started), err
}

func (r *Reads) list(ctx context.Context) error {
	query := url.Values{"owner": {"me"}, "author_id": {r.baseline.OwnerID}, "tag_id": {r.baseline.TagID}, "limit": {strconv.Itoa(LibraryPageSize)}}
	var page struct {
		Items []summary `json:"items"`
		Next  string    `json:"next_cursor"`
	}
	if _, err := r.client.JSON(ctx, "GET", "/api/v1/memories?"+query.Encode(), nil, &page, publicapi.Call{}); err != nil {
		return err
	}
	if len(page.Items) != LibraryPageSize || page.Next != "" {
		return ErrResponse
	}
	seen := make(map[string]bool, len(page.Items))
	for _, item := range page.Items {
		expected, exists := r.records[item.ID]
		if !exists || seen[item.ID] || item.Owner != r.baseline.OwnerID || item.State != "PUBLISHED" ||
			item.Version < 1 || item.Title != expected.Title || item.Location == nil || !samePoint(*item.Location, expected.Point) {
			return ErrResponse
		}
		seen[item.ID] = true
	}
	return nil
}

func (r *Reads) card(ctx context.Context) error {
	expected := r.baseline.Records[0]
	query := url.Values{"owner_id": {r.baseline.OwnerID}}
	var card struct {
		summary
		Body  string   `json:"body_markdown"`
		Tags  []string `json:"tag_ids"`
		Media []any    `json:"media"`
	}
	if _, err := r.client.JSON(ctx, "GET", "/api/v1/memories/"+expected.ID+"?"+query.Encode(), nil, &card, publicapi.Call{}); err != nil {
		return err
	}
	if card.ID != expected.ID || card.Owner != r.baseline.OwnerID || card.State != "PUBLISHED" || card.Version < 1 ||
		card.Title != expected.Title || card.Body != expected.Body || card.Location == nil || !samePoint(*card.Location, expected.Point) ||
		len(card.Tags) != 1 || card.Tags[0] != r.baseline.TagID || card.Media == nil || len(card.Media) != 0 {
		return ErrResponse
	}
	return nil
}

type summary struct {
	ID       string `json:"id"`
	Owner    string `json:"owner_id"`
	Title    string `json:"title"`
	State    string `json:"state"`
	Version  int64  `json:"version"`
	Location *Point `json:"location"`
}

// Tolerance only absorbs floating point aggregation/JSON round trips (less
// than a millimetre); it cannot hide a missing or geographically displaced pin.
const coordinateTolerance = 1e-9

func samePoint(a, b Point) bool {
	return finite(a.Lon) && finite(a.Lat) && math.Abs(a.Lon-b.Lon) <= coordinateTolerance && math.Abs(a.Lat-b.Lat) <= coordinateTolerance
}
