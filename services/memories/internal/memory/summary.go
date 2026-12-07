package memory

import "time"

const (
	SummaryExcerptCharacters = 280
	SummaryPlaceCharacters   = 300
	// The 128 kB list exchange reserves 8 kB for request/response headers.
	ListBodyBudgetBytes = 120000
	ListMaxItems        = 100
)

// Summary carries the list presentation, never a partial editable Record.
// Opening an item loads its complete record and attachment descriptors.
type Summary struct {
	ID          string          `json:"id"`
	OwnerID     string          `json:"owner_id"`
	CreatedBy   *string         `json:"created_by"`
	CreatorName string          `json:"creator_name"`
	Title       string          `json:"title"`
	BodyExcerpt string          `json:"body_excerpt"`
	State       string          `json:"state"`
	Version     int64           `json:"version"`
	Location    *Location       `json:"location"`
	Capture     *SummaryCapture `json:"capture_time,omitempty"`
	Cover       *MapPreview     `json:"cover,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
}

type SummaryCapture struct {
	Local     string `json:"local"`
	Precision string `json:"precision"`
}
