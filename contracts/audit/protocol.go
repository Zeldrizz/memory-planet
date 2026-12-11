// Package audit contains bounded, owner-filtered audit page contracts.
package audit

import (
	"time"

	"github.com/google/uuid"
)

type Window struct {
	Cutoff    time.Time `json:"cutoff"`
	CreatedAt time.Time `json:"created_at"`
	ID        string    `json:"id"`
}

type Item struct {
	ID            string    `json:"id"`
	Action        string    `json:"action"`
	EntityType    string    `json:"entity_type"`
	EntityID      string    `json:"entity_id"`
	EntityVersion *int64    `json:"entity_version"`
	CreatedAt     time.Time `json:"created_at"`
}

type Page struct {
	Items []Item `json:"items"`
}

func (w Window) Valid() bool {
	id, err := uuid.Parse(w.ID)
	return !w.Cutoff.IsZero() && !w.CreatedAt.IsZero() && err == nil && id.String() == w.ID
}
