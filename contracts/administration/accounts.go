package administration

import "time"

// Account contains identity-owned administrative metadata only. The BFF joins
// a bounded media quota response by ID; content is never part of either reply.
type Account struct {
	ID          string    `json:"id"`
	Email       string    `json:"email"`
	Handle      string    `json:"handle"`
	DisplayName string    `json:"display_name"`
	State       string    `json:"state"`
	Blocked     bool      `json:"blocked"`
	IsAdmin     bool      `json:"is_admin"`
	CreatedAt   time.Time `json:"created_at"`
	Version     int64     `json:"version"`
}

type AccountPage struct {
	Items      []Account `json:"items"`
	NextCursor string    `json:"next_cursor,omitempty"`
}
