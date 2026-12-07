package privacy

import (
	"encoding/json"
	"time"
)

// Intent is encrypted by its owning service before leaving that service.
type Intent struct {
	ID         string          `json:"id"`
	Producer   string          `json:"producer,omitempty"`
	OwnerID    string          `json:"owner_id"`
	Generation int64           `json:"generation,omitempty"`
	Action     string          `json:"action"`
	Targets    json.RawMessage `json:"targets"`
	CreatedAt  time.Time       `json:"created_at"`
}
