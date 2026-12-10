package transport

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
)

// Read only participant hints here. The handler still validates the complete
// public input, and the original bytes remain available to its command binding.
func inspectRoutingBody(w http.ResponseWriter, r *http.Request, target any) error {
	limited := http.MaxBytesReader(w, r.Body, 1<<20)
	defer limited.Close()
	raw, err := io.ReadAll(limited)
	if err != nil {
		return fault.New("payload_too_large")
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if err := json.Unmarshal(raw, target); err != nil {
		return fault.New("invalid_request")
	}
	return nil
}

func collectionParticipants(w http.ResponseWriter, r *http.Request) ([]string, error) {
	switch r.Pattern {
	case "POST /api/v1/collections", "PATCH /api/v1/collections/{id}":
		var input struct {
			Members []library.Member `json:"members"`
		}
		if err := inspectRoutingBody(w, r, &input); err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(input.Members))
		for _, member := range input.Members {
			ids = append(ids, member.UserID)
		}
		return ids, nil
	default:
		return nil, nil
	}
}
