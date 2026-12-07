package transport

import (
	"net/http"

	"memoryplanet/platform/fault"
)

// The owner selects a fixed internal client. It is not a hostname, URL or an
// authorization claim; the selected service still checks the current actor.
func operationOwner(r *http.Request) (string, error) {
	values := r.URL.Query()["owner"]
	if len(values) != 1 {
		return "", fault.New("invalid_request")
	}
	switch values[0] {
	case "identity", "memories", "media":
		return values[0], nil
	default:
		return "", fault.New("invalid_request")
	}
}

type operationStatus struct {
	ID           string `json:"id,omitempty"`
	OperationID  string `json:"operation_id"`
	Owner        string `json:"owner"`
	PrivacyState string `json:"privacy_state"`
	Effective    bool   `json:"effective"`
}

func (s *Server) operation(w http.ResponseWriter, r *http.Request, _ Session) error {
	id, err := resourceID(r.PathValue("id"))
	if err != nil {
		return err
	}
	owner, err := operationOwner(r)
	if err != nil {
		return err
	}
	path := "/internal/v1/operations/" + id
	authorization := s.sessionAuthorization(r)
	if owner != "identity" {
		path = "/internal/v1/public/api/v1/operations/" + id
		authorization, err = s.delegation(r, owner, "")
		if err != nil {
			return err
		}
	}
	var result operationStatus
	if err = s.Clients[owner].JSON(r.Context(), http.MethodGet, path, authorization, nil, &result); err != nil {
		return err
	}
	if result.Owner != owner || result.OperationID != id || !result.Effective ||
		(result.PrivacyState != "DURABLE" && result.PrivacyState != "APPLIED_PENDING_JOURNAL") {
		return fault.New("dependency_unavailable")
	}
	return writeJSON(w, http.StatusOK, result)
}
