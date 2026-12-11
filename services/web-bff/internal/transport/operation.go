package transport

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"memoryplanet/platform/fault"
)

// The owner selects a fixed internal client. It is not a hostname, URL or an
// authorization claim; the selected service still checks the current actor.
func operationOwner(r *http.Request, allowOwnerless bool) (string, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", fault.New("invalid_request")
	}
	values, specified := query["owner"]
	if !specified && allowOwnerless {
		return "", nil
	}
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

func (s *Server) operation(w http.ResponseWriter, r *http.Request, owner, authorization string) error {
	id, err := resourceID(r.PathValue("id"))
	if err != nil {
		return err
	}
	result, err := s.readOperation(r, id, owner, authorization)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, result)
}

func (s *Server) readOperation(r *http.Request, id, owner, authorization string) (operationStatus, error) {
	path := "/internal/v1/operations/" + id
	if owner == "identity" {
		authorization = s.sessionAuthorization(r)
	} else {
		path = "/internal/v1/public/api/v1/operations/" + id
	}
	var result operationStatus
	if err := s.Clients[owner].JSON(r.Context(), http.MethodGet, path, authorization, nil, &result); err != nil {
		return operationStatus{}, err
	}
	if result.Owner != owner || result.OperationID != id || !result.Effective ||
		(result.PrivacyState != "DURABLE" && result.PrivacyState != "APPLIED_PENDING_JOURNAL") {
		return operationStatus{}, fault.New("dependency_unavailable")
	}
	return result, nil
}

const ownerlessLookupBudget = 600 * time.Millisecond

// ownerlessOperation is used only while old clients are being replaced.
// Every candidate still checks the current actor, and a partial or ambiguous
// lookup cannot be mistaken for an authoritative operation response.
func (s *Server) ownerlessOperation(w http.ResponseWriter, r *http.Request) error {
	id, err := resourceID(r.PathValue("id"))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context(), ownerlessLookupBudget)
	defer cancel()
	r = r.WithContext(ctx)
	if _, err := s.session(r); err != nil {
		return err
	}

	var result operationStatus
	for _, owner := range [...]string{"identity", "memories", "media"} {
		var auth string
		if owner != "identity" {
			_, auth, err = s.authorize(r, owner)
			if err != nil {
				return err
			}
		}
		current, err := s.readOperation(r, id, owner, auth)
		if fault.Code(err) == "resource_not_found" {
			continue
		}
		if err != nil {
			return err
		}
		if result.OperationID != "" {
			return fault.New("dependency_unavailable")
		}
		result = current
	}
	if result.OperationID == "" {
		return fault.New("resource_not_found")
	}
	return writeJSON(w, http.StatusOK, result)
}
