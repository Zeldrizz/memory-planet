package transport

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/google/uuid"

	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// The explicit owner selects the data shard. Legacy reads may also obtain it
// from the UUID directory before refreshing access to that owner.
func requestOwner(r *http.Request, actor string) (string, error) {
	query, err := parseQuery(r)
	if err != nil {
		return "", err
	}
	values, present := query["owner_id"]
	if !present {
		return canonicalOwner(actor)
	}
	if len(values) != 1 {
		return "", fault.New("invalid_request")
	}
	return canonicalOwner(values[0])
}

func (s *Server) requestScope(w http.ResponseWriter, r *http.Request, actor string, extra []string) (RequestScope, error) {
	empty := RequestScope{}
	owner, err := requestOwner(r, actor)
	if err != nil {
		return empty, err
	}
	var kind string
	switch r.Pattern {
	case "GET /api/v1/memories/{id}", "GET /api/v1/memories/{id}/activity":
		kind = "memory"
	case "GET /api/v1/collections/{id}":
		kind = "collection"
	}
	owner, err = s.legacyOwner(r, kind, r.PathValue("id"), owner)
	if err != nil {
		return empty, err
	}
	return s.prepareScope(w, r, actor, owner, extra)
}

// The index is used only for the historical shape, after authentication. An
// explicit owner remains authoritative for selection and never falls back.
func (s *Server) legacyOwner(r *http.Request, kind, id, fallback string) (string, error) {
	if s.LegacyOwners == nil || kind == "" || r.URL.Query().Has("owner_id") {
		return fallback, nil
	}
	if _, err := resourceID(id); err != nil {
		return "", err
	}
	owner, err := s.LegacyOwners.Lookup(r.Context(), kind, id)
	if err != nil {
		return "", err
	}
	if owner == "" {
		return fallback, nil
	}
	return owner, nil
}

func (s *Server) prepareScope(w http.ResponseWriter, r *http.Request, actor, owner string, extra []string) (RequestScope, error) {
	empty := RequestScope{}
	owners := append(slices.Clone(extra), owner)
	related, candidates, err := s.listSelection(w, r, actor)
	if err != nil {
		return empty, err
	}
	owners = append(owners, candidates...)
	prepare := s.Access.PrepareOwners
	if related {
		prepare = s.Access.Prepare
	}
	snapshot, err := prepare(r.Context(), actor, owners)
	if err != nil {
		return empty, err
	}
	if related {
		candidates = make([]string, 0, len(snapshot.Statuses))
		for _, status := range snapshot.Statuses {
			candidates = append(candidates, status.ID)
		}
	}
	if candidates == nil {
		candidates = []string{actor}
	}
	slices.Sort(candidates)
	candidates = slices.Compact(candidates)
	return RequestScope{Snapshot: snapshot, Owner: owner, Candidates: candidates}, nil
}

// Only aggregate views enumerate related owners. Detail reads and commands
// refresh their explicit participants, so a failed unrelated primary is irrelevant.
func (s *Server) listSelection(w http.ResponseWriter, r *http.Request, actor string) (bool, []string, error) {
	var filter memory.Filter
	switch r.Method + " " + r.URL.Path {
	case "GET /api/v1/memories":
		var err error
		filter, err = parseFilter(r)
		if err != nil {
			return false, nil, err
		}
	case "GET /api/v1/memory-filters":
		return true, nil, nil
	case "GET /api/v1/collections":
		return r.URL.Query().Get("include_shared") == "true", nil, nil
	case "POST /api/v1/map/clusters/expand", "POST /api/v1/map/clusters/previews":
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			return false, nil, fault.New("payload_too_large")
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var input struct {
			Token string `json:"cluster_token"`
		}
		if json.Unmarshal(raw, &input) != nil {
			return false, nil, fault.New("invalid_request")
		}
		filter, err = memory.ClusterSelection(s.Keys.Cursor, actor, input.Token, time.Now())
		if err != nil {
			return false, nil, err
		}
	default:
		return false, nil, nil
	}
	if owner := mapread.SingleOwner(actor, filter); owner != "" {
		if _, err := canonicalOwner(owner); err != nil {
			return false, nil, err
		}
		return false, []string{owner}, nil
	}
	return true, nil, nil
}

func parseQuery(r *http.Request) (url.Values, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, fault.New("invalid_request")
	}
	return query, nil
}

func canonicalOwner(value string) (string, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil || id.String() != value {
		return "", fault.New("invalid_request")
	}
	return value, nil
}
