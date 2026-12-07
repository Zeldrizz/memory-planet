package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"

	auditwire "memoryplanet/contracts/audit"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

var auditOwners = []string{"identity", "memories", "media", "archives"}

// fanout waits for every fixed participant. A dependency failure can never be
// mistaken for an empty page/not-found, nor can two owners race for first reply.
func (s *Server) fanout(r *http.Request, path func(string) string, input any) ([]json.RawMessage, []error) {
	out := make([]json.RawMessage, len(auditOwners))
	errs := make([]error, len(auditOwners))
	var wg sync.WaitGroup
	for i, owner := range auditOwners {
		wg.Go(func() {
			auth := s.sessionAuthorization(r)
			if owner != "identity" {
				auth, errs[i] = s.delegation(r, owner, "")
				if errs[i] != nil {
					return
				}
			}
			method := "POST"
			if input == nil {
				method = "GET"
			}
			errs[i] = s.Clients[owner].JSON(r.Context(), method, path(owner), auth, input, &out[i])
		})
	}
	wg.Wait()
	return out, errs
}
func (s *Server) auditPage(w http.ResponseWriter, r *http.Request, session Session) error {
	now := time.Now().UTC()
	c := securetoken.Cursor{
		Actor:     session.User.ID,
		Filter:    "audit-v1",
		Cutoff:    now,
		CreatedAt: now,
		ID:        "ffffffff-ffff-ffff-ffff-ffffffffffff",
		ExpiresAt: now.Add(time.Hour),
	}
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		var err error
		c, err = s.Config.Cursor.DecodeCursor(raw, session.User.ID, "audit-v1", now)
		if err != nil {
			return fault.New("invalid_cursor")
		}
	}
	window := auditwire.Window{Cutoff: c.Cutoff, CreatedAt: c.CreatedAt, ID: c.ID}
	if !window.Valid() {
		return fault.New("invalid_cursor")
	}
	raw, errs := s.fanout(r, func(string) string { return "/internal/v1/audit:page" }, window)
	items := make([]auditwire.Item, 0, 204)
	seen := map[string]bool{}
	for i, data := range raw {
		if errs[i] != nil {
			return errs[i]
		}
		var page auditwire.Page
		if json.Unmarshal(data, &page) != nil || len(page.Items) > 51 {
			return fault.New("dependency_unavailable")
		}
		for _, item := range page.Items {
			if seen[item.ID] || item.CreatedAt.After(c.Cutoff) || item.CreatedAt.After(c.CreatedAt) ||
				(item.CreatedAt.Equal(c.CreatedAt) && item.ID >= c.ID) {
				return fault.New("dependency_unavailable")
			}
			seen[item.ID] = true
			items = append(items, item)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID > items[j].ID
		}
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
	next := ""
	if len(items) > 50 {
		items = items[:50]
		c.ID = items[49].ID
		c.CreatedAt = items[49].CreatedAt
		var err error
		next, err = s.Config.Cursor.EncodeCursor(c)
		if err != nil {
			return err
		}
	}
	return writeJSON(w, 200, map[string]any{"items": items, "next_cursor": next})
}
func (s *Server) operation(w http.ResponseWriter, r *http.Request, _ Session) error {
	id, err := resourceID(r.PathValue("id"))
	if err != nil {
		return err
	}
	raw, errs := s.fanout(r, func(owner string) string {
		if owner == "identity" {
			return "/internal/v1/operations/" + id
		}
		return "/internal/v1/public/api/v1/operations/" + id
	}, nil)
	var result json.RawMessage
	for i, data := range raw {
		if fault.Code(errs[i]) == "resource_not_found" {
			continue
		}
		if errs[i] != nil {
			return errs[i]
		}
		if result != nil {
			s.Logger.Error("duplicate operation authority", "route", r.Pattern)
			return fault.New("dependency_unavailable")
		}
		result = data
	}
	if result == nil {
		return fault.New("resource_not_found")
	}
	return writeJSON(w, 200, result)
}

// waitTick is bounded by the request deadline and is used only for a command
// whose durable owner already accepted it; it never replays a new mutation.
func waitTick(ctx context.Context) error {
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fault.New("dependency_unavailable")
	case <-timer.C:
		return nil
	}
}
