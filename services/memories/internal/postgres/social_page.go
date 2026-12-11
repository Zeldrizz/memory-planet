package postgres

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

type socialSelection struct {
	Kind      string   `json:"kind"`
	Direction string   `json:"direction,omitempty"`
	ID        string   `json:"id,omitempty"`
	Proposed  []string `json:"proposed"`
}

func (s socialSelection) validate() error {
	if s.Direction != "" && s.Direction != "incoming" && s.Direction != "outgoing" {
		return fault.New("invalid_request")
	}
	switch s.Kind {
	case "friends", "requests", "blocks":
		if s.ID != "" || s.Proposed != nil {
			return fault.New("invalid_request")
		}
	case "group-members", "memory-audience":
		if !canonicalID(s.ID) || s.Direction != "" || s.Proposed != nil {
			return fault.New("invalid_request")
		}
	case "category-audience":
		if !canonicalID(s.ID) || s.Direction != "" {
			return fault.New("invalid_request")
		}
		if err := library.ValidateIDs(s.Proposed); err != nil {
			return err
		}
	default:
		return fault.New("invalid_request")
	}
	return nil
}
func (s socialSelection) key() string {
	if s.Kind == "friends" || s.Kind == "requests" {
		return "id"
	}
	return "user_id"
}
func audienceSelection(categoryID, memoryID string, proposed []string) (socialSelection, error) {
	if memoryID != "" {
		if categoryID != "" || proposed != nil {
			return socialSelection{}, fault.New("invalid_request")
		}
		return socialSelection{Kind: "memory-audience", ID: memoryID}, nil
	}
	cloned := slices.Clone(proposed)
	if proposed != nil {
		slices.Sort(cloned)
	}
	return socialSelection{Kind: "category-audience", ID: categoryID, Proposed: cloned}, nil
}
func socialQuery(keys security.Keyring, actor string, selection socialSelection, epoch string, version int64, limit int, cursor string) (paging.Query, error) {
	if !canonicalID(actor) {
		return paging.Query{}, fault.New("invalid_request")
	}
	if err := selection.validate(); err != nil {
		return paging.Query{}, err
	}
	raw, _ := json.Marshal(struct {
		Purpose   string          `json:"purpose"`
		Selection socialSelection `json:"selection"`
		Epoch     string          `json:"epoch"`
		Version   int64           `json:"version"`
	}{"memoryplanet/social-page/v1", selection, epoch, version})
	q, err := paging.Decode(keys, actor, security.HexHash(raw), cursor, limit, time.Now().UTC())
	if err == nil && q.After != "" && !canonicalID(q.After) {
		err = fault.New("invalid_cursor")
	}
	return q, err
}

// A whole row is the smallest wire unit: reduce the page prefix when needed,
// never truncate a profile or its permission fields to make the response fit.
func socialPage(keys security.Keyring, q paging.Query, rows []json.RawMessage, key string) (paging.Page[json.RawMessage], error) {
	type entry struct {
		id  string
		raw json.RawMessage
	}
	indexed := make([]entry, len(rows))
	ids := make([]string, len(rows))
	size, count := 2048+len(`{"items":[],"next_cursor":""}`), 0
	for i, row := range rows {
		var fields map[string]json.RawMessage
		if json.Unmarshal(row, &fields) != nil || json.Unmarshal(fields[key], &ids[i]) != nil || !canonicalID(ids[i]) || (i > 0 && ids[i] <= ids[i-1]) {
			return paging.Page[json.RawMessage]{}, fault.New("dependency_unavailable")
		}
		indexed[i] = entry{ids[i], row}
		if count < q.Limit && count == i {
			if size+len(row)+1 > libraryBodyBudgetBytes {
				if count == 0 {
					return paging.Page[json.RawMessage]{}, fault.New("dependency_unavailable")
				}
			} else {
				size += len(row) + 1
				count++
			}
		}
	}
	if count < len(rows) {
		q.Limit = count
	}
	page, err := paging.Complete(keys, q, indexed, func(row entry) string { return row.id })
	if err != nil || len(page.NextCursor) > 2048 {
		return paging.Page[json.RawMessage]{}, fault.New("internal_error")
	}
	result := paging.Page[json.RawMessage]{Items: make([]json.RawMessage, len(page.Items)), NextCursor: page.NextCursor}
	for i, row := range page.Items {
		result.Items[i] = row.raw
	}
	return result, nil
}

func (s *Store) ListSocial(ctx context.Context, actor, kind, direction string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	selection := socialSelection{Kind: kind, Direction: direction}
	q, err := socialQuery(keys, actor, selection, s.Epoch, 0, limit, cursor)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	rows, err := s.SocialList(ctx, actor, kind, direction, q)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return socialPage(keys, q, rows, selection.key())
}
func (s *Store) ListGroupMembers(ctx context.Context, actor, id string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	selection := socialSelection{Kind: "group-members", ID: id}
	q, err := socialQuery(keys, actor, selection, s.Epoch, 0, limit, cursor)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	rows, err := s.GroupMembers(ctx, actor, id, q)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return socialPage(keys, q, rows, selection.key())
}
func (s *Store) PreviewAudience(ctx context.Context, actor, categoryID, memoryID string, proposed []string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	selection, err := audienceSelection(categoryID, memoryID, proposed)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	q, err := socialQuery(keys, actor, selection, s.Epoch, 0, limit, cursor)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	rows, err := s.AudiencePreview(ctx, actor, categoryID, memoryID, selection.Proposed, q)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return socialPage(keys, q, rows, selection.key())
}
