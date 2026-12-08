package transport

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func (s *Server) listQuery(r *http.Request, p Principal, body any) (paging.Query, error) {
	params := r.URL.Query()
	limit, err := listLimit(r)
	if err != nil {
		return paging.Query{}, err
	}
	cursor := params.Get("cursor")
	params.Del("cursor")
	params.Del("limit")
	encoded, err := json.Marshal(body)
	if err != nil {
		return paging.Query{}, err
	}
	scope := "directory-v1:" + hex.EncodeToString(
		security.Hash(r.Method+" "+r.URL.Path+"?"+params.Encode()+":"+string(encoded)),
	)
	return paging.Decode(s.Keys.Cursor, p.Actor, scope, cursor, limit, time.Now())
}

func listLimit(r *http.Request) (int, error) {
	limit := 50
	if value := r.URL.Query().Get("limit"); value != "" {
		var err error
		limit, err = strconv.Atoi(value)
		if err != nil {
			return 0, fault.New("invalid_request")
		}
	}
	if limit < 1 || limit > 100 {
		return 0, fault.New("invalid_request")
	}
	return limit, nil
}

func (s *Server) writeList(
	w http.ResponseWriter,
	q paging.Query,
	rows []json.RawMessage,
	key string,
	fields map[string]any,
) error {
	// Validate the continuation key instead of swallowing a projection error.
	var lastID string
	if len(rows) > q.Limit {
		var item map[string]json.RawMessage
		if err := json.Unmarshal(rows[q.Limit-1], &item); err != nil {
			return err
		}
		if err := json.Unmarshal(item[key], &lastID); err != nil {
			return err
		}
		if lastID == "" {
			return fault.New("internal_error")
		}
	}
	page, err := paging.Complete(s.Keys.Cursor, q, rows, func(json.RawMessage) string { return lastID })
	if err != nil {
		return err
	}
	if fields == nil {
		fields = map[string]any{}
	}
	fields["items"], fields["next_cursor"] = page.Items, page.NextCursor
	return writeJSON(w, 200, fields)
}
