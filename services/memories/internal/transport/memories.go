package transport

import (
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/observability"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func resourceID(value string) (string, error) {
	id, e := uuid.Parse(value)
	if e != nil {
		return "", fault.New("invalid_request")
	}
	return id.String(), nil
}

func version(r *http.Request, kind, id string) (int64, error) {
	h := r.Header.Get("If-Match")
	if h == "" {
		return 0, fault.New("precondition_required")
	}
	prefix := `"` + kind + ":" + id + ":"
	if !strings.HasPrefix(h, prefix) || !strings.HasSuffix(h, `"`) {
		return 0, fault.New("invalid_request")
	}
	v, e := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(h, prefix), `"`), 10, 64)
	if e != nil || v < 1 {
		return 0, fault.New("invalid_request")
	}
	return v, nil
}

func etag(w http.ResponseWriter, kind, id string, v int64) {
	w.Header().Set("ETag", `"`+kind+":"+id+":"+strconv.FormatInt(v, 10)+`"`)
}

func command(r *http.Request, p Principal, body any) (memory.Command, error) {
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 1 || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return memory.Command{}, fault.New("precondition_required")
	}
	encoded, e := json.Marshal(struct {
		Body    any    `json:"body"`
		Version string `json:"version"`
	}{body, r.Header.Get("If-Match")})
	if e != nil {
		return memory.Command{}, e
	}
	return memory.Command{
		Actor: p.Actor,
		Scope: r.Method + " " + r.URL.Path,
		Key:   key,
		Hash:  security.Hash(string(encoded)),
	}, nil
}

func parseFilter(r *http.Request) (memory.Filter, error) {
	q := r.URL.Query()
	f := memory.Filter{
		MediaKind:       q.Get("media_kind"),
		Owner:           q.Get("owner"),
		AuthorID:        q.Get("author_id"),
		CategoryID:      q.Get("category_id"),
		TagID:           q.Get("tag_id"),
		CollectionID:    q.Get("collection_id"),
		State:           q.Get("state"),
		Query:           q.Get("q"),
		From:            q.Get("date_from"),
		To:              q.Get("date_to"),
		WithoutLocation: q.Get("has_location") == "false",
	}
	if f.Owner == "" {
		f.Owner = "all"
	}
	if f.Owner != "all" && f.Owner != "me" && f.Owner != "friends" {
		return f, fault.New("invalid_request")
	}
	if f.State != "" && f.State != "draft" && f.State != "trashed" {
		return f, fault.New("invalid_request")
	}
	if f.State != "" {
		f.Owner = "me"
	}
	for _, id := range []string{f.AuthorID, f.CategoryID, f.TagID, f.CollectionID} {
		if id != "" {
			if _, e := resourceID(id); e != nil {
				return f, e
			}
		}
	}
	if f.MediaKind != "" && f.MediaKind != "IMAGE" && f.MediaKind != "VIDEO" && f.MediaKind != "AUDIO" &&
		f.MediaKind != "ATTACHMENT" {
		return f, fault.New("invalid_request")
	}
	if f.From != "" && f.To != "" && f.From >= f.To {
		return f, fault.Invalid("date", "Конец периода должен быть позже его начала.")
	}
	if v := q.Get("has_location"); v != "" && v != "true" && v != "false" {
		return f, fault.New("invalid_request")
	}
	if len(f.Query) > 500 {
		return f, fault.New("invalid_request")
	}
	for _, v := range []string{f.From, f.To} {
		if v != "" {
			if _, e := time.Parse("2006-01-02", v); e != nil {
				return f, fault.Invalid("date", "Ожидается YYYY-MM-DD.")
			}
		}
	}
	return f, nil
}

func (s *Server) memoryResult(
	w http.ResponseWriter,
	r *http.Request,
	p Principal,
	out memory.Mutation,
) error {
	if out.OperationID != "" {
		op, e := p.Repository.PrivacyOperation(r.Context(), p.Actor, out.OperationID)
		if e != nil {
			return e
		}
		op["id"] = out.ID
		w.Header().Set("Location", "/api/v1/operations/"+out.OperationID+"?owner=memories")
		return writeJSON(w, 202, op)
	}
	record, e := p.Repository.Memory(r.Context(), p.Actor, out.ID)
	if e != nil {
		return e
	}
	etag(w, "memory", record.ID, record.Version)
	if out.Status == 201 {
		w.Header().Set("Location", "/api/v1/memories/"+record.ID)
	}
	return writeJSON(w, out.Status, record)
}

func (s *Server) memoryRoutes() {
	s.route("GET /api/v1/memories/{id}/activity", s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
		id, err := resourceID(r.PathValue("id"))
		if err != nil {
			return err
		}
		q, err := s.listQuery(r, p, nil)
		if err != nil {
			return err
		}
		rows, err := p.Repository.MemoryActivity(r.Context(), p.Actor, id, q)
		if err != nil {
			return err
		}
		page, err := paging.Complete(s.Keys.Cursor, q, rows, func(item memory.Activity) string { return item.Key() })
		if err != nil {
			return err
		}
		return writeJSON(w, 200, page)
	}))

	s.route(
		"GET /api/v1/memory-filters",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			q, e := s.listQuery(r, p, nil)
			if e != nil {
				return e
			}
			rows, e := p.Repository.MemoryFilters(r.Context(), p.Actor, q)
			if e != nil {
				return e
			}
			page, e := paging.Complete(
				s.Keys.Cursor,
				q,
				rows,
				func(f memory.Facet) string { return f.Key() },
			)
			if e != nil {
				return e
			}
			out := map[string]any{"next_cursor": page.NextCursor, "limit_per_facet": q.Limit}
			grouped := map[string][]memory.Facet{
				"authors":     {},
				"categories":  {},
				"tags":        {},
				"collections": {},
			}
			for _, f := range page.Items {
				grouped[f.Kind] = append(grouped[f.Kind], f)
			}
			for kind, values := range grouped {
				out[kind] = values
			}
			return writeJSON(w, 200, out)
		}),
	)
	s.route(
		"POST /api/v1/map/clusters/expand",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			var in struct {
				Token  string `json:"cluster_token"`
				Cursor string `json:"cursor"`
				Limit  int    `json:"limit"`
			}
			if e := decode(w, r, &in); e != nil {
				return e
			}
			if in.Limit == 0 {
				in.Limit = 50
			}
			if in.Limit < 1 || in.Limit > 100 {
				return fault.New("invalid_request")
			}
			page, e := p.Repository.ExpandCluster(
				r.Context(),
				p.Actor,
				in.Token,
				in.Cursor,
				in.Limit,
				s.Keys.Cursor,
			)
			if e != nil {
				return e
			}
			return writeJSON(w, 200, page)
		}),
	)

	s.route(
		"POST /api/v1/map/clusters/previews",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			var in struct {
				Token  string `json:"cluster_token"`
				Cursor string `json:"cursor"`
				Limit  int    `json:"limit"`
			}
			if e := decode(w, r, &in); e != nil {
				return e
			}
			if in.Limit == 0 {
				in.Limit = memory.ClusterPreviewDefaultItems
			}
			if in.Limit < 1 || in.Limit > memory.ClusterPreviewMaxItems {
				return fault.New("invalid_request")
			}
			page, e := p.Repository.ClusterPreviews(
				r.Context(),
				p.Actor,
				in.Token,
				in.Cursor,
				in.Limit,
				s.Keys.Cursor,
			)
			if e != nil {
				return e
			}
			return writeJSON(w, 200, page)
		}),
	)

	s.route(
		"PUT /api/v1/memories/{id}/media-order",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "memory", id)
			if e != nil {
				return e
			}
			var in struct {
				IDs []string `json:"asset_ids"`
			}
			if e = decode(w, r, &in); e != nil {
				return e
			}
			c, e := command(r, p, in)
			if e != nil {
				return e
			}
			out, e := p.Repository.OrderMedia(r.Context(), c, id, v, in.IDs)
			if e != nil {
				return e
			}
			return s.memoryResult(w, r, p, out)
		}),
	)

	s.route(
		"POST /api/v1/memories",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			var in memory.Input
			if e := decode(w, r, &in); e != nil {
				return e
			}
			c, e := command(r, p, in)
			if e != nil {
				return e
			}
			out, e := p.Repository.CreateMemory(r.Context(), c, in)
			if e != nil {
				return e
			}
			created(w, out, observability.Memory)
			return s.memoryResult(w, r, p, out)
		}),
	)
	s.route(
		"GET /api/v1/memories/{id}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			record, e := p.Repository.Memory(r.Context(), p.Actor, id)
			if e != nil {
				return e
			}
			etag(w, "memory", id, record.Version)
			return writeJSON(w, 200, record)
		}),
	)
	s.route(
		"PATCH /api/v1/memories/{id}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "memory", id)
			if e != nil {
				return e
			}
			var in memory.Patch
			if e = decode(w, r, &in); e != nil {
				return e
			}
			c, e := command(r, p, in)
			if e != nil {
				return e
			}
			out, e := p.Repository.PatchMemory(r.Context(), c, id, v, in, s.Keys.Journal)
			if e != nil {
				return e
			}
			return s.memoryResult(w, r, p, out)
		}),
	)
	for path, action := range map[string]string{
		"POST /api/v1/memories/{id}/publish":   "publish",
		"POST /api/v1/memories/{id}/unpublish": "unpublish",
		"DELETE /api/v1/memories/{id}":         "trash",
		"POST /api/v1/memories/{id}/restore":   "restore",
		"POST /api/v1/memories/{id}/purge":     "purge",
	} {
		s.route(path, s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "memory", id)
			if e != nil {
				return e
			}
			if action == "purge" {
				var in struct {
					Confirm bool `json:"confirm"`
				}
				if e = decode(w, r, &in); e != nil {
					return e
				}
				if !in.Confirm {
					return fault.New("invalid_request")
				}
			}
			c, e := command(r, p, action)
			if e != nil {
				return e
			}
			out, e := p.Repository.TransitionMemory(r.Context(), c, id, v, action, s.Keys.Journal)
			if e != nil {
				return e
			}
			return s.memoryResult(w, r, p, out)
		}))
	}
	s.route(
		"GET /api/v1/memories",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			f, e := parseFilter(r)
			if e != nil {
				return e
			}
			limit := 50
			if l := r.URL.Query().Get("limit"); l != "" {
				limit, e = strconv.Atoi(l)
				if e != nil || limit < 1 || limit > 100 {
					return fault.New("invalid_request")
				}
			}
			page, e := p.Repository.ListMemories(
				r.Context(),
				p.Actor,
				f,
				limit,
				r.URL.Query().Get("cursor"),
				s.Keys.Cursor,
			)
			if e != nil {
				return e
			}
			return writeJSON(w, 200, page)
		}),
	)
	s.route(
		"GET /api/v1/map/memories",
		s.handle(func(w http.ResponseWriter, r *http.Request) error {
			actor, err := s.mapActor(r)
			if err != nil {
				return err
			}
			f, e := parseFilter(r)
			if e != nil {
				return e
			}
			if f.State != "" {
				return fault.New("invalid_request")
			}
			q := r.URL.Query()
			var b memory.Bounds
			var zoom float64
			for name, target := range map[string]*float64{"west": &b.West, "east": &b.East, "south": &b.South, "north": &b.North, "zoom": &zoom} {
				*target, e = strconv.ParseFloat(q.Get(name), 64)
				if e != nil || math.IsNaN(*target) || math.IsInf(*target, 0) {
					return fault.New("invalid_request")
				}
			}
			if b.West < -180 || b.West > 180 || b.East < -180 || b.East > 180 || b.South < -90 ||
				b.North > 90 ||
				b.South > b.North ||
				zoom > 22 ||
				len(q.Get("viewport_id")) > 100 {
				return fault.New("invalid_request")
			}
			items, e := s.Map.Read(r.Context(), actor, f, b, zoom)
			if e != nil {
				return e
			}
			return writeJSON(
				w,
				200,
				map[string]any{
					"viewport_id":        q.Get("viewport_id"),
					"items":              items,
					"clustering_version": "grid-v1",
					"truncated":          false,
				},
			)
		}),
	)
	s.route(
		"GET /api/v1/operations/{id}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			op, e := p.Repository.PrivacyOperation(r.Context(), p.Actor, id)
			if e != nil {
				return e
			}
			return writeJSON(w, 200, op)
		}),
	)
}
