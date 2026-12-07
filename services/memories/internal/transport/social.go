package transport

import (
	"encoding/json"
	"net/http"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

func (s *Server) socialResult(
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
		w.Header().Set("Location", "/api/v1/operations/"+out.OperationID+"?owner=memories")
		return writeJSON(w, 202, op)
	}
	if out.Status == 204 {
		return writeJSON(w, 204, nil)
	}
	value, e := p.Repository.Friendship(r.Context(), p.Actor, out.ID)
	if e != nil {
		return e
	}
	var resource struct {
		Version int64 `json:"version"`
	}
	if e = json.Unmarshal(value, &resource); e != nil {
		return e
	}
	etag(w, "friendship", out.ID, resource.Version)
	if out.Status == 201 {
		w.Header().Set("Location", "/api/v1/friend-requests/"+out.ID)
	}
	return writeJSON(w, out.Status, value)
}

func (s *Server) socialRoutes() {
	s.route(
		"GET /api/v1/friend-requests/{id}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			return s.socialResult(w, r, p, memory.Mutation{ID: id, Status: 200})
		}),
	)

	s.route(
		"GET /api/v1/users/by-handle/{handle}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			value, err := p.Repository.ProfileByID(r.Context(), p.Actor, p.Target)
			if err != nil {
				return err
			}
			return writeJSON(w, 200, value)
		}),
	)

	for path, kind := range map[string]string{"/friends": "friends", "/friend-requests": "requests", "/me/blocks": "blocks"} {
		s.route(
			"GET /api/v1"+path,
			s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				direction := r.URL.Query().Get("direction")
				if direction != "" && direction != "incoming" && direction != "outgoing" {
					return fault.New("invalid_request")
				}
				q, e := s.listQuery(r, p, nil)
				if e != nil {
					return e
				}
				items, e := p.Repository.SocialList(r.Context(), p.Actor, kind, direction, q)
				if e != nil {
					return e
				}
				key := "id"
				if kind == "blocks" {
					key = "user_id"
				}
				return s.writeList(w, q, items, key, nil)
			}),
		)
	}
	s.route(
		"POST /api/v1/friend-requests",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			var in struct {
				Handle string `json:"target_handle"`
			}
			if e := decode(w, r, &in); e != nil {
				return e
			}
			c, e := command(r, p, in)
			if e != nil {
				return e
			}
			out, e := p.Repository.FriendRequest(r.Context(), c, p.Target)
			if e != nil {
				return e
			}
			return s.socialResult(w, r, p, out)
		}),
	)
	for path, accept := range map[string]bool{"POST /api/v1/friend-requests/{id}/accept": true, "DELETE /api/v1/friend-requests/{id}": false} {
		s.route(path, s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "friendship", id)
			if e != nil {
				return e
			}
			c, e := command(r, p, accept)
			if e != nil {
				return e
			}
			out, e := p.Repository.RequestAction(r.Context(), c, id, v, accept)
			if e != nil {
				return e
			}
			return s.socialResult(w, r, p, out)
		}))
	}
	for path, action := range map[string]string{
		"DELETE /api/v1/friends/{id}":   "unfriend",
		"PUT /api/v1/me/blocks/{id}":    "block",
		"DELETE /api/v1/me/blocks/{id}": "unblock",
	} {
		s.route(path, s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			c, e := command(r, p, action)
			if e != nil {
				return e
			}
			out, e := p.Repository.RestrictPerson(r.Context(), c, id, action, s.Keys.Journal)
			if e != nil {
				return e
			}
			return s.socialResult(w, r, p, out)
		}))
	}
	s.route(
		"GET /api/v1/audience-groups/{id}/members",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			q, e := s.listQuery(r, p, nil)
			if e != nil {
				return e
			}
			items, e := p.Repository.GroupMembers(r.Context(), p.Actor, id, q)
			if e != nil {
				return e
			}
			return s.writeList(w, q, items, "user_id", nil)
		}),
	)
	for method, add := range map[string]bool{"PUT": true, "DELETE": false} {
		s.route(
			method+" /api/v1/audience-groups/{id}/members/{user_id}",
			s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				id, e := resourceID(r.PathValue("id"))
				if e != nil {
					return e
				}
				peer, e := resourceID(r.PathValue("user_id"))
				if e != nil {
					return e
				}
				v, e := version(r, "group", id)
				if e != nil {
					return e
				}
				c, e := command(r, p, add)
				if e != nil {
					return e
				}
				out, e := p.Repository.SetMembership(
					r.Context(),
					c,
					id,
					peer,
					v,
					add,
					s.Keys.Journal,
				)
				if e != nil {
					return e
				}
				return s.libraryResult(w, r, p, out, library.Group)
			}),
		)
	}
	s.route(
		"POST /api/v1/access-categories/{id}/audience-preview",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			var in struct {
				Groups []string `json:"proposed_group_ids"`
			}
			if e = decode(w, r, &in); e != nil {
				return e
			}
			if in.Groups == nil {
				in.Groups = []string{}
			}
			q, e := s.listQuery(r, p, in)
			if e != nil {
				return e
			}
			items, e := p.Repository.AudiencePreview(r.Context(), p.Actor, id, "", in.Groups, q)
			if e != nil {
				return e
			}
			return s.writeList(w, q, items, "user_id", map[string]any{"preview_only": true})
		}),
	)
	s.route(
		"GET /api/v1/memories/{id}/preview-as/{viewer}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			viewer, e := resourceID(r.PathValue("viewer"))
			if e != nil {
				return e
			}
			out, e := p.Repository.FriendPreview(r.Context(), p.Actor, id, viewer)
			if e != nil {
				return e
			}
			return writeJSON(w, 200, out)
		}),
	)
	s.route(
		"GET /api/v1/memories/{id}/audience-preview",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			q, e := s.listQuery(r, p, nil)
			if e != nil {
				return e
			}
			items, e := p.Repository.AudiencePreview(r.Context(), p.Actor, "", id, nil, q)
			if e != nil {
				return e
			}
			return s.writeList(
				w,
				q,
				items,
				"user_id",
				map[string]any{"preview_only": true, "effective_now": true},
			)
		}),
	)
}
