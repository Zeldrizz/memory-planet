package transport

import (
	"net/http"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/observability"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

func (s *Server) libraryResult(
	w http.ResponseWriter,
	r *http.Request,
	p Principal,
	out memory.Mutation,
	kind library.Kind,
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
	if out.Status == 204 {
		return writeJSON(w, 204, nil)
	}
	nodes, e := p.Repository.Library(r.Context(), p.Actor, kind, out.ID)
	if e != nil {
		return e
	}
	etag(w, string(kind), out.ID, nodes[0].Version)
	if out.Status == 201 {
		w.Header().Set("Location", servicehttp.OwnedResourceURL(r.URL.Path+"/"+out.ID, nodes[0].OwnerID))
	}
	return writeJSON(w, out.Status, nodes[0])
}

func (s *Server) libraryRoutes() {
	for method, add := range map[string]bool{"PUT": true, "DELETE": false} {
		s.route(
			method+" /api/v1/collections/{id}/memories/{memory_id}",
			s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				id, err := resourceID(r.PathValue("id"))
				if err != nil {
					return err
				}
				memoryID, err := resourceID(r.PathValue("memory_id"))
				if err != nil {
					return err
				}
				v, err := version(r, "collection", id)
				if err != nil {
					return err
				}
				c, err := command(r, p, add)
				if err != nil {
					return err
				}
				out, err := p.Repository.SetCollectionMemory(r.Context(), c, id, memoryID, v, add, s.Keys.Journal)
				if err != nil {
					return err
				}
				return s.libraryResult(w, r, p, out, library.Collection)
			}),
		)
	}

	for path, kind := range map[string]library.Kind{
		"access-categories": library.Category,
		"audience-groups":   library.Group,
		"tags":              library.Tag,
		"collections":       library.Collection,
	} {
		base := "/api/v1/" + path
		s.route("GET "+base, s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			limit, e := listLimit(r)
			if e != nil {
				return e
			}
			includeShared := r.URL.Query().Get("include_shared")
			if includeShared != "" && includeShared != "true" && includeShared != "false" {
				return fault.New("invalid_request")
			}
			page, e := p.Repository.ListLibrary(r.Context(), p.Actor, kind,
				kind == library.Collection && includeShared == "true", limit, r.URL.Query().Get("cursor"), s.Keys.Cursor)
			if e != nil {
				return e
			}
			return writeJSON(w, 200, page)
		}))
		s.route(
			"GET "+base+"/{id}",
			s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				id, e := resourceID(r.PathValue("id"))
				if e != nil {
					return e
				}
				return s.libraryResult(w, r, p, memory.Mutation{ID: id, Status: 200}, kind)
			}),
		)
		s.route(
			"POST "+base,
			s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				var in library.Input
				if e := decode(w, r, &in); e != nil {
					return e
				}
				c, e := command(r, p, in)
				if e != nil {
					return e
				}
				out, e := p.Repository.CreateLibrary(r.Context(), c, kind, in)
				if e != nil {
					return e
				}
				switch kind {
				case library.Collection:
					created(w, out, observability.Album)
				case library.Tag:
					created(w, out, observability.Tag)
				case library.Group:
					created(w, out, observability.Group)
				}
				return s.libraryResult(w, r, p, out, kind)
			}),
		)
		s.route(
			"PATCH "+base+"/{id}",
			s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				id, e := resourceID(r.PathValue("id"))
				if e != nil {
					return e
				}
				v, e := version(r, string(kind), id)
				if e != nil {
					return e
				}
				var patch struct {
					Members          *[]library.Member `json:"members"`
					ShareWithFriends *bool             `json:"share_with_friends"`
					Collaborative    *bool             `json:"collaborative"`
					CategoryID       *string           `json:"category_id"`
					Name             *string           `json:"name"`
					Title            *string           `json:"title"`
					Description      *string           `json:"description"`
				}
				if e = decode(w, r, &patch); e != nil {
					return e
				}
				c, e := command(r, p, patch)
				if e != nil {
					return e
				}
				previous, replayed, e := p.Repository.ReplayPublicCommand(r.Context(), c)
				if e != nil {
					return e
				}
				if replayed {
					return s.libraryResult(w, r, p, previous, kind)
				}
				old, e := p.Repository.Library(r.Context(), p.Actor, kind, id)
				if e != nil {
					return e
				}
				in := library.Input{Name: old[0].Name, Title: old[0].Title, Description: old[0].Description,
					ShareWithFriends: old[0].ShareWithFriends, CategoryID: old[0].CategoryID, Collaborative: old[0].Collaborative}
				if patch.Members != nil {
					in.Members = *patch.Members
				}
				if patch.Collaborative != nil {
					in.Collaborative = *patch.Collaborative
				}
				if patch.ShareWithFriends != nil {
					in.ShareWithFriends = *patch.ShareWithFriends
				}
				if patch.CategoryID != nil {
					in.CategoryID = *patch.CategoryID
				}
				if patch.Name != nil {
					in.Name = *patch.Name
				}
				if patch.Title != nil {
					in.Title = *patch.Title
				}
				if patch.Description != nil {
					in.Description = *patch.Description
				}
				out, e := p.Repository.UpdateLibrary(r.Context(), c, id, v, kind, in, s.Keys.Journal)
				if e != nil {
					return e
				}
				return s.libraryResult(w, r, p, out, kind)
			}),
		)
		deletePath := "DELETE " + base + "/{id}"
		if kind == library.Category {
			deletePath = "POST " + base + "/{id}/deletion"
		}
		s.route(deletePath, s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, string(kind), id)
			if e != nil {
				return e
			}
			var in struct {
				Destination string `json:"move_to_category_id"`
			}
			if kind == library.Category {
				if e = decode(w, r, &in); e != nil {
					return e
				}
				if in.Destination != "" {
					if _, e = resourceID(in.Destination); e != nil {
						return e
					}
				}
			}
			c, e := command(r, p, in)
			if e != nil {
				return e
			}
			out, e := p.Repository.DeleteLibrary(
				r.Context(),
				c,
				id,
				v,
				kind,
				in.Destination,
				s.Keys.Journal,
			)
			if e != nil {
				return e
			}
			return s.libraryResult(w, r, p, out, kind)
		}))
	}
	s.route(
		"PUT /api/v1/access-categories/{id}/grants",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "category", id)
			if e != nil {
				return e
			}
			var in struct {
				GroupIDs []string `json:"group_ids"`
			}
			if e = decode(w, r, &in); e != nil {
				return e
			}
			c, e := command(r, p, in)
			if e != nil {
				return e
			}
			out, e := p.Repository.ReplaceGrants(
				r.Context(),
				c,
				id,
				v,
				in.GroupIDs,
				s.Keys.Journal,
			)
			if e != nil {
				return e
			}
			return s.libraryResult(w, r, p, out, library.Category)
		}),
	)
}
