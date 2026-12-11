package transport

import (
	"context"
	"net/http"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type MediaCommands interface {
	RetryMedia(context.Context, memory.Command, string, int64) (memory.Mutation, error)
	ReprocessMedia(context.Context, memory.Command, string, int64) (memory.Mutation, error)
	UpdateMedia(context.Context, memory.Command, string, int64, *string, *string) (memory.Mutation, error)
	DeleteMedia(context.Context, memory.Command, string, int64, securetoken.Keyring) (memory.Mutation, error)
}

func (s *Server) mediaCommandRoutes() {
	s.route(
		"POST /api/v1/media/{id}/retry",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "media", id)
			if e != nil {
				return e
			}
			c, e := command(r, p, "retry")
			if e != nil {
				return e
			}
			_, e = p.Repository.RetryMedia(r.Context(), c, id, v)
			if e != nil {
				return e
			}
			w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/media/"+id+"/processing", p.Owner))
			return writeJSON(w, 202, map[string]string{"asset_id": id, "state": "VERIFYING"})
		}),
	)
	s.route(
		"POST /api/v1/media/{id}/reprocess",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "media", id)
			if e != nil {
				return e
			}
			c, e := command(r, p, "reprocess")
			if e != nil {
				return e
			}
			if _, e = p.Repository.ReprocessMedia(r.Context(), c, id, v); e != nil {
				return e
			}
			w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/media/"+id+"/processing", p.Owner))
			return writeJSON(w, 202, map[string]string{"asset_id": id, "state": "VERIFYING"})
		}),
	)
	s.route(
		"DELETE /api/v1/media/{id}",
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
			id, e := resourceID(r.PathValue("id"))
			if e != nil {
				return e
			}
			v, e := version(r, "media", id)
			if e != nil {
				return e
			}
			c, e := command(r, p, "delete")
			if e != nil {
				return e
			}
			out, e := p.Repository.DeleteMedia(r.Context(), c, id, v, s.Keys.Journal)
			if e != nil {
				return e
			}
			op, e := p.Repository.PrivacyOperation(r.Context(), p.Actor, out.OperationID)
			if e != nil {
				return e
			}
			w.Header().Set("Location", "/api/v1/operations/"+out.OperationID+"?owner=memories")
			return writeJSON(w, 202, op)
		}),
	)
}
