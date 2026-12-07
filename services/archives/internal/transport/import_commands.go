package transport

import (
	"net/http"
	"strconv"
	"strings"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

func (s Server) importCommandRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(fn), "web-bff"))
	}
	route(
		"GET /internal/v1/public/api/v1/archives/imports",
		func(w http.ResponseWriter, r *http.Request) error {
			status, _, err := s.owner(r.Context(), r)
			if err != nil {
				return err
			}
			items, err := s.ImportQueries.ImportList(r.Context(), status)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, map[string]any{"items": items})
		},
	)
	route(
		"GET /internal/v1/public/api/v1/archives/imports/{id}/items",
		func(w http.ResponseWriter, r *http.Request) error {
			id := r.PathValue("id")
			if !workflow.ValidID(id) {
				return fault.New("invalid_request")
			}
			var after int64
			if cursor := r.URL.Query().Get("cursor"); cursor != "" {
				var err error
				after, err = strconv.ParseInt(cursor, 10, 64)
				if err != nil || after < 0 {
					return fault.New("invalid_cursor")
				}
			}
			status, _, err := s.owner(r.Context(), r)
			if err != nil {
				return err
			}
			out, err := s.ImportQueries.ImportItems(r.Context(), status, id, after)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		},
	)
	route(
		"POST /internal/v1/public/api/v1/archives/imports/{id}/apply",
		func(w http.ResponseWriter, r *http.Request) error {
			status, _, err := s.owner(r.Context(), r)
			if err != nil {
				return err
			}
			var input struct {
				Confirm bool `json:"confirm"`
			}
			if err = decode(w, r, &input); err != nil {
				return err
			}
			if !input.Confirm {
				return fault.New("invalid_request")
			}
			id := r.PathValue("id")
			out, err := s.Imports.Apply(r.Context(), status.ID, id, r.Header.Get("Idempotency-Key"))
			if err != nil {
				return err
			}
			w.Header().Set("Location", "/api/v1/archives/imports/"+id)
			return servicehttp.JSON(w, 202, out)
		},
	)
	route(
		"POST /internal/v1/public/api/v1/archives/imports/{id}/cancel",
		func(w http.ResponseWriter, r *http.Request) error {
			status, _, err := s.owner(r.Context(), r)
			if err != nil {
				return err
			}
			id := r.PathValue("id")
			if _, err = s.Imports.Cancel(
				r.Context(),
				status.ID,
				id,
				r.Header.Get("Idempotency-Key"),
				false,
			); err != nil {
				return err
			}
			out, err := s.ImportQueries.ImportStatus(r.Context(), status, id)
			if err != nil {
				return err
			}
			w.Header().Set("Location", "/api/v1/archives/imports/"+id)
			return servicehttp.JSON(w, 202, out)
		},
	)
	// The child proof is bound to Media and this user's import source.
	for _, action := range []string{"cancel", "renew"} {
		mux.Handle(
			"POST /internal/v1/import-uploads/{id}/"+action,
			identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
				token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
				if !ok {
					return fault.New("authentication_required")
				}
				claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "archive:upload-command")
				if err != nil {
					return err
				}
				var input struct {
					Key string `json:"idempotency_key"`
				}
				if err = decode(w, r, &input); err != nil {
					return err
				}
				if action == "renew" {
					if err = s.Imports.Renew(
						r.Context(),
						claims.Subject,
						r.PathValue("id"),
						input.Key,
					); err != nil {
						return err
					}
					w.WriteHeader(204)
					return nil
				}
				out, err := s.Imports.Cancel(r.Context(), claims.Subject, r.PathValue("id"), input.Key, true)
				if err != nil {
					return err
				}
				return servicehttp.JSON(w, 200, out)
			}), "media"),
		)
	}
}
