package transport

import (
	"context"
	"github.com/google/uuid"
	command "memoryplanet/contracts/command"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"net/http"
	"time"
)

type Profiles interface {
	Profile(context.Context, string) (identity.User, error)
	UpdateProfile(
		context.Context,
		identity.Session,
		command.Metadata,
		int64,
		identity.User,
	) (command.Mutation, error)
}

func (s *Server) profileRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request, identity.Session) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			return fn(w, r, session)
		}), "web-bff"))
	}
	route(
		"GET /internal/v1/me",
		func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
			return servicehttp.JSON(w, 200, session.User)
		},
	)
	route(
		"PATCH /internal/v1/me",
		func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
			var in struct {
				Command command.Metadata       `json:"command"`
				Version int64                  `json:"version"`
				Change  identity.ProfileChange `json:"change"`
			}
			if err := decode(w, r, &in); err != nil {
				return err
			}
			value, err := in.Change.Apply(session.User)
			if err != nil {
				return err
			}
			if _, err = s.Profiles.UpdateProfile(
				r.Context(),
				session,
				in.Command,
				in.Version,
				value,
			); err != nil {
				return err
			}
			user, err := s.Profiles.Profile(r.Context(), session.User.ID)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, user)
		},
	)
	route(
		"GET /internal/v1/me/sessions",
		func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
			items, err := s.Auth.Sessions(r.Context(), session.User.ID, session.ID)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, map[string]any{"items": items})
		},
	)
	route(
		"DELETE /internal/v1/me/sessions/{id}",
		func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
			id, err := uuid.Parse(r.PathValue("id"))
			if err != nil || id == uuid.Nil {
				return fault.New("invalid_request")
			}
			if err = s.Auth.Logout(r.Context(), session.User.ID, id.String()); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		},
	)
	route(
		"POST /internal/v1/auth/logout-all",
		func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
			var in struct {
				Password string `json:"current_password"`
			}
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if err := s.Auth.LogoutAll(r.Context(), session.User.ID, in.Password); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		},
	)
	route(
		"PUT /internal/v1/me/password",
		func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
			if err := s.Auth.Limit(
				r.Context(),
				"password:user:"+session.User.ID,
				time.Minute,
				5,
			); err != nil {
				return err
			}
			var in struct {
				Current string `json:"current_password"`
				Next    string `json:"new_password"`
			}
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if err := s.Auth.ChangePassword(r.Context(), session.User.ID, in.Current, in.Next); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		},
	)
}
