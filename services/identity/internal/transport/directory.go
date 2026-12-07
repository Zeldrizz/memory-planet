package transport

import (
	"context"
	"github.com/google/uuid"
	audit "memoryplanet/contracts/audit"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"net/http"
	"slices"
	"strings"
)

type Directory interface {
	AccountStatusBatch(context.Context, []string) (wire.StatusBatch, error)
	ProfilesBatch(context.Context, []string) (wire.ProfileBatch, error)
	LookupHandle(context.Context, string) (wire.ProfileCard, error)
	AuditWindow(context.Context, string, audit.Window) (audit.Page, error)
}

func (s *Server) directoryRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/subjects/status:batch",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			ids, err := readIDs(w, r)
			if err != nil {
				return err
			}
			out, err := s.Directory.AccountStatusBatch(r.Context(), ids)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories", "media", "archives", "discovery", "operator"),
	)
	mux.Handle(
		"POST /internal/v1/profiles:batch",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			ids, err := readIDs(w, r)
			if err != nil {
				return err
			}
			out, err := s.Directory.ProfilesBatch(r.Context(), ids)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.Handle(
		"GET /internal/v1/profiles/by-handle/{handle}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			handle := strings.ToLower(strings.TrimSpace(r.PathValue("handle")))
			if !identity.ValidHandle(handle) {
				return fault.New("resource_not_found")
			}
			out, err := s.Directory.LookupHandle(r.Context(), handle)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.Handle(
		"POST /internal/v1/audit:page",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			var window audit.Window
			if err = decode(w, r, &window); err != nil {
				return err
			}
			if window.Cutoff.IsZero() || window.CreatedAt.IsZero() {
				return fault.New("invalid_request")
			}
			if _, err = uuid.Parse(window.ID); err != nil {
				return fault.New("invalid_request")
			}
			out, err := s.Directory.AuditWindow(r.Context(), session.User.ID, window)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)
}

func readIDs(w http.ResponseWriter, r *http.Request) ([]string, error) {
	var input wire.IDsRequest
	if err := decode(w, r, &input); err != nil {
		return nil, err
	}
	if len(input.IDs) == 0 || len(input.IDs) > 200 {
		return nil, fault.New("invalid_request")
	}
	for _, value := range input.IDs {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return nil, fault.New("invalid_request")
		}
	}
	slices.Sort(input.IDs)
	return slices.Compact(input.IDs), nil
}
