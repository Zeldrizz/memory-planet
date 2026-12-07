package transport

import (
	"context"
	"net/http"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Administration interface {
	AdmitAdmin(context.Context, wire.Command) (wire.Admission, error)
	AdminAdmission(context.Context, string) (wire.Admission, error)
	AdminReceipt(context.Context, wire.Receipt) error
}

func (s *Server) adminRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/admin/commands",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			if !session.User.IsAdmin {
				return fault.New("operation_not_allowed")
			}
			var input wire.Command
			if err := decode(w, r, &input); err != nil {
				return err
			}
			input.ActorID = session.User.ID
			input.SessionID = session.ID
			input.AuthVersion = session.User.AuthVersion
			admitted, err := s.Administration.AdmitAdmin(r.Context(), input)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, admitted)
		}), "web-bff"),
	)
	mux.Handle(
		"GET /internal/v1/admin/commands/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			if _, err := uuid.Parse(r.PathValue("id")); err != nil {
				return fault.New("invalid_request")
			}
			caller, err := identitytls.Identity(r.TLS)
			if err != nil {
				return fault.New("operation_not_allowed")
			}
			actor := ""
			if caller == "web-bff" {
				session, _, err := s.authenticate(r)
				if err != nil {
					return err
				}
				if !session.User.IsAdmin {
					return fault.New("operation_not_allowed")
				}
				actor = session.User.ID
			}
			admission, err := s.Administration.AdminAdmission(r.Context(), r.PathValue("id"))
			if err != nil {
				return err
			}
			if caller == "web-bff" && admission.Command.ActorID != actor {
				return fault.New("resource_not_found")
			}
			if caller == "media" && admission.Command.Action != "quota.override" &&
				admission.Command.Action != "quota.default" {
				return fault.New("resource_not_found")
			}
			return servicehttp.JSON(w, 200, admission)
		}), "web-bff", "media"),
	)
	mux.Handle(
		"PUT /internal/v1/admin/commands/{id}/receipt",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.Receipt
			if err := decode(w, r, &input); err != nil {
				return err
			}
			id, err := uuid.Parse(input.CommandID)
			if err != nil || id == uuid.Nil || input.CommandID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			if err := s.Administration.AdminReceipt(r.Context(), input); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		}), "media"),
	)
}
