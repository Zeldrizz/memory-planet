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
	AdminAdmissionFor(context.Context, string, string) (wire.Admission, error)
	AdminReceiptFor(context.Context, string, wire.Receipt) error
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
			if id, err := uuid.Parse(r.PathValue("id")); err != nil || id == uuid.Nil || id.String() != r.PathValue("id") {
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
			} else {
				actor, err = adminActor(r)
				if err != nil {
					return err
				}
			}
			admission, err := s.Administration.AdminAdmissionFor(r.Context(), actor, r.PathValue("id"))
			if err != nil {
				return err
			}
			if admission.Command.ActorID != actor {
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
			actor, err := adminActor(r)
			if err != nil {
				return err
			}
			var input wire.Receipt
			if err := decode(w, r, &input); err != nil {
				return err
			}
			id, err := uuid.Parse(input.CommandID)
			if err != nil || id == uuid.Nil || id.String() != input.CommandID ||
				input.CommandID != r.PathValue("id") || len(input.BindingHash) != 32 {
				return fault.New("invalid_request")
			}
			if err := s.Administration.AdminReceiptFor(r.Context(), actor, input); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		}), "media"),
	)
}

// A trusted workload must supply exactly one canonical author. This hint never
// grants authority: the repository checks it against the immutable admission.
func adminActor(r *http.Request) (string, error) {
	values := r.URL.Query()["actor"]
	if len(values) != 1 {
		return "", fault.New("invalid_request")
	}
	id, err := uuid.Parse(values[0])
	if err != nil || id == uuid.Nil || id.String() != values[0] {
		return "", fault.New("invalid_request")
	}
	return id.String(), nil
}
