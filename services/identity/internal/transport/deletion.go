package transport

import (
	"context"
	"net/http"
	"time"

	"github.com/google/uuid"

	command "memoryplanet/contracts/command"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type Deletions interface {
	DeletionProofFor(context.Context, string, string) (wire.DeleteProof, error)
	DeleteAccount(
		context.Context,
		identity.Session,
		command.Metadata,
		int64,
		int64,
		securetoken.Keyring,
	) (command.Mutation, error)
	PrivacyOperation(context.Context, string, string) (map[string]any, error)
}

func (s *Server) deletionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/account-deletions/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := uuid.Parse(r.PathValue("id"))
			if err != nil || id == uuid.Nil {
				return fault.New("invalid_request")
			}
			owners := r.URL.Query()["owner"]
			if len(owners) != 1 {
				return fault.New("invalid_request")
			}
			owner, err := uuid.Parse(owners[0])
			if err != nil || owner == uuid.Nil || owner.String() != owners[0] {
				return fault.New("invalid_request")
			}
			proof, err := s.Deletions.DeletionProofFor(r.Context(), owner.String(), id.String())
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, proof)
		}), "media", "archives", "memories", "discovery"),
	)

	mux.Handle(
		"POST /internal/v1/me/deletion",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			if err = s.Auth.Limit(
				r.Context(),
				"account-deletion:"+session.User.ID,
				time.Minute,
				5,
			); err != nil {
				return err
			}
			var in struct {
				Command      command.Metadata `json:"command"`
				Version      int64            `json:"version"`
				Password     string           `json:"current_password"`
				Confirmation string           `json:"confirmation"`
			}
			if err = decode(w, r, &in); err != nil {
				return err
			}
			if in.Confirmation != "DELETE_ACCOUNT" {
				return fault.New("invalid_request")
			}
			credential, err := s.Auth.CheckCurrentPassword(r.Context(), session.User.ID, in.Password)
			if err != nil {
				return err
			}
			out, err := s.Deletions.DeleteAccount(
				r.Context(),
				session,
				in.Command,
				in.Version,
				credential.User.AuthVersion,
				s.JournalKeys,
			)
			if err != nil {
				return err
			}
			w.Header().Set("Location", "/api/v1/operations/"+out.OperationID+"?owner=identity")
			return servicehttp.JSON(w, 202, map[string]any{
				"operation_id":          out.OperationID,
				"owner":                 "identity",
				"state":                 "DELETING",
				"privacy_state":         "APPLIED_PENDING_JOURNAL",
				"sessions_revoked":      true,
				"backup_retention_days": 30,
			})
		}), "web-bff"),
	)
	mux.Handle(
		"GET /internal/v1/operations/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			id, err := uuid.Parse(r.PathValue("id"))
			if err != nil || id == uuid.Nil {
				return fault.New("invalid_request")
			}
			out, err := s.Deletions.PrivacyOperation(r.Context(), session.User.ID, id.String())
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)
}
