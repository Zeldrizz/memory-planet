package transport

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"strings"

	"memoryplanet/archives/internal/importer"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ImportCommands interface {
	Renew(context.Context, string, string, string) error
	Apply(context.Context, string, string, string) (json.RawMessage, error)
	Cancel(context.Context, string, string, string, bool) (wire.Workflow, error)
	Create(
		context.Context,
		workflow.Command,
		uploads.Input,
		func(context.Context, workflow.Reference) (bool, error),
	) (importer.Created, error)
}
type ImportQueries interface {
	ImportList(context.Context, identity.AccountStatus) ([]json.RawMessage, error)
	ImportItems(context.Context, identity.AccountStatus, string, int64) (map[string]any, error)
	ImportStatus(context.Context, identity.AccountStatus, string) (json.RawMessage, error)
}

func (s Server) importRoutes(mux *http.ServeMux) {
	s.importCommandRoutes(mux)
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(fn), "web-bff"))
	}
	route(
		"POST /internal/v1/public/api/v1/archives/imports",
		func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "archive:user-command")
			if err != nil {
				return err
			}
			var input uploads.Input
			if err = decode(w, r, &input); err != nil {
				return err
			}
			if err = workflow.ValidateImportInput(&input); err != nil {
				return err
			}
			key := r.Header.Get("Idempotency-Key")
			if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
				return fault.New("precondition_required")
			}
			raw, _ := json.Marshal(input)
			hash := sha256.Sum256(raw)
			out, err := s.Imports.Create(
				r.Context(),
				workflow.Command{OwnerID: claims.Subject, Key: key, Hash: hash[:]},
				input,
				s.Step,
			)
			if err != nil {
				return err
			}
			w.Header().Set("Location", "/api/v1/archives/imports/"+out.Upload.ImportID)
			return servicehttp.JSON(w, 201, out)
		},
	)
	route(
		"GET /internal/v1/public/api/v1/archives/imports/{id}",
		func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "archive:user-command")
			if err != nil {
				return err
			}
			id := r.PathValue("id")
			if !workflow.ValidID(id) {
				return fault.New("invalid_request")
			}
			status, err := s.Authority.Status(r.Context(), claims.Subject)
			if err != nil {
				return err
			}
			out, err := s.ImportQueries.ImportStatus(r.Context(), status, id)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		},
	)
}
