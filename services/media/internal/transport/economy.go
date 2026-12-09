package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type EconomyCommands interface {
	Apply(context.Context, string, string) (wire.Receipt, error)
}
type EconomyQueries interface {
	EconomyCommandReceipt(context.Context, string, string) (wire.Receipt, error)
	EconomyApplication(context.Context, string, string) (wire.Application, error)
	EconomyPreview(context.Context, identity.AccountStatus, wire.Query) (wire.Preview, error)
}

func (s Server) economyRoutes(mux *http.ServeMux) {
	mux.Handle("GET /internal/v1/economy-command-receipts/{id}", identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
		if !upload.ValidID(r.PathValue("id")) {
			return fault.New("invalid_request")
		}
		owner, err := requestOwner(r, "")
		if err != nil {
			return err
		}
		receipt, err := s.EconomyQueries.EconomyCommandReceipt(r.Context(), owner, r.PathValue("id"))
		if err != nil {
			return err
		}
		if receipt.ID != r.PathValue("id") {
			return fault.New("dependency_unavailable")
		}
		return servicehttp.JSON(w, 200, receipt)
	}), "memories"))

	mux.Handle(
		"GET /internal/v1/economy-applications/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			if !upload.ValidID(r.PathValue("id")) {
				return fault.New("invalid_request")
			}
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			out, err := s.EconomyQueries.EconomyApplication(r.Context(), owner, r.PathValue("id"))
			if err != nil {
				return err
			}
			if out.Admission.ID != r.PathValue("id") || out.Admission.Fence.OwnerID != owner {
				return fault.New("dependency_unavailable")
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)

	mux.Handle(
		"PUT /internal/v1/economy-commands/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			receipt, err := s.EconomyCommands.Apply(r.Context(), r.PathValue("id"), owner)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, receipt)
		}), "memories"),
	)

	mux.Handle(
		"POST /internal/v1/economy-previews/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:owner-inspection")
			if err != nil {
				return err
			}
			var query wire.Query
			if err = decode(w, r, &query); err != nil {
				return err
			}
			if query.Logical.Fence.AssetID != r.PathValue("id") ||
				query.Logical.Fence.OwnerID != claims.Subject {
				return fault.New("resource_not_found")
			}
			status, err := s.Authority.Status(r.Context(), claims.Subject)
			if err != nil {
				return err
			}
			out, err := s.EconomyQueries.EconomyPreview(r.Context(), status, query)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
}
