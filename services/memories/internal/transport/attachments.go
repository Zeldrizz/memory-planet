package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type AttachmentCommands interface {
	ReserveAttachment(context.Context, wire.Reservation) (wire.Receipt, error)
	BindAttachment(context.Context, wire.Fence) (wire.Receipt, error)
	AuthorizeMedia(context.Context, string, string, string) (wire.Permission, error)
}
type PhysicalResults interface {
	ApplyAttachment(context.Context, wire.Result, identity.AccountStatus) (wire.Receipt, error)
}
type OwnerAuthority interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}

func (s *Server) attachmentRoutes(mux *http.ServeMux) {
	// Upload reservation is issued by the Memories saga itself. Media can only
	// confirm a prepared binding and request scoped access; it cannot invent slots.
	mux.Handle(
		"PUT /internal/v1/attachments/{id}/binding",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.Fence
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if input.AssetID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			return s.delegatedAttachment(
				w,
				r,
				"memory:upload-command",
				"",
				func(repo Repository, actor string) (any, error) {
					if actor != input.OwnerID {
						return nil, fault.New("operation_not_allowed")
					}
					return repo.BindAttachment(r.Context(), input)
				},
			)
		}), "media"),
	)
	mux.Handle(
		"POST /internal/v1/access/media:authorize",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input struct {
				AssetID   string `json:"asset_id"`
				VariantID string `json:"variant_id"`
			}
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if _, err := resourceID(input.AssetID); err != nil {
				return err
			}
			if input.VariantID != "" {
				if _, err := resourceID(input.VariantID); err != nil {
					return err
				}
			}
			return s.delegatedAttachment(
				w,
				r,
				"memory:media-access",
				input.AssetID,
				func(repo Repository, actor string) (any, error) {
					return repo.AuthorizeMedia(r.Context(), actor, input.AssetID, input.VariantID)
				},
			)
		}), "media"),
	)
	mux.Handle(
		"POST /internal/v1/attachments/{action}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.Result
			if err := decode(w, r, &input); err != nil {
				return err
			}
			id, activate := strings.CutSuffix(r.PathValue("action"), ":activate")
			if !activate {
				return fault.New("resource_not_found")
			}
			if input.Fence.AssetID != id {
				return fault.New("invalid_request")
			}
			current, err := s.ownerStatus(r.Context(), input.Fence.OwnerID)
			if err != nil {
				return err
			}
			receipt, err := s.Physical.ApplyAttachment(r.Context(), input, current)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, receipt)
		}), "media"),
	)
}

func (s *Server) delegatedAttachment(
	w http.ResponseWriter,
	r *http.Request,
	permission string,
	legacyAssetID string,
	fn func(Repository, string) (any, error),
) error {
	const prefix = "Bearer "
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, prefix) {
		return fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(r.Context(), strings.TrimPrefix(header, prefix), r.TLS, permission)
	if err != nil {
		return err
	}
	owner, err := requestOwner(r, claims.Subject)
	if err != nil {
		return err
	}
	if legacyAssetID != "" {
		owner, err = s.legacyOwner(r, "asset", legacyAssetID, owner)
		if err != nil {
			return err
		}
	}
	scope, err := s.prepareScope(w, r, claims.Subject, owner, nil)
	if err != nil {
		return err
	}
	var out any
	err = s.Within(r.Context(), scope, func(repo Repository) error {
		var callErr error
		out, callErr = fn(repo, claims.Subject)
		return callErr
	})
	if err != nil {
		return err
	}
	return servicehttp.JSON(w, 200, out)
}
