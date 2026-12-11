package transport

import (
	"context"
	"net/http"
	"strings"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type UploadCommands interface {
	AuthorizeUpload(context.Context, string, string, bool) (wire.Access, error)
	StartUpload(context.Context, memory.Command, string, wire.Input, int64) (memory.Mutation, error)
}
type UploadPreparer interface {
	ProveUploadPreparation(context.Context, string, identity.AccountStatus) (wire.Preparation, error)
}
type UploadCoordinator interface {
	Once(context.Context, string) error
	Result(context.Context, string, string) (wire.Preparation, error)
}
type UploadCoordinatorFactory func(string) (UploadCoordinator, error)

type UploadReader interface {
	Upload(context.Context, string, string) (wire.Public, error)
}

func (s *Server) uploadRoutes(internal *http.ServeMux) {
	internal.Handle(
		"POST /internal/v1/uploads/{id}/access",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			var input struct {
				Write bool `json:"write"`
			}
			if err = decode(w, r, &input); err != nil {
				return err
			}
			return s.delegatedAttachment(
				w,
				r,
				"memory:upload-command",
				"",
				func(repo Repository, actor string) (any, error) {
					return repo.AuthorizeUpload(r.Context(), actor, id, input.Write)
				},
			)
		}), "media"),
	)
	internal.Handle(
		"GET /internal/v1/upload-sagas/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			// Internal callers have no default actor: owner_id is mandatory.
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			status, err := s.ownerStatus(r.Context(), owner)
			if err != nil {
				return err
			}
			proof, err := s.UploadProofs.ProveUploadPreparation(r.Context(), id, status)
			if err != nil {
				return err
			}
			if proof.Fence.OwnerID != owner || proof.Fence.UploadID != id {
				return fault.New("dependency_unavailable")
			}
			return servicehttp.JSON(w, 200, proof)
		}), "media"),
	)
	s.route(
		"POST /api/v1/memories/{id}/uploads",
		s.handle(func(w http.ResponseWriter, r *http.Request) error {
			const prefix = "Bearer "
			header := r.Header.Get("Authorization")
			if !strings.HasPrefix(header, prefix) {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(
				r.Context(),
				strings.TrimPrefix(header, prefix),
				r.TLS,
				"memory:user-command",
			)
			if err != nil {
				return err
			}
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			var input wire.Input
			if err = decode(w, r, &input); err != nil {
				return err
			}
			principal := Principal{Actor: claims.Subject}
			cmd, err := command(r, principal, input)
			if err != nil {
				return err
			}
			scope, err := s.requestScope(w, r, principal.Actor, nil)
			if err != nil {
				return err
			}
			var result memory.Mutation
			err = s.Within(r.Context(), scope, func(repo Repository) error {
				var mutationErr error
				result, mutationErr = repo.StartUpload(r.Context(), cmd, id, input, s.MaxFileBytes)
				return mutationErr
			})
			if err != nil {
				return err
			}
			// Remote calls begin only after the invisible slot and workflow commit.
			coordinator, err := s.UploadCoordinator(scope.Owner)
			if err != nil {
				return err
			}
			if err = coordinator.Once(r.Context(), result.ID); err != nil {
				return err
			}
			scope, err = s.requestScope(w, r, principal.Actor, nil)
			if err != nil {
				return err
			}
			var access wire.Access
			err = s.Within(r.Context(), scope, func(repo Repository) error {
				var e error
				access, e = repo.AuthorizeUpload(r.Context(), principal.Actor, result.ID, true)
				return e
			})
			if err != nil {
				return err
			}
			preparation, err := coordinator.Result(r.Context(), result.ID, access.Fence.OwnerID)
			if err != nil {
				return err
			}
			public, err := s.UploadReader.Upload(r.Context(), result.ID, access.Fence.OwnerID)
			if err != nil {
				return err
			}
			if public.ID != result.ID || public.AssetID != preparation.Fence.AssetID ||
				public.MemoryID != preparation.Fence.MemoryID {
				return fault.New("dependency_unavailable")
			}
			w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/uploads/"+public.ID, access.Fence.OwnerID))
			return writeJSON(w, result.Status, public)
		}),
	)
}
