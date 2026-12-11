package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type CancellationRepository interface {
	Cancellation(context.Context, string, string) (wire.Action, error)
	BeginCancellation(context.Context, identity.AccountStatus, uploads.Access, string) (wire.Action, error)
}
type CancellationCoordinator interface {
	Once(context.Context, string, string) error
}

func (s Server) cancellationRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/upload-cancellations/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id := r.PathValue("id")
			if !upload.ValidID(id) {
				return fault.New("invalid_request")
			}
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			out, err := s.Cancellations.Cancellation(r.Context(), owner, id)
			if err != nil {
				return err
			}
			if out.ID != id || out.Fence.OwnerID != owner || !out.Valid() {
				return fault.New("dependency_unavailable")
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.Handle(
		"POST /internal/v1/public/api/v1/uploads/{id}/cancel",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			status, proof, err := s.transferAuthorization(r, false)
			if err != nil {
				return err
			}
			if proof.Archive != nil {
				return s.cancelImportUpload(w, r, status, proof)
			}
			action, err := s.Cancellations.BeginCancellation(
				r.Context(),
				status,
				proof,
				r.Header.Get("Idempotency-Key"),
			)
			if err != nil {
				return err
			}
			if err = s.CancelCoordinator.Once(r.Context(), action.ID, action.Fence.OwnerID); err != nil {
				return err
			}
			proof.Mutable = false
			out, err := s.Transfers.ReadUpload(r.Context(), status, proof)
			if err != nil {
				return err
			}
			w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/uploads/"+out.ID, proof.Fence.OwnerID))
			return servicehttp.JSON(w, 202, out)
		}), "web-bff"),
	)
}
