package transport

import (
	"net/http"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type AttachmentActions interface {
	ForOwner(string) (attachment.Actions, error)
}

func (s *Server) attachmentActionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/attachment-actions/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			repository, err := s.Actions.ForOwner(owner)
			if err != nil {
				return err
			}
			action, err := repository.AttachmentAction(r.Context(), id)
			if err != nil {
				return err
			}
			if action.ID != id || action.Fence.OwnerID != owner || !action.Valid() {
				return fault.New("dependency_unavailable")
			}
			return servicehttp.JSON(w, 200, action)
		}), "media"),
	)
	mux.Handle(
		"PUT /internal/v1/attachment-actions/{id}/receipt",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var receipt wire.ActionReceipt
			if err := decode(w, r, &receipt); err != nil {
				return err
			}
			if receipt.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			repository, err := s.Actions.ForOwner(owner)
			if err != nil {
				return err
			}
			if err := repository.AcknowledgeAttachmentAction(r.Context(), receipt); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		}), "media"),
	)
}
