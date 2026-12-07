package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type AttachmentActions interface {
	AttachmentAction(context.Context, string) (wire.Action, error)
	AcknowledgeAttachmentAction(context.Context, wire.ActionReceipt) error
}

func (s *Server) attachmentActionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/attachment-actions/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			action, err := s.Actions.AttachmentAction(r.Context(), id)
			if err != nil {
				return err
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
			if err := s.Actions.AcknowledgeAttachmentAction(r.Context(), receipt); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		}), "media"),
	)
}
