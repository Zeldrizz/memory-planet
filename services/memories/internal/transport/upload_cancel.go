package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type CancelledUploads interface {
	CloseCancelledUpload(context.Context, wire.Action, securetoken.Keyring) (wire.Action, error)
}

func (s *Server) cancellationRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/upload-cancellations/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			var action, proof wire.Action
			if err = decode(w, r, &action); err != nil {
				return err
			}
			if action.ID != id {
				return fault.New("invalid_request")
			}
			if err = s.MediaRPC.Call(
				r.Context(),
				"GET",
				"/internal/v1/upload-cancellations/"+id,
				"",
				nil,
				&proof,
			); err != nil {
				return err
			}
			if action != proof {
				return fault.New("state_conflict")
			}
			out, err := s.CancelledUploads.CloseCancelledUpload(r.Context(), action, s.Keys.Journal)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "media"),
	)
}
