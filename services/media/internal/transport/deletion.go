package transport

import (
	"context"
	"net/http"
	"strconv"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Deleter interface {
	Apply(context.Context, wire.DeleteCommand) (wire.DeleteReceipt, error)
}

func (s *Server) deletionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/accounts/{id}/deletion-fences/{generation}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.DeleteCommand
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if input.OwnerID != r.PathValue("id") ||
				strconv.FormatInt(input.Generation, 10) != r.PathValue("generation") {
				return fault.New("invalid_request")
			}
			receipt, err := s.Deleter.Apply(r.Context(), input)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, receipt)
		}), "identity"),
	)
}
