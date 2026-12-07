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

func (s Server) deletionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/accounts/{id}/deletion-fences/{generation}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var c wire.DeleteCommand
			if err := decode(w, r, &c); err != nil {
				return err
			}
			if c.OwnerID != r.PathValue("id") ||
				strconv.FormatInt(c.Generation, 10) != r.PathValue("generation") {
				return fault.New("invalid_request")
			}
			out, err := s.Deleter.Apply(r.Context(), c)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "identity"),
	)
}
