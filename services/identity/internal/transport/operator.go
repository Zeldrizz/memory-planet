package transport

import (
	"context"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"net/http"
)

type Operator interface {
	OperatorRole(context.Context, wire.RoleCommand) (wire.RoleResult, error)
}

func (s *Server) operatorRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/operator/admin-role",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.RoleCommand
			if err := decode(w, r, &input); err != nil {
				return err
			}
			result, err := s.Operator.OperatorRole(r.Context(), input)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, result)
		}), "operator"),
	)
}
