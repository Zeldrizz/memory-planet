package transport

import (
	"context"
	"net/http"
	"strconv"

	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Projection interface {
	Candidates(context.Context, wire.CandidateQuery) (wire.Candidates, error)
}
type Deleter interface {
	Apply(context.Context, identity.DeleteCommand) (identity.DeleteReceipt, error)
}

func (s Server) projectionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/candidates",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var q wire.CandidateQuery
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if !q.Valid() || q.RecoveryEpoch != s.Config.Epoch {
				return fault.New("invalid_request")
			}
			out, err := s.Projection.Candidates(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.Handle(
		"PUT /internal/v1/accounts/{id}/deletion-fences/{generation}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var c identity.DeleteCommand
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
