package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ImportBudgets interface {
	Resume(context.Context, wire.Workflow) error
	Reserve(context.Context, wire.ImportBudgetRequest) (wire.ImportBudgetReceipt, error)
}

func (s Server) importBudgetRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/archive-storage/{id}/resume",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.Workflow
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if input.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			if err := s.ImportBudgets.Resume(r.Context(), input); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		}), "archives"),
	)

	mux.Handle(
		"PUT /internal/v1/archive-storage/{id}/items/{item_key}/reservation",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.ImportBudgetRequest
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if input.ID != r.PathValue("id") || input.ItemKey != r.PathValue("item_key") {
				return fault.New("invalid_request")
			}
			out, err := s.ImportBudgets.Reserve(r.Context(), input)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
}
