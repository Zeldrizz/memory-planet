package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type EconomyCommands interface {
	AdmitEconomyCommand(context.Context, memory.Command, string, int64, string, bool) (memory.Mutation, error)
}
type EconomyRecords interface {
	ApproveEconomy(context.Context, wire.Application, identity.AccountStatus) (wire.Approval, error)
	EconomyCommand(context.Context, string) (wire.Admission, error)
	EconomyCommandReceipt(context.Context, string, string) (wire.Receipt, error)
}
type EconomyCoordinator interface {
	Once(context.Context, string) error
}

func (s *Server) economyRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/economy-applications/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			var application wire.Application
			if err = s.MediaRPC.Call(
				r.Context(),
				"GET",
				"/internal/v1/economy-applications/"+id,
				"",
				nil,
				&application,
			); err != nil {
				return err
			}
			if application.Admission.ID != id {
				return fault.New("state_conflict")
			}
			status, err := s.Owners.Status(r.Context(), application.Admission.Fence.OwnerID)
			if err != nil {
				return err
			}
			out, err := s.EconomyRecords.ApproveEconomy(r.Context(), application, status)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "media"),
	)

	mux.Handle(
		"GET /internal/v1/economy-commands/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			out, err := s.EconomyRecords.EconomyCommand(r.Context(), id)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "media"),
	)
	for _, method := range []string{"POST", "DELETE"} {
		s.route(method+" /api/v1/media/{id}/economy", s.handle(s.changeEconomy))
	}
}
func (s *Server) changeEconomy(w http.ResponseWriter, r *http.Request) error {
	id, err := resourceID(r.PathValue("id"))
	if err != nil {
		return err
	}
	expected, err := version(r, "media", id)
	if err != nil {
		return err
	}
	var input struct {
		VariantID string `json:"variant_id"`
		Confirm   bool   `json:"accept_original_deletion"`
	}
	cancel := r.Method == "DELETE"
	if !cancel {
		if err = decode(w, r, &input); err != nil {
			return err
		}
		if _, err = resourceID(input.VariantID); err != nil {
			return err
		}
		if !input.Confirm {
			return fault.New("invalid_request")
		}
	}
	logical, _, err := s.inspectMedia(w, r, false)
	if err != nil {
		return err
	}
	actor := logical.Fence.OwnerID
	cmd, err := command(r, Principal{Actor: actor}, input)
	if err != nil {
		return err
	}
	snapshot, err := s.Access.Prepare(r.Context(), actor, nil)
	if err != nil {
		return err
	}
	var mutation memory.Mutation
	err = s.Within(r.Context(), snapshot, func(repo Repository) error {
		var err error
		mutation, err = repo.AdmitEconomyCommand(r.Context(), cmd, id, expected, input.VariantID, cancel)
		return err
	})
	if err != nil {
		return err
	}
	if err = s.EconomyCoordinator.Once(r.Context(), mutation.ID); err != nil {
		return err
	}
	receipt, err := s.EconomyRecords.EconomyCommandReceipt(r.Context(), actor, mutation.ID)
	if err != nil {
		return err
	}
	if receipt.ErrorCode != "" {
		return fault.New(receipt.ErrorCode)
	}
	preview, err := s.economyPreview(w, r)
	if err != nil {
		return err
	}
	status := http.StatusAccepted
	if cancel {
		status = http.StatusOK
	}
	return writeJSON(w, status, preview)
}
