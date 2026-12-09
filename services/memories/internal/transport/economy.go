package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/economy"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type EconomyCommands interface {
	AdmitEconomyCommand(context.Context, memory.Command, string, int64, string, bool) (memory.Mutation, error)
}
type EconomyRecords interface {
	ApproveEconomy(context.Context, wire.Application) (wire.Approval, error)
	ForOwner(string) (economy.Repository, error)
}
type EconomyCoordinator interface {
	Once(context.Context, string) error
}

type EconomyCoordinatorFactory func(string) (EconomyCoordinator, error)

func (s *Server) economyRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/economy-applications/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			var application wire.Application
			if err = s.MediaRPC.Call(
				r.Context(),
				"GET",
				"/internal/v1/economy-applications/"+id+"?owner_id="+owner,
				"",
				nil,
				&application,
			); err != nil {
				return err
			}
			if application.Admission.ID != id || application.Admission.Fence.OwnerID != owner {
				return fault.New("state_conflict")
			}
			out, err := s.EconomyRecords.ApproveEconomy(r.Context(), application)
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
			owner, err := requestOwner(r, "")
			if err != nil {
				return err
			}
			repository, err := s.EconomyRecords.ForOwner(owner)
			if err != nil {
				return err
			}
			out, err := repository.EconomyCommand(r.Context(), id)
			if err != nil {
				return err
			}
			if out.ID != id || out.Fence.OwnerID != owner {
				return fault.New("dependency_unavailable")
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
	replay, err := s.replayPublicCommand(w, r, input)
	if err != nil {
		return err
	}
	mutation, scope := replay.Mutation, replay.Scope
	if !replay.Found {
		logical, _, err := s.inspectMedia(w, r, false)
		if err != nil {
			return err
		}
		actor := scope.Snapshot.Actor
		if logical.Fence.OwnerID != actor {
			return fault.New("operation_not_allowed")
		}
		cmd, err := command(r, Principal{Actor: actor}, input)
		if err != nil {
			return err
		}
		// Inspection may wait for a peer; refresh authority before admitting a
		// new effect. A replay already carries the originally accepted payload.
		scope, err = s.requestScope(w, r, actor, nil)
		if err != nil {
			return err
		}
		err = s.Within(r.Context(), scope, func(repo Repository) error {
			var err error
			mutation, err = repo.AdmitEconomyCommand(r.Context(), cmd, id, expected, input.VariantID, cancel)
			return err
		})
		if err != nil {
			return err
		}
	}
	coordinator, err := s.EconomyCoordinator(scope.Owner)
	if err != nil {
		return err
	}
	if err = coordinator.Once(r.Context(), mutation.ID); err != nil {
		return err
	}
	repository, err := s.EconomyRecords.ForOwner(scope.Owner)
	if err != nil {
		return err
	}
	receipt, err := repository.EconomyCommandReceipt(r.Context(), scope.Owner, mutation.ID)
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
