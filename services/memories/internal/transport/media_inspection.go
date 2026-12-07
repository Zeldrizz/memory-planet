package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/attachments"
	economy "memoryplanet/contracts/economy"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

type DelegationExchange interface {
	Exchange(context.Context, string, string, string) (string, error)
}
type OwnerInspection interface {
	InspectAttachment(context.Context, string, string) (wire.LogicalStatus, error)
}

func (s *Server) mediaInspectionRoutes() {
	s.route("GET /api/v1/media/{id}/economy", s.handle(func(w http.ResponseWriter, r *http.Request) error {
		preview, err := s.economyPreview(w, r)
		if err != nil {
			return err
		}
		return writeJSON(w, 200, preview)
	}))
	s.route("GET /api/v1/media/{id}/processing", s.handle(func(w http.ResponseWriter, r *http.Request) error {
		logical, physical, err := s.inspectMedia(w, r, false)
		if err != nil {
			return err
		}
		return writeJSON(w, 200, processingStatus(logical, physical))
	}))
	s.route(
		"GET /api/v1/media/{id}/metadata-proposals",
		s.handle(func(w http.ResponseWriter, r *http.Request) error {
			_, physical, err := s.inspectMedia(w, r, false)
			if err != nil {
				return err
			}
			return writeJSON(w, 200, physical.Metadata)
		}),
	)
	s.route("PATCH /api/v1/media/{id}", s.handle(func(w http.ResponseWriter, r *http.Request) error {
		logical, physical, err := s.inspectMedia(w, r, true)
		if err != nil {
			return err
		}
		return writeJSON(w, 200, processingStatus(logical, physical))
	}))
}
func processingStatus(logical wire.LogicalStatus, physical wire.Inspection) wire.ProcessingStatus {
	return wire.ProcessingStatus{
		AssetID:           logical.Fence.AssetID,
		Phase:             logical.State,
		Version:           logical.Version,
		Attempt:           physical.Attempt,
		UpdatedAt:         logical.UpdatedAt,
		Retryable:         logical.State == "FAILED" && physical.OriginalAvailable,
		ErrorCode:         logical.FailureCode,
		OriginalAvailable: physical.OriginalAvailable,
	}
}

// Authorize/snapshot and mutation commit before the physical RPC. Retrying a
// PATCH after a lost response reuses its local command receipt, not a new edit.
func (s *Server) inspectMedia(
	w http.ResponseWriter,
	r *http.Request,
	patch bool,
) (wire.LogicalStatus, wire.Inspection, error) {
	var logical wire.LogicalStatus
	var physical wire.Inspection
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return logical, physical, fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "memory:user-command")
	if err != nil {
		return logical, physical, err
	}
	id, err := resourceID(r.PathValue("id"))
	if err != nil {
		return logical, physical, err
	}
	var input struct {
		Caption *string `json:"caption"`
		Name    *string `json:"display_name"`
	}
	var cmd memory.Command
	var expected int64
	if patch {
		if expected, err = version(r, "media", id); err != nil {
			return logical, physical, err
		}
		if err = decode(w, r, &input); err != nil {
			return logical, physical, err
		}
		cmd, err = command(r, Principal{Actor: claims.Subject}, input)
		if err != nil {
			return logical, physical, err
		}
	}
	snapshot, err := s.Access.Prepare(r.Context(), claims.Subject, nil)
	if err != nil {
		return logical, physical, err
	}
	err = s.Within(r.Context(), snapshot, func(repo Repository) error {
		if patch {
			if _, err := repo.UpdateMedia(
				r.Context(),
				cmd,
				id,
				expected,
				input.Caption,
				input.Name,
			); err != nil {
				return err
			}
		}
		var err error
		logical, err = repo.InspectAttachment(r.Context(), claims.Subject, id)
		return err
	})
	if err != nil {
		return logical, physical, err
	}
	child, err := s.Delegations.Exchange(r.Context(), token, "media", "media:owner-inspection")
	if err != nil {
		return logical, physical, err
	}
	err = s.MediaRPC.Call(
		r.Context(),
		"POST",
		"/internal/v1/asset-inspections/"+id,
		"Bearer "+child,
		logical.Fence,
		&physical,
	)
	return logical, physical, err
}

func (s *Server) economyPreview(w http.ResponseWriter, r *http.Request) (economy.Preview, error) {
	var preview economy.Preview
	logical, _, err := s.inspectMedia(w, r, false)
	if err != nil {
		return preview, err
	}
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	child, err := s.Delegations.Exchange(r.Context(), token, "media", "media:owner-inspection")
	if err != nil {
		return preview, err
	}
	err = s.MediaRPC.Call(
		r.Context(),
		"POST",
		"/internal/v1/economy-previews/"+logical.Fence.AssetID,
		"Bearer "+child,
		economy.Query{Logical: logical},
		&preview,
	)
	return preview, err
}
