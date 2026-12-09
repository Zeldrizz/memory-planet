package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

type MediaMetadata interface {
	ApplyMediaMetadata(
		context.Context,
		memory.Command,
		string,
		int64,
		wire.LogicalStatus,
		memory.Patch,
		securetoken.Keyring,
	) (memory.Mutation, error)
}

func (s *Server) mediaMetadataRoutes() {
	s.route(
		"POST /api/v1/memories/{id}/apply-metadata",
		s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			expected, err := version(r, "memory", id)
			if err != nil {
				return err
			}
			var input struct {
				AssetID  string `json:"asset_id"`
				Location bool   `json:"accept_location"`
				Time     bool   `json:"accept_time"`
			}
			if err = decode(w, r, &input); err != nil {
				return err
			}
			if _, err = resourceID(input.AssetID); err != nil {
				return err
			}
			replay, err := s.replayPublicCommand(w, r, input)
			if err != nil {
				return err
			}
			if replay.Found {
				s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
					return s.memoryResult(w, r, p, replay.Mutation)
				}).ServeHTTP(w, r)
				return nil
			}
			lookup := r.Clone(r.Context())
			lookup.SetPathValue("id", input.AssetID)
			logical, physical, err := s.inspectMedia(w, lookup, false)
			if err != nil {
				return err
			}
			if logical.Fence.MemoryID != id || logical.State != "READY" {
				return fault.New("resource_not_found")
			}
			patch, err := memory.MetadataPatch(physical.Metadata, input.Location, input.Time)
			if err != nil {
				return err
			}
			// Refresh authority and complete repository operations before releasing
			// the buffered HTTP response.
			handler := s.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				cmd, err := command(r, p, input)
				if err != nil {
					return err
				}
				out, err := p.Repository.ApplyMediaMetadata(
					r.Context(),
					cmd,
					id,
					expected,
					logical,
					patch,
					s.Keys.Journal,
				)
				if err != nil {
					return err
				}
				return s.memoryResult(w, r, p, out)
			})
			handler.ServeHTTP(w, r)
			return nil
		}),
	)
}
