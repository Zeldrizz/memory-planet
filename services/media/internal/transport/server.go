// Package transport exposes only mutually authenticated service endpoints.
package transport

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	attachment "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Provisioner interface {
	Apply(context.Context, identity.ProvisionCommand) error
}
type Uploads interface {
	Prepare(context.Context, wire.Preparation) (wire.Prepared, error)
	Public(context.Context, string, string) (wire.Public, error)
}
type Actions interface {
	Apply(context.Context, attachment.Action) (attachment.ActionReceipt, error)
}
type Server struct {
	ReadyAssets        ReadyAssets
	Audit              AuditQueries
	ImportFiles        ImportFiles
	ImportBudgets      ImportBudgets
	ImportCancellation ImportCancellation
	ImportSources      ImportSources
	ImportRoutes       ImportRoutes
	ArchiveOutputs     ArchiveOutputs
	Archives           ArchiveStorage
	StorageUsage       StorageUsage
	EconomyCommands    EconomyCommands
	EconomyQueries     EconomyQueries
	Deleter            Deleter
	Inspector          AssetInspector
	Cancellations      CancellationRepository
	CancelCoordinator  CancellationCoordinator
	QuotaCommands      QuotaCommands
	QuotaQueries       QuotaQueries
	Contents           Contents
	ContentAccess      ContentAccess
	Streams            chan struct{}
	Authority          Authority
	TransferAccess     TransferAccess
	Transfers          Transfers
	Blobs              blob.Store
	Actions            Actions
	Uploads            Uploads
	Provisioner        Provisioner
	Ready              func(context.Context) error
	Logger             *slog.Logger
}

func (s Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.readyAssetRoutes(mux)
	s.auditRoutes(mux)
	s.archiveRoutes(mux)
	s.importSourceRoutes(mux)
	s.importBudgetRoutes(mux)
	s.importFileRoutes(mux)
	s.archiveOutputRoutes(mux)
	s.storageRoutes(mux)
	s.economyRoutes(mux)
	s.deletionRoutes(mux)
	s.transferRoutes(mux)
	s.cancellationRoutes(mux)
	s.inspectionRoutes(mux)
	s.contentRoutes(mux)
	s.quotaRoutes(mux)
	mux.Handle(
		"PUT /internal/v1/attachment-actions/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in attachment.Action
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Actions.Apply(r.Context(), in)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.Handle(
		"PUT /internal/v1/accounts/{id}/provision",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in identity.ProvisionCommand
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.OwnerID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			if err := s.Provisioner.Apply(r.Context(), in); err != nil {
				return err
			}
			w.WriteHeader(http.StatusNoContent)
			return nil
		}), "identity"),
	)
	mux.Handle(
		"PUT /internal/v1/uploads/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in wire.Preparation
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.Fence.UploadID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Uploads.Prepare(r.Context(), in)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.Handle(
		"POST /internal/v1/prepared-uploads/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in struct {
				OwnerID string `json:"owner_id"`
			}
			if err := decode(w, r, &in); err != nil {
				return err
			}
			out, err := s.Uploads.Public(r.Context(), r.PathValue("id"), in.OwnerID)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	mux.Handle("GET /health/ready", s.handle(func(w http.ResponseWriter, r *http.Request) error {
		if err := s.Ready(r.Context()); err != nil {
			return fault.Wrap("dependency_unavailable", err)
		}
		w.WriteHeader(204)
		return nil
	}))
	return mux
}
func (s Server) handle(fn func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(
			correlation.With(r.Context(), r.Header.Get("X-Request-ID")),
			10*time.Second,
		)
		defer cancel()
		w.Header().Set("X-Request-ID", correlation.From(ctx))
		w.Header().Set("Cache-Control", "no-store")
		if err := fn(w, r.WithContext(ctx)); err != nil {
			s.problem(w, err)
		}
	})
}
