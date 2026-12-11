package app

import (
	"context"
	"log/slog"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/deletion"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/exports"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/observability"
	"memoryplanet/memories/internal/provisioning"
	"memoryplanet/memories/internal/transport"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/telemetry"
)

type uploadProof struct{ repository *Repositories }

func (p uploadProof) ProveUploadPreparation(ctx context.Context, id string, status identity.AccountStatus) (wire.Preparation, error) {
	// The transport has fetched this exact owner. The adapter independently
	// refreshes it before selecting its SQL root; caller facts cannot grant access.
	return p.repository.Uploads.ProveUploadPreparation(ctx, status.ID, id)
}

func (r *Repositories) Server(cfg config.Config, clients *Clients, logger *slog.Logger) transport.Server {
	authority := access.Service{Directory: clients.Identity, Relations: r.Reads}
	archiveAuthority := exports.HTTPAuthority{RPC: clients.Archives}
	var legacy transport.ResourceOwnerLookup
	if cfg.LegacyReferenceLookup {
		legacy = r.ResourceOwners
	}
	return transport.Server{
		LegacyOwners: legacy,
		Creations:    observability.NewCreations(telemetry.Default().Registry),
		Audit:        r.Owners,
		Imports:      imports.Service{Files: r.Archives, Repository: r.Archives, Identity: clients.Identity, Authority: archiveAuthority, Epoch: cfg.Epoch},
		Exports:      exports.Service{Repository: r.Archives, Identity: clients.Identity, Authority: archiveAuthority, Epoch: cfg.Epoch},
		Map: mapread.Service{Access: authority, Index: mapread.HTTPIndex{RPC: clients.Discovery}, Keys: cfg.Keys.Cursor,
			Within: func(ctx context.Context, snapshot access.Snapshot, owners []string, fn func(mapread.Repository) error) error {
				port, err := r.Reads.MapRequest(snapshot, owners)
				if err != nil {
					return err
				}
				return fn(port)
			}},
		Projection: r.Projections, StorageLifecycle: r.Owners,
		EconomyRecords: r.Economy,
		EconomyCoordinator: func(owner string) (transport.EconomyCoordinator, error) {
			port, err := r.Economy.ForOwner(owner)
			if err != nil {
				return nil, err
			}
			return economy.Coordinator{Repository: port, Media: clients.Media.RPC}, nil
		},
		Delegations: clients.Identity, CancelledUploads: r.Actions, MediaRPC: clients.Media.RPC, MaxFileBytes: cfg.MaxFileBytes,
		UploadProofs: uploadProof{repository: r}, UploadReader: clients.Media,
		UploadCoordinator: func(owner string) (transport.UploadCoordinator, error) {
			port, err := r.Uploads.ForOwner(owner)
			if err != nil {
				return nil, err
			}
			return uploads.Coordinator{Repository: port, Media: clients.Media}, nil
		},
		Actions:  r.Actions,
		Deleter:  deletion.Service{Identity: clients.Identity, Repository: r.Owners, Epoch: cfg.Epoch, Keys: cfg.Keys.Journal},
		Physical: r.Attachments, Owners: clients.Identity, Authority: clients.Identity, Access: authority,
		Provisioner: provisioning.Service{Identity: clients.Identity, Repository: r.Owners, Epoch: cfg.Epoch},
		Limiter:     r.Owners, Ready: r.Router.CheckOpen, Logger: logger, Keys: transport.Keys{Cursor: cfg.Keys.Cursor, Journal: cfg.Keys.Journal},
		Within: func(ctx context.Context, scope transport.RequestScope, fn func(transport.Repository) error) error {
			port, err := r.Requests.Request(scope.Snapshot, scope.Owner, scope.Candidates)
			if err != nil {
				return err
			}
			return fn(port)
		},
	}
}
