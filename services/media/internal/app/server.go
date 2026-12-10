package app

import (
	"log/slog"

	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/media/internal/cancellation"
	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/deletion"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/provisioning"
	"memoryplanet/media/internal/quota"
	"memoryplanet/media/internal/transport"
	"memoryplanet/media/internal/upload"
	"memoryplanet/media/internal/usage"
)

// Blobs combines the existing upload, import and archive capabilities.
type Blobs interface {
	archiveio.ArchiveBlobs
	archiveio.FileBlobs
}

func (r *Repositories) ArchiveService(cfg config.Config, clients *Clients, blobs Blobs) archiveio.Service {
	return archiveio.Service{
		Repository: r.Owner, Identity: clients.Identity, Epoch: cfg.Epoch,
		Authority: archiveio.HTTPAuthority{RPC: clients.Archives},
		Memories:  archiveio.HTTPInclusion{RPC: clients.Memories.RPC},
		Blobs:     blobs, Safety: economy.DeletionGuard{Repository: r.Owner, Blobs: blobs},
	}
}

func (r *Repositories) Server(cfg config.Config, clients *Clients, blobs Blobs, logger *slog.Logger) transport.Server {
	archiveService := r.ArchiveService(cfg, clients, blobs)
	actions := attachment.Service{Authority: attachment.HTTPAuthority{RPC: clients.Memories.RPC}, Repository: r.Owner, Epoch: cfg.Epoch}
	return transport.Server{
		ReadyAssets: processing.ReadyService{Repository: r.Owner, Identity: clients.Identity, Epoch: cfg.Epoch},
		Audit:       r.Owner,
		ImportFiles: archiveio.FileService{
			Imports:    archiveio.ImportService{Storage: archiveService, Repository: r.Owner},
			Memories:   clients.Memories,
			Repository: r.Owner,
			Blobs:      blobs,
		},
		ImportBudgets: archiveio.BudgetService{
			Imports:    archiveio.ImportService{Storage: archiveService, Repository: r.Owner},
			Repository: r.Owner,
		},
		ImportCancellation: transport.ArchiveCommands{
			RPC: clients.Archives,
		},
		ImportSources:  archiveio.ImportService{Storage: archiveService, Repository: r.Owner},
		ImportRoutes:   r.Owner,
		ArchiveOutputs: archiveService,
		Archives:       archiveService,
		StorageUsage: usage.Service{
			Repository: r.Owner,
			Identity:   clients.Identity,
			Memories:   usage.HTTPLifecycle{RPC: clients.Memories.RPC},
			Epoch:      cfg.Epoch,
		},
		EconomyCommands: economy.Service{
			Authority:  clients.Memories.RPC,
			Identity:   clients.Identity,
			Repository: r.Owner,
			Epoch:      cfg.Epoch,
		},
		EconomyQueries: r.Owner,
		Deleter: deletion.Service{
			Identity:   clients.Identity,
			Authority:  clients.Identity.RPC,
			Repository: r.Owner,
			Epoch:      cfg.Epoch,
		},
		Inspector:     r.Owner,
		Cancellations: r.Owner,
		CancelCoordinator: cancellation.Service{
			Repository: r.Owner,
			Memories:   clients.Memories.RPC,
			Actions:    actions,
		},
		QuotaQueries: r.Owner,
		QuotaCommands: quota.Service{
			Authority:  clients.Identity.RPC,
			Repository: r.Owner,
		},
		Contents:       r.Owner,
		ContentAccess:  transport.MemoryAccess{RPC: clients.Memories.RPC},
		Streams:        make(chan struct{}, 16),
		Authority:      clients.Identity,
		TransferAccess: transport.MemoryAccess{RPC: clients.Memories.RPC},
		Transfers:      r.Owner,
		Blobs:          blobs,
		Actions: attachment.Service{
			Authority:  attachment.HTTPAuthority{RPC: clients.Memories.RPC},
			Repository: r.Owner,
			Epoch:      cfg.Epoch,
		},
		Uploads: upload.Service{Archives: archiveService.Authority,
			Identity:     clients.Identity,
			Memories:     clients.Memories,
			Repository:   r.Owner,
			Epoch:        cfg.Epoch,
			MaxFileBytes: cfg.MaxFileBytes,
		},
		Provisioner: provisioning.Service{
			Identity:   clients.Identity,
			Repository: r.Owner,
			Epoch:      cfg.Epoch,
		},
		Ready:  r.Router.CheckOpen,
		Logger: logger,
	}
}
