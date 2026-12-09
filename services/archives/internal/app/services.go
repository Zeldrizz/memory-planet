package app

import (
	"log/slog"

	"memoryplanet/archives/internal/config"
	"memoryplanet/archives/internal/deletion"
	"memoryplanet/archives/internal/exporter"
	"memoryplanet/archives/internal/importer"
	"memoryplanet/archives/internal/inspection"
	"memoryplanet/archives/internal/transport"
	"memoryplanet/archives/internal/workflow"
)

type Services struct {
	Coordinator workflow.Coordinator
	Imports     importer.Service
}

func (r *Repositories) Services(cfg config.Config, clients *Clients) Services {
	imports := importer.Service{
		Renewals:      r.Owner,
		Application:   r.Owner,
		Repository:    r.Owner,
		Cancellations: r.Owner,
		Memories:      clients.Memories,
		Identity:      clients.Identity,
		Media:         clients.Media,
		Stream:        clients.Stream,
		Inspector:     inspection.Inspector{Binary: cfg.Inspector},
		Scratch:       cfg.Scratch,
	}
	return Services{
		Imports: imports,
		Coordinator: workflow.Coordinator{
			Repository: r.Owner,
			Identity:   clients.Identity,
			Memories:   clients.Memories,
			Media:      clients.Media,
			Importer:   imports,
			Exporter: exporter.Exporter{
				Repository: r.Owner,
				Identity:   clients.Identity,
				Memories:   clients.Memories,
				Media:      clients.Media,
				Stream:     clients.Stream,
				Scratch:    cfg.Scratch,
			},
		},
	}
}

func (r *Repositories) Server(cfg config.Config, clients *Clients, services Services, logger *slog.Logger) transport.Server {
	return transport.Server{
		Audit:         r.Owner,
		Imports:       services.Imports,
		ImportQueries: r.Owner,
		Step:          services.Coordinator.Step,
		Queries:       r.Owner,
		Stream:        clients.Stream,
		Streams:       make(chan struct{}, 8),
		MediaURL:      cfg.MediaURL,
		Deleter: deletion.Service{
			Identity:   clients.Identity,
			Authority:  clients.Identity.RPC,
			Repository: r.Owner,
			Epoch:      cfg.Epoch,
		},
		Proofs:    r.Owner,
		Exports:   services.Coordinator,
		Authority: clients.Identity,
		Ready:     r.Router.CheckOpen,
		Logger:    logger,
	}
}
