package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/codec"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/jobs"
)

func (r *Repositories) Transfer(ctx context.Context, clients *Clients, blobs blob.Store, logger *slog.Logger) error {
	handler := upload.Worker{
		Archives:   archiveio.HTTPAuthority{RPC: clients.Archives},
		Repository: r.Owner, Blobs: blobs, Identity: clients.Identity, Memories: clients.Memories,
	}
	runner := jobs.Runner{Repo: r.Jobs, Role: "media-transfer", Concurrency: 2, Logger: logger, Handlers: handler.Handlers()}
	return runner.Run(ctx)
}

func (r *Repositories) Codec(ctx context.Context, clients *Clients, blobs blob.Store, scratch string, logger *slog.Logger) error {
	if scratch == "" {
		return errors.New("media codec scratch directory required")
	}
	decoder := codec.Sandbox{MaxPixels: 100_000_000, MaxDuration: 15 * time.Minute}
	if err := decoder.Check(ctx, scratch); err != nil {
		return err
	}
	handler := processing.Worker{Repo: r.Owner, Blobs: blobs, Identity: clients.Identity, Decoder: decoder, Scratch: scratch}
	runner := jobs.Runner{Repo: r.Jobs, Role: "media-codec", Concurrency: 1, Logger: logger, Handlers: handler.Handlers()}
	return runner.Run(ctx)
}
