package archiveio

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"time"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

type ArchiveBlobs interface {
	blob.Store
	PutArchive(context.Context, string, io.Reader, int64, string) error
	Read(context.Context, string, string) (io.ReadCloser, blob.Info, error)
}

func (s Service) Allocate(ctx context.Context, q wire.OutputRequest) (wire.Output, error) {
	status, err := s.admit(ctx, q.Workflow, "source")
	if err != nil {
		return wire.Output{}, err
	}
	return s.Repository.AllocateArchiveOutput(ctx, q, status)
}

func (s Service) Write(
	ctx context.Context,
	id, output, owner string,
	generation, size int64,
	input io.Reader,
) (wire.Output, error) {
	proof, err := s.Authority.Proof(ctx, id, owner)
	if err != nil {
		return wire.Output{}, err
	}
	if proof.Generation != generation || proof.ID != id || proof.OwnerID != owner {
		return wire.Output{}, fault.New("state_conflict")
	}
	status, err := s.admit(ctx, proof.Workflow, "source")
	if err != nil {
		return wire.Output{}, err
	}
	write, err := s.Repository.BeginArchiveWrite(ctx, proof.Workflow, output, size, status)
	if err != nil {
		return wire.Output{}, err
	}
	if write.Output.Ready {
		return write.Output, nil
	}
	if write.Allowed {
		err = s.Blobs.PutArchive(ctx, write.Key, input, write.Output.Bytes, write.Output.SHA256)
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = s.Repository.FinishArchiveWrite(cleanup, write, false)
			return wire.Output{}, err
		}
		// Successful multipart completion is definite. A crash before this
		// receipt is handled by checksum verification on the next invocation.
		if err = s.Repository.FinishArchiveWrite(ctx, write, true); err != nil {
			return wire.Output{}, err
		}
	}
	// An unknown previous write is never repeated. Verify immutable bytes or
	// fail closed, retaining both the allocation and its pending writer fence.
	stream, info, err := s.Blobs.Read(ctx, write.Key, "")
	if err != nil {
		return wire.Output{}, err
	}
	defer stream.Close()
	sum := sha256.New()
	n, err := io.CopyBuffer(sum, io.LimitReader(stream, write.Output.Bytes+1), make([]byte, 64<<10))
	if err != nil {
		return wire.Output{}, err
	}
	if n != write.Output.Bytes || info.Bytes != n || hex.EncodeToString(sum.Sum(nil)) != write.Output.SHA256 {
		return wire.Output{}, fault.New("storage_integrity_error")
	}
	status, err = s.admit(ctx, proof.Workflow, "source")
	if err != nil {
		return wire.Output{}, err
	}
	return s.Repository.PublishArchiveOutput(ctx, write, status)
}

func (s Service) Download(
	ctx context.Context,
	id, output, owner string,
	generation int64,
) (processing.Content, error) {
	proof, err := s.Authority.Proof(ctx, id, owner)
	if err != nil {
		return processing.Content{}, err
	}
	if proof.Generation != generation || proof.ID != id || proof.OwnerID != owner {
		return processing.Content{}, fault.New("resource_not_found")
	}
	status, err := s.admit(ctx, proof.Workflow, "download")
	if err != nil {
		return processing.Content{}, err
	}
	return s.Repository.ArchiveDownload(ctx, proof.Workflow, output, status)
}
