package importer

import (
	"context"
	"errors"
	"testing"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
)

type fileCheckpoint struct {
	ApplicationRepository
	delivered bool
	failure   error
}

func (f fileCheckpoint) ImportFileDelivered(context.Context, workflow.Lease, string, string) (bool, error) {
	return f.delivered, f.failure
}

func TestPartialRetryNeverReopensDeliveredFile(t *testing.T) {
	// No source file, Memories, Media or storage client is available. A durable
	// delivery is sufficient even after the user deletes the destination asset.
	service := Service{Application: fileCheckpoint{delivered: true}}
	if err := service.applyFile(
		context.Background(),
		workflow.Lease{},
		"item",
		format.File{Key: "file"},
		t.TempDir(),
	); err != nil {
		t.Fatal("delivered file was reopened", err)
	}
}
func TestDeliveryCheckpointFailureDoesNotStartNewWrite(t *testing.T) {
	failure := errors.New("lease revoked")
	service := Service{Application: fileCheckpoint{failure: failure}}
	if err := service.applyFile(
		context.Background(),
		workflow.Lease{},
		"item",
		format.File{Key: "file"},
		t.TempDir(),
	); !errors.Is(
		err,
		failure,
	) {
		t.Fatal("checkpoint error hidden", err)
	}
}
