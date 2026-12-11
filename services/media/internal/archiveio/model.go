// Package archiveio coordinates scoped access to Media-owned archive storage.
package archiveio

import (
	"memoryplanet/contracts/archives"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

const MaxBytes int64 = 32 << 30

func Validate(w archives.Workflow, epoch string) error {
	if !upload.ValidID(w.ID) || !upload.ValidID(w.OwnerID) || w.RecoveryEpoch != epoch ||
		w.Generation < 1 || w.OwnerGeneration < 1 || (w.Kind != "IMPORT" && w.Kind != "EXPORT") {
		return fault.New("invalid_request")
	}
	return nil
}

type Content struct {
	Source   archives.Source
	Physical processing.Content
}

type Write struct {
	ID       string
	Output   archives.Output
	Workflow archives.Workflow
	Key      string
	Allowed  bool
}
