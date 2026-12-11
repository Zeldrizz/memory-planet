//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestImportRenewalUsesDurableMediaExpiryWithoutReopening(t *testing.T) {
	ctx := context.Background()
	s, status := fixture(t)
	sum := sha256.Sum256([]byte("renew"))
	command := workflow.Command{OwnerID: status.ID, Key: uuid.NewString(), Hash: sum[:]}
	record, err := s.BeginImport(
		ctx,
		command,
		uploads.Input{Filename: "source.zip", MIME: "application/zip", Bytes: 128, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		status,
	)
	if err != nil {
		t.Fatal(err)
	}
	j := claim(t, s, record.OwnerID, record.ID)
	if err = s.ImportReserved(
		ctx,
		j,
		wire.Reservation{Workflow: j.Workflow, Bytes: 128, State: "ACTIVE"},
	); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	input, err := s.ImportPreparation(ctx, j)
	if err != nil {
		t.Fatal(err)
	}
	source := uploads.Public{
		ID:        input.UploadID,
		ImportID:  j.ID,
		Purpose:   "IMPORT",
		Bytes:     128,
		State:     "UPLOADING",
		ExpiresAt: time.Now().Add(24 * time.Hour).UTC().Truncate(time.Microsecond),
	}
	if err = s.ImportPrepared(ctx, j, source); err != nil {
		t.Fatal(err)
	}
	command.Key = uuid.NewString()
	for range 2 {
		if err = s.RenewImport(ctx, command, status, j.ID, source); err != nil {
			t.Fatal(err)
		}
	}
	current, err := s.Workflow(ctx, j.Reference())
	if err != nil || !current.ExpiresAt.Equal(source.ExpiresAt) {
		t.Fatal("different participant expiries", current.ExpiresAt, source.ExpiresAt, err)
	}
	source.ExpiresAt = source.ExpiresAt.Add(time.Hour)
	if err = s.RenewImport(ctx, command, status, j.ID, source); err != nil {
		t.Fatal(err)
	}
	current, err = s.Workflow(ctx, j.Reference())
	if err != nil || !current.ExpiresAt.Equal(source.ExpiresAt.Add(-time.Hour)) {
		t.Fatal("retry extended again", err)
	}
	if _, err = s.CancelImport(ctx, command, status, j.ID); err != nil {
		t.Fatal(err)
	}
	command.Key = uuid.NewString()
	source.ExpiresAt = time.Now().Add(24 * time.Hour)
	if err = s.RenewImport(ctx, command, status, j.ID, source); fault.Code(err) != "operation_expired" {
		t.Fatal("renew reopened import", err)
	}
}
