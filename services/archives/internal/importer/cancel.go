package importer

import (
	"context"
	"crypto/sha256"
	"strings"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type CancellationRepository interface {
	CancelImport(context.Context, workflow.Command, identity.AccountStatus, string) (workflow.Record, error)
	ImportForUpload(context.Context, identity.AccountStatus, string) (string, error)
}

// Cancellation acknowledges only after both participants durably fence future
// writes. Physical cleanup may finish later and remains owned by the workflow.
func (s Service) Cancel(
	ctx context.Context,
	owner, id, key string,
	sourceUpload bool,
) (wire.Workflow, error) {
	var out wire.Workflow
	if !workflow.ValidID(id) {
		return out, fault.New("invalid_request")
	}
	if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return out, fault.New("precondition_required")
	}
	status, err := s.Identity.Status(ctx, owner)
	if err != nil {
		return out, err
	}
	if sourceUpload {
		id, err = s.Cancellations.ImportForUpload(ctx, status, id)
		if err != nil {
			return out, err
		}
	}
	sum := sha256.Sum256([]byte("cancel:" + id))
	record, err := s.Cancellations.CancelImport(
		ctx,
		workflow.Command{OwnerID: owner, Key: key, Hash: sum[:]},
		status,
		id,
	)
	if err != nil {
		return out, err
	}
	out = record.Workflow
	for _, participant := range []struct {
		path  string
		media bool
	}{
		{"/internal/v1/archive-storage/" + id + "/close", true},
		{"/internal/v1/imports/" + id + "/close", false},
	} {
		var receipt wire.CloseReceipt
		client := s.Memories
		if participant.media {
			client = s.Media
		}
		if err = client.Call(ctx, "PUT", participant.path, "", out, &receipt); err != nil {
			return out, err
		}
		if receipt.Workflow != out || !receipt.Closed {
			return out, fault.New("state_conflict")
		}
	}
	return out, nil
}
