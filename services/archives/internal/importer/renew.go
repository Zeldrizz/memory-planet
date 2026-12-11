package importer

import (
	"context"
	"crypto/sha256"
	"strings"

	"memoryplanet/archives/internal/workflow"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

type RenewalRepository interface {
	RenewImport(context.Context, workflow.Command, identity.AccountStatus, string, uploads.Public) error
}

// Media first commits its bounded, idempotent renewal. Archives reads that
// durable result directly; the browser cannot choose a workflow expiry.
func (s Service) Renew(ctx context.Context, owner, uploadID, key string) error {
	if !workflow.ValidID(uploadID) {
		return fault.New("invalid_request")
	}
	if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return fault.New("precondition_required")
	}
	status, err := s.Identity.Status(ctx, owner)
	if err != nil {
		return err
	}
	id, err := s.Cancellations.ImportForUpload(ctx, status, uploadID)
	if err != nil {
		return err
	}
	record, err := s.Repository.Workflow(ctx, workflow.Reference{OwnerID: owner, ID: id})
	if err != nil {
		return err
	}
	var source uploads.Public
	if err = s.Media.Call(
		ctx,
		"POST",
		"/internal/v1/archive-storage/"+id+"/import-upload",
		"",
		record.Workflow,
		&source,
	); err != nil {
		return err
	}
	sum := sha256.Sum256([]byte("renew:" + uploadID))
	return s.Renewals.RenewImport(
		ctx,
		workflow.Command{OwnerID: owner, Key: key, Hash: sum[:]},
		status,
		id,
		source,
	)
}
