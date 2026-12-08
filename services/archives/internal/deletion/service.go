package deletion

import (
	"context"
	"strings"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Identity interface {
	Status(context.Context, string) (wire.AccountStatus, error)
}
type Repository interface {
	DeleteAccount(context.Context, wire.DeleteProof, wire.AccountStatus) (wire.DeleteReceipt, error)
}
type Service struct {
	Identity   Identity
	Authority  servicehttp.RPC
	Repository Repository
	Epoch      string
}

func (s Service) Apply(ctx context.Context, c wire.DeleteCommand) (wire.DeleteReceipt, error) {
	var out wire.DeleteReceipt
	if !workflow.ValidID(c.OwnerID) || !workflow.ValidID(c.WorkflowID) || c.Generation < 1 ||
		c.RecoveryEpoch != s.Epoch {
		return out, fault.New("invalid_request")
	}
	status, err := s.Identity.Status(ctx, c.OwnerID)
	if err != nil {
		return out, err
	}
	if status.ID != c.OwnerID || status.Generation != c.Generation || status.Version < 1 ||
		(status.State != "DELETING" && status.State != "DELETED") {
		return out, fault.New("state_conflict")
	}
	var proof wire.DeleteProof
	if err = s.Authority.Call(
		ctx,
		"GET",
		"/internal/v1/account-deletions/"+c.WorkflowID+"?owner="+c.OwnerID,
		"",
		nil,
		&proof,
	); err != nil {
		return out, err
	}
	if proof.Command != c || len(proof.JournalReference) != 64 ||
		strings.Trim(proof.JournalReference, "0123456789abcdef") != "" {
		return out, fault.New("state_conflict")
	}
	return s.Repository.DeleteAccount(ctx, proof, status)
}
