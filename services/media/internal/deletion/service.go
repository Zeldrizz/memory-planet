// Package deletion implements Media's participant in Identity's account cleanup.
package deletion

import (
	"context"
	"encoding/hex"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Identity interface {
	Status(context.Context, string) (wire.AccountStatus, error)
}
type Repository interface {
	FenceAccount(context.Context, wire.DeleteCommand, wire.AccountStatus) (wire.DeleteReceipt, error)
	AdmitAccountCleanup(context.Context, wire.DeleteProof) error
}
type Service struct {
	Identity   Identity
	Authority  servicehttp.RPC
	Repository Repository
	Epoch      string
}

func ValidCommand(command wire.DeleteCommand, epoch string) bool {
	return upload.ValidID(command.OwnerID) && upload.ValidID(command.WorkflowID) &&
		upload.ValidID(command.RecoveryEpoch) && command.RecoveryEpoch == epoch && command.Generation > 0
}
func ValidProof(proof wire.DeleteProof, epoch string) bool {
	hash, err := hex.DecodeString(proof.JournalReference)
	return ValidCommand(proof.Command, epoch) && err == nil && len(hash) == 32 &&
		hex.EncodeToString(hash) == proof.JournalReference
}
func (s Service) Apply(ctx context.Context, command wire.DeleteCommand) (wire.DeleteReceipt, error) {
	var out wire.DeleteReceipt
	if !ValidCommand(command, s.Epoch) {
		return out, fault.New("invalid_request")
	}
	status, err := s.Identity.Status(ctx, command.OwnerID)
	if err != nil {
		return out, err
	}
	if status.ID != command.OwnerID || status.Generation != command.Generation || status.Version < 1 ||
		(status.State != "DELETING" && status.State != "DELETED") {
		return out, fault.New("state_conflict")
	}
	out, err = s.Repository.FenceAccount(ctx, command, status)
	if err != nil || out.Complete {
		return out, err
	}
	var proof wire.DeleteProof
	err = s.Authority.Call(ctx, "GET", "/internal/v1/account-deletions/"+command.WorkflowID+"?owner="+command.OwnerID, "", nil, &proof)
	if fault.Code(err) == "resource_not_found" {
		return out, nil
	} // Journal not durable yet; fence persists.
	if err != nil {
		return out, err
	}
	if proof.Command != command || !ValidProof(proof, s.Epoch) {
		return out, fault.New("state_conflict")
	}
	return out, s.Repository.AdmitAccountCleanup(ctx, proof)
}
