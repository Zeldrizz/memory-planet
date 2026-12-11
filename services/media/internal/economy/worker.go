package economy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"

	wire "memoryplanet/contracts/economy"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type Copy struct {
	Key, SHA256 string
	Bytes       int64
}
type Work struct {
	Admission wire.Admission
	State     string
	Copies    []Copy
}
type Repository interface {
	EconomyWork(context.Context, jobs.Job) (*Work, error)
	BeginEconomyApply(context.Context, jobs.Job) error
	FailEconomy(context.Context, jobs.Job, string) error
	FinishEconomyApply(context.Context, jobs.Job, wire.Approval, securetoken.Keyring) error
}
type Worker struct {
	Repository Repository
	Blobs      blob.Store
	Memories   servicehttp.RPC
	Keys       securetoken.Keyring
}

func (w Worker) Run(ctx context.Context, job jobs.Job) error {
	work, err := w.Repository.EconomyWork(ctx, job)
	if err != nil || work == nil {
		return err
	}
	if work.Admission.Fence.OwnerID != job.OwnerID || work.Admission.ID != job.AggregateID {
		return fault.New("state_conflict")
	}
	if work.State == "PENDING" {
		valid, err := VerifyCopies(ctx, w.Blobs, work.Copies)
		if err != nil {
			return err
		}
		if !valid {
			return w.Repository.FailEconomy(ctx, job, "retained_copy_integrity_failed")
		}
		if err = w.Repository.BeginEconomyApply(ctx, job); err != nil {
			return err
		}
	}
	var approval wire.Approval
	if err = w.Memories.Call(
		ctx,
		"PUT",
		"/internal/v1/economy-applications/"+job.AggregateID+"?owner_id="+job.OwnerID,
		"",
		nil,
		&approval,
	); err != nil {
		return err
	}
	_, hash := Hash(work.Admission)
	if approval.ID != job.AggregateID || approval.AdmissionHash != hash {
		return fault.New("state_conflict")
	}
	if !approval.Accepted {
		return w.Repository.FailEconomy(ctx, job, "asset_changed")
	}
	return w.Repository.FinishEconomyApply(ctx, job, approval, w.Keys)
}

// All current viewing renditions are streamed and hashed, both before applying
// economy and immediately before physical deletion (pins can defer it for days).
func VerifyCopies(ctx context.Context, blobs blob.Store, copies []Copy) (bool, error) {
	if len(copies) == 0 {
		return false, nil
	}
	for _, copy := range copies {
		if copy.Bytes < 1 || copy.Bytes > 2<<30 {
			return false, nil
		}
		stream, info, err := blobs.Read(ctx, copy.Key, "")
		if fault.Code(err) == "resource_not_found" {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		hash := sha256.New()
		size, readErr := io.Copy(hash, io.LimitReader(stream, copy.Bytes+1))
		closeErr := stream.Close()
		if readErr != nil {
			return false, readErr
		}
		if closeErr != nil {
			return false, closeErr
		}
		if info.Bytes != copy.Bytes || size != copy.Bytes ||
			hex.EncodeToString(hash.Sum(nil)) != copy.SHA256 {
			return false, nil
		}
	}
	return true, nil
}
