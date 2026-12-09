package archiveio

import (
	"context"
	"errors"
	"time"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

// A durable cursor makes every pending permit eligible, including failed
// admissions with no owner row. Lease expiry only repeats work; it frees no bytes.
type CapacityBatch struct {
	Token     string
	Workflows []wire.Workflow
}
type CapacityRepository interface {
	ClaimArchiveCapacity(context.Context) (*CapacityBatch, error)
	AdvanceArchiveCapacity(context.Context, string) error
}
type CapacityCloser interface {
	Close(context.Context, wire.Workflow) (wire.CloseReceipt, error)
}
type CapacityReconciler struct {
	Repository CapacityRepository
	Authority  Authority
	Closer     CapacityCloser
	Epoch      string
}

// Once visits at most eight permits. Independent item failures do not starve
// later IDs: advancing a complete visit rotates them into the next cycle.
// A crash or cancelled visit leaves the cursor unchanged for a lease retry.
func (r CapacityReconciler) Once(ctx context.Context) error {
	if r.Repository == nil || r.Authority == nil || r.Closer == nil {
		return fault.New("dependency_unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	batch, err := r.Repository.ClaimArchiveCapacity(ctx)
	if err != nil || batch == nil {
		return err
	}
	if batch.Token == "" || len(batch.Workflows) == 0 || len(batch.Workflows) > 8 {
		return fault.New("dependency_unavailable")
	}
	var failures []error
	for _, w := range batch.Workflows {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		item, stop := context.WithTimeout(ctx, 5*time.Second)
		err := r.reconcile(item, w)
		stop()
		if err != nil {
			failures = append(failures, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(append(failures, err)...)
	}
	failures = append(failures, r.Repository.AdvanceArchiveCapacity(ctx, batch.Token))
	return errors.Join(failures...)
}

func (r CapacityReconciler) reconcile(ctx context.Context, w wire.Workflow) error {
	if err := Validate(w, r.Epoch); err != nil {
		return err
	}
	proof, err := r.Authority.Proof(ctx, w.ID, w.OwnerID)
	if err != nil {
		// Missing/expired authority data is not proof of physical absence.
		return err
	}
	if Validate(proof.Workflow, r.Epoch) != nil || proof.ID != w.ID || proof.OwnerID != w.OwnerID ||
		proof.Kind != w.Kind || proof.OwnerGeneration != w.OwnerGeneration || proof.Generation < w.Generation {
		return fault.New("state_conflict")
	}
	if !proof.Closed {
		return nil
	}
	// Service.Close revalidates canonical closure and fresh Identity status,
	// then drives journal-aware object cleanup and owner-first global release.
	_, err = r.Closer.Close(ctx, proof.Workflow)
	return err
}
