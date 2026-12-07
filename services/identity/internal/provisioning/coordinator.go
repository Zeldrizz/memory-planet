// Package provisioning coordinates durable account setup without remote calls
// inside an identity database transaction.
package provisioning

import (
	"context"
	"errors"

	wire "memoryplanet/contracts/identity"
)

var ErrEmpty = errors.New("no account provisioning ready")

type Work struct {
	Command      wire.ProvisionCommand
	Lease        string
	MemoriesDone bool
	MediaDone    bool
}

type Repository interface {
	ClaimProvisioning(context.Context) (Work, error)
	CompleteProvisioningStep(context.Context, Work, string) error
	RetryProvisioning(context.Context, Work) error
}

type Participant interface {
	Provision(context.Context, wire.ProvisionCommand) error
}

type Coordinator struct {
	Repository Repository
	Memories   Participant
	Media      Participant
}

func (c Coordinator) Once(ctx context.Context) (bool, error) {
	work, err := c.Repository.ClaimProvisioning(ctx)
	if errors.Is(err, ErrEmpty) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, step := range []struct {
		name   string
		done   bool
		target Participant
	}{{"memories", work.MemoriesDone, c.Memories}, {"media", work.MediaDone, c.Media}} {
		if step.done {
			continue
		}
		if err := step.target.Provision(ctx, work.Command); err != nil {
			if retryErr := c.Repository.RetryProvisioning(ctx, work); retryErr != nil {
				return true, retryErr
			}
			return true, errors.New("account provisioning participant unavailable")
		}
		// A lost completion response repeats the same scoped command on a new lease.
		// Recipient idempotency and owner generation prevent duplicate setup.
		if err := c.Repository.CompleteProvisioningStep(ctx, work, step.name); err != nil {
			return true, err
		}
	}
	return true, nil
}
