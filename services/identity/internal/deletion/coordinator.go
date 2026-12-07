// Package deletion coordinates account cleanup through durable owner receipts.
package deletion

import (
	"context"
	"errors"
	wire "memoryplanet/contracts/identity"
)

var ErrEmpty = errors.New("no account deletion ready")

type Work struct {
	Command  wire.DeleteCommand
	Lease    string
	Complete map[string]bool
}

type Repository interface {
	ClaimDeletion(context.Context) (Work, error)
	RecordDeletionReceipt(context.Context, Work, wire.DeleteReceipt) error
	FinalizeDeletion(context.Context, Work) (bool, error)
	RetryDeletion(context.Context, Work) error
}

type Participant interface {
	Delete(context.Context, wire.DeleteCommand) (wire.DeleteReceipt, error)
}

type Coordinator struct {
	Repository   Repository
	Participants map[string]Participant
}

func (c Coordinator) Once(ctx context.Context) (bool, error) {
	work, err := c.Repository.ClaimDeletion(ctx)
	if errors.Is(err, ErrEmpty) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var failures []error
	// Close all owners even if an earlier participant is temporarily unavailable.
	for _, name := range []string{"memories", "media", "archives", "discovery"} {
		if work.Complete[name] {
			continue
		}
		participant := c.Participants[name]
		if participant == nil {
			failures = append(failures, errors.New("deletion participant unconfigured"))
			continue
		}
		receipt, err := participant.Delete(ctx, work.Command)
		if err != nil {
			failures = append(failures, errors.New("account cleanup participant unavailable"))
			continue
		}
		if receipt.Participant != name {
			failures = append(failures, errors.New("account cleanup participant mismatch"))
			continue
		}
		if err = c.Repository.RecordDeletionReceipt(ctx, work, receipt); err != nil {
			failures = append(failures, err)
		}
	}
	complete, err := c.Repository.FinalizeDeletion(ctx, work)
	if err != nil {
		failures = append(failures, err)
	}
	if !complete {
		if err = c.Repository.RetryDeletion(ctx, work); err != nil {
			failures = append(failures, err)
		}
	}
	return true, errors.Join(failures...)
}
