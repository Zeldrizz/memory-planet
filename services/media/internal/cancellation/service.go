// Package cancellation coordinates a durably admitted upload cancellation.
package cancellation

import (
	"context"
	"time"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Repository interface {
	Cancellation(context.Context, string, string) (wire.Action, error)
}
type Actions interface {
	Apply(context.Context, wire.Action) (wire.ActionReceipt, error)
}
type Service struct {
	Repository Repository
	Memories   servicehttp.RPC
	Actions    Actions
}

// No SQL transaction spans these calls. The same accepted action survives
// request/session expiry; both services independently verify its exact fence.
func (s Service) Once(ctx context.Context, id, owner string) error {
	action, err := s.Repository.Cancellation(ctx, owner, id)
	if err != nil {
		return err
	}
	var receipt wire.Action
	err = s.Memories.Call(ctx, "PUT", "/internal/v1/upload-cancellations/"+id, "", action, &receipt)
	if err != nil {
		return err
	}
	if receipt.ID != action.ID || !receipt.Valid() || receipt.Fence != action.Fence || receipt.Kind != action.Kind || receipt.ManifestID != "" ||
		receipt.NextGeneration != 0 {
		return fault.New("state_conflict")
	}
	// The independent journal normally acknowledges within this bounded
	// request budget. A timeout keeps the durable job pending, never grants GC.
	for attempt := 0; attempt < 10; attempt++ {
		_, err = s.Actions.Apply(ctx, receipt)
		if fault.Code(err) != "resource_not_found" {
			return err
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fault.Wrap("dependency_unavailable", err)
}
