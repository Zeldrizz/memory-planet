package quota

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

// Work is a persisted step, not an instruction supplied by an HTTP client.
// Targets are frozen at admission, sorted with the control primary last.
type Work struct {
	Admission wire.Admission
	Token     string
	State     string
	Targets   []string
	Next      int
	Policy    wire.Policy
	Receipt   *wire.Receipt
}

type WorkflowRepository interface {
	ClaimQuota(context.Context, string) (*Work, error)
	PrepareQuota(context.Context, Work) error
	ProjectQuotaPolicy(context.Context, string, wire.Admission) (wire.Policy, error)
	AcknowledgeQuotaProjection(context.Context, Work, string, wire.Policy) error
	QuotaOverrideReceipt(context.Context, Work) (*wire.Receipt, error)
	ApplyQuotaOverride(context.Context, Work, *identity.AccountStatus) (wire.Receipt, error)
	RememberQuotaEffect(context.Context, Work, wire.Receipt) error
	StoreActorQuotaReceipt(context.Context, Work) (wire.Receipt, error)
	CompleteQuota(context.Context, Work, wire.Receipt) error
	ReleaseQuota(context.Context, string) error
}

type Coordinator struct {
	Repository WorkflowRepository
	Identity   Identity
}

// Once performs one bounded, replayable step. Each repository call closes its
// SQL root before another primary or Identity is entered. Durable state, not a
// process-local retry counter, decides which step follows after a crash.
func (c Coordinator) Once(ctx context.Context) (worked bool, resultErr error) {
	if c.Repository == nil || c.Identity == nil {
		return false, errors.New("quota coordinator dependencies required")
	}
	token := uuid.NewString()
	phase := "claim"
	// Claim COMMIT may be durable even when its acknowledgement is lost. Exact
	// token cleanup waits for that transaction without releasing a successor.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		releaseErr := c.Repository.ReleaseQuota(cleanup, token)
		if resultErr != nil || releaseErr != nil {
			resultErr = &stepFailure{phase: phase, operation: resultErr, release: releaseErr}
		}
	}()
	work, err := c.Repository.ClaimQuota(ctx, token)
	if err != nil || work == nil {
		return false, err
	}
	phase = work.State
	switch work.State {
	case "QUEUED":
		return true, c.Repository.PrepareQuota(ctx, *work)
	case "PROJECTING":
		if work.Next < 0 || work.Next >= len(work.Targets) {
			return true, fault.New("state_conflict")
		}
		target := work.Targets[work.Next]
		policy, err := c.Repository.ProjectQuotaPolicy(ctx, target, work.Admission)
		if err != nil {
			return true, err
		}
		return true, c.Repository.AcknowledgeQuotaProjection(ctx, *work, target, policy)
	case "TARGET":
		retained, err := c.Repository.QuotaOverrideReceipt(ctx, *work)
		if err != nil {
			return true, err
		}
		if retained != nil {
			return true, c.Repository.RememberQuotaEffect(ctx, *work, *retained)
		}
		var status *identity.AccountStatus
		value, err := c.Identity.Status(ctx, work.Admission.Command.TargetID)
		if err != nil {
			if fault.Code(err) != "resource_not_found" {
				return true, err
			}
		} else {
			if value.ID != work.Admission.Command.TargetID {
				return true, fault.New("dependency_unavailable")
			}
			status = &value
		}
		receipt, err := c.Repository.ApplyQuotaOverride(ctx, *work, status)
		if err != nil {
			return true, err
		}
		return true, c.Repository.RememberQuotaEffect(ctx, *work, receipt)
	case "ACTOR":
		receipt, err := c.Repository.StoreActorQuotaReceipt(ctx, *work)
		if err != nil {
			return true, err
		}
		return true, c.Repository.CompleteQuota(ctx, *work, receipt)
	default:
		return true, fault.New("state_conflict")
	}
}

// Keep the failed operation distinct from lease cleanup in diagnostics while
// preserving errors.Is/As for every wrapped cause. No dependency text is logged.
type stepFailure struct {
	phase              string
	operation, release error
}

func (e *stepFailure) Error() string   { return "quota workflow step failed" }
func (e *stepFailure) Unwrap() []error { return []error{e.operation, e.release} }
