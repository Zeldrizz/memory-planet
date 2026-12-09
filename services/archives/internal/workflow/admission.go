package workflow

import (
	"context"
	"log/slog"
	"time"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/telemetry"
)

type Repository interface {
	Retained(context.Context, Lease, wire.CloseReceipt, wire.CloseReceipt) error
	BeginExport(context.Context, Command, identity.AccountStatus) (Record, error)
	Workflow(context.Context, Reference) (Record, error)
	Status(context.Context, identity.AccountStatus, string) (Status, error)
	Claim(context.Context, Reference) (*Lease, error)
	ClaimNext(context.Context) (*Lease, error)
	SnapshotSaved(context.Context, Lease, wire.Snapshot) error
	PageSaved(context.Context, Lease, wire.SnapshotPage, int64) error
	Admitted(context.Context, Lease, wire.Reservation) error
	Retry(context.Context, Lease, string) error
	Fail(context.Context, Lease, string) error
	Closed(context.Context, Lease, wire.CloseReceipt, wire.CloseReceipt) error
	Expire(context.Context) error
}
type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Exporter interface {
	Run(context.Context, Lease) error
}
type Coordinator struct {
	Exporter Exporter
	Importer Exporter

	Repository      Repository
	Identity        Identity
	Memories, Media servicehttp.RPC
}

func (c Coordinator) Step(ctx context.Context, ref Reference) (bool, error) {
	if !ref.Valid() {
		return false, fault.New("invalid_request")
	}
	job, err := c.Repository.Claim(ctx, ref)
	if err != nil || job == nil {
		return false, err
	}
	if job.Reference() != ref {
		return false, fault.New("dependency_unavailable")
	}
	return c.process(ctx, job)
}

// Once advances a background candidate. Concrete API admission always uses
// Step with an explicit owner and never falls back to this scan.
func (c Coordinator) Once(ctx context.Context) (bool, error) {
	job, err := c.Repository.ClaimNext(ctx)
	if err != nil || job == nil {
		return false, err
	}
	return c.process(ctx, job)
}

func (c Coordinator) process(ctx context.Context, job *Lease) (advanced bool, result error) {
	ctx = correlation.With(ctx, job.CorrelationID)
	ctx, span := telemetry.Start(ctx, "")
	started := time.Now()
	metrics := telemetry.Default()
	metrics.Started(job.Kind)
	defer func() {
		outcome, errorCode := "succeeded", ""
		if result != nil {
			outcome, errorCode = "retry", fault.Code(result)
		}
		metrics.Finished(job.Kind, outcome, time.Since(started))
		slog.InfoContext(ctx, "archive step completed", "workflow_id", job.ID, "phase", job.Phase,
			"correlation_id", correlation.From(ctx), "trace_id", span.TraceID, "span_id", span.ID,
			"outcome", outcome, "error_code", errorCode)
	}()
	err := c.run(ctx, *job)
	if err == nil {
		return true, nil
	}
	// Close is retried indefinitely: neither missing network replies nor an
	// exhausted worker may release physical capacity or pins optimistically.
	code := fault.Code(err)
	if job.Phase != "CLEANUP" &&
		(code == "invalid_archive" || code == "archive_capacity_exceeded" || code == "payload_too_large" || code == "operation_not_allowed" || code == "archive_metadata_invalid" || code == "archive_metadata_limit" || code == "archive_snapshot_invalid" || code == "archive_original_integrity" || code == "storage_integrity_error" || code == "idempotency_conflict") {
		if e := c.Repository.Fail(ctx, *job, code); e != nil {
			return true, e
		}
		return true, err
	}
	_ = c.Repository.Retry(ctx, *job, code)
	return true, err
}
func (c Coordinator) run(ctx context.Context, j Lease) error {
	if j.Phase == "CLEANUP" {
		var media, memories wire.CloseReceipt
		if err := c.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/close",
			"",
			j.Workflow,
			&media,
		); err != nil {
			return err
		}
		if err := c.Memories.Call(
			ctx,
			"PUT",
			snapshotClosePath(j),
			"",
			j.Workflow,
			&memories,
		); err != nil {
			return err
		}
		if !media.Complete || !memories.Complete {
			return c.Repository.Retry(ctx, j, "cleanup_pending")
		}
		return c.Repository.Closed(ctx, j, media, memories)
	}
	status, err := c.Identity.Status(ctx, j.OwnerID)
	if err != nil {
		return err
	}
	if status.ID != j.OwnerID || status.State != "ACTIVE" || !status.Provisioned || status.Blocked ||
		status.Generation != j.OwnerGeneration {
		return fault.New("operation_not_allowed")
	}
	if j.Kind == "IMPORT" {
		if c.Importer == nil {
			return fault.New("dependency_unavailable")
		}
		return c.Importer.Run(ctx, j)
	}
	switch j.Phase {
	case "EXPORT":
		if c.Exporter == nil {
			return fault.New("dependency_unavailable")
		}
		return c.Exporter.Run(ctx, j)
	case "RETAIN":
		var media, memories wire.CloseReceipt
		if err = c.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/retain",
			"",
			j.Workflow,
			&media,
		); err != nil {
			return err
		}
		if err = c.Memories.Call(
			ctx,
			"PUT",
			snapshotClosePath(j),
			"",
			j.Workflow,
			&memories,
		); err != nil {
			return err
		}
		if !media.Complete || !memories.Complete {
			return c.Repository.Retry(ctx, j, "retention_pending")
		}
		return c.Repository.Retained(ctx, j, media, memories)

	case "SNAPSHOT":
		var out wire.Snapshot
		if err = c.Memories.Call(
			ctx,
			"POST",
			"/internal/v1/export-snapshots/"+j.ID,
			"",
			j.Workflow,
			&out,
		); err != nil {
			return err
		}
		return c.Repository.SnapshotSaved(ctx, j, out)
	case "ESTIMATE":
		var page wire.SnapshotPage
		if err = c.Memories.Call(
			ctx,
			"POST",
			"/internal/v1/export-snapshots/"+j.ID+"/page",
			"",
			wire.SnapshotQuery{Workflow: j.Workflow, After: j.Checkpoint},
			&page,
		); err != nil {
			return err
		}
		slots := make([]attachments.Fence, 0, 100)
		var bytes int64
		estimate := func() error {
			if len(slots) == 0 {
				return nil
			}
			var part wire.Estimate
			if err := c.Media.Call(
				ctx,
				"POST",
				"/internal/v1/archive-storage/"+j.ID+"/estimate",
				"",
				wire.EstimateRequest{Workflow: j.Workflow, Slots: slots},
				&part,
			); err != nil {
				return err
			}
			if part.Bytes < 0 || part.Bytes > (32<<30)-bytes {
				return fault.New("archive_capacity_exceeded")
			}
			bytes += part.Bytes
			slots = slots[:0]
			return nil
		}
		for _, item := range page.Items {
			for _, slot := range item.Slots {
				slots = append(slots, slot.Fence)
				if len(slots) == 100 {
					if err = estimate(); err != nil {
						return err
					}
				}
			}
		}
		if err = estimate(); err != nil {
			return err
		}
		return c.Repository.PageSaved(ctx, j, page, bytes)
	case "RESERVE":
		var receipt wire.Reservation
		if err = c.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/reservation",
			"",
			wire.ReservationRequest{Workflow: j.Workflow, Bytes: j.ReservationBytes},
			&receipt,
		); err != nil {
			return err
		}
		return c.Repository.Admitted(ctx, j, receipt)
	default:
		return fault.New("state_conflict")
	}
}

func (c Coordinator) CreateExport(ctx context.Context, command Command) (Status, error) {
	status, err := c.Identity.Status(ctx, command.OwnerID)
	if err != nil {
		return Status{}, err
	}
	record, err := c.Repository.BeginExport(ctx, command, status)
	if err != nil {
		return Status{}, err
	}
	// A competing worker may hold the lease between admission steps. Observe
	// its durable result instead of treating an ordinary lease handoff as a
	// dependency failure. Bound both request time and synchronous work; a large
	// library still resumes under the same durable idempotency receipt.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for steps := 0; ; {
		if record.Admitted {
			return c.Repository.Status(ctx, status, record.ID)
		}
		if record.Closed {
			if record.ErrorCode != "" {
				return Status{}, fault.New(record.ErrorCode)
			}
			return Status{}, fault.New("state_conflict")
		}
		if steps == 8 {
			return Status{}, fault.New("dependency_unavailable")
		}
		advanced, err := c.Step(ctx, Reference{OwnerID: command.OwnerID, ID: record.ID})
		if err != nil {
			return Status{}, err
		}
		if advanced {
			steps++
		} else {
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Status{}, fault.Wrap("dependency_unavailable", ctx.Err())
			case <-timer.C:
			}
		}
		record, err = c.Repository.Workflow(ctx, Reference{OwnerID: command.OwnerID, ID: record.ID})
		if err != nil {
			return Status{}, err
		}
	}
}

func snapshotClosePath(j Lease) string {
	if j.Kind == "IMPORT" {
		return "/internal/v1/imports/" + j.ID + "/close"
	}
	return "/internal/v1/export-snapshots/" + j.ID + "/close"
}
