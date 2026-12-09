// Package importer coordinates portable imports without reading foreign SQL or
// object storage. Untrusted ZIP entries are opened only by the isolated parser.
package importer

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Repository interface {
	BeginImport(
		context.Context,
		workflow.Command,
		uploads.Input,
		identity.AccountStatus,
	) (workflow.Record, error)
	Workflow(context.Context, workflow.Reference) (workflow.Record, error)
	ImportStatus(context.Context, identity.AccountStatus, string) (json.RawMessage, error)
	ImportPreparation(context.Context, workflow.Lease) (wire.ImportSourceRequest, error)
	ImportReserved(context.Context, workflow.Lease, wire.Reservation) error
	ImportPrepared(context.Context, workflow.Lease, uploads.Public) error
	ImportUploaded(context.Context, workflow.Lease, uploads.Public) error
	Retry(context.Context, workflow.Lease, string) error
	Heartbeat(context.Context, workflow.Lease) (bool, error)
	StageImportPage(context.Context, workflow.Lease, []format.Item, int64) error
	ImportValidated(
		context.Context,
		workflow.Lease,
		format.Report,
		format.Library,
		identity.AccountStatus,
	) error
}
type Inspector interface {
	Inspect(context.Context, string, string, bool) (format.Report, error)
}
type Service struct {
	Renewals      RenewalRepository
	Repository    Repository
	Cancellations CancellationRepository
	Application   ApplicationRepository
	Memories      servicehttp.RPC
	Identity      workflow.Identity
	Media         servicehttp.RPC
	Stream        *http.Client
	Inspector     Inspector
	Scratch       string
}
type Created struct {
	Import json.RawMessage `json:"import"`
	Upload uploads.Public  `json:"upload"`
}

func (s Service) Create(
	ctx context.Context,
	c workflow.Command,
	in uploads.Input,
	step func(context.Context, workflow.Reference) (bool, error),
) (Created, error) {
	var out Created
	status, err := s.Identity.Status(ctx, c.OwnerID)
	if err != nil {
		return out, err
	}
	record, err := s.Repository.BeginImport(ctx, c, in, status)
	if err != nil {
		return out, err
	}
	// The worker may acquire this admission concurrently with the API.
	// Wait for its durable result without spending the synchronous step budget.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for steps := 0; ; {
		if record.Admitted {
			out.Import, err = s.Repository.ImportStatus(ctx, status, record.ID)
			if err != nil {
				return out, err
			}
			err = s.Media.Call(
				ctx,
				"POST",
				"/internal/v1/archive-storage/"+record.ID+"/import-upload",
				"",
				record.Workflow,
				&out.Upload,
			)
			return out, err
		}
		if record.Closed {
			if record.ErrorCode != "" {
				return out, fault.New(record.ErrorCode)
			}
			return out, fault.New("state_conflict")
		}
		if steps == 4 {
			return out, fault.New("dependency_unavailable")
		}
		advanced, err := step(ctx, workflow.Reference{OwnerID: c.OwnerID, ID: record.ID})
		if err != nil {
			return out, err
		}
		if advanced {
			steps++
		} else {
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return out, fault.Wrap("dependency_unavailable", ctx.Err())
			case <-timer.C:
			}
		}
		record, err = s.Repository.Workflow(ctx, workflow.Reference{OwnerID: c.OwnerID, ID: record.ID})
		if err != nil {
			return out, err
		}
	}
}
func (s Service) Run(ctx context.Context, j workflow.Lease) error {
	switch j.Phase {
	case "IMPORT_RESERVE":
		var out wire.Reservation
		if err := s.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/reservation",
			"",
			wire.ReservationRequest{Workflow: j.Workflow, Bytes: j.ReservationBytes},
			&out,
		); err != nil {
			return err
		}
		return s.Repository.ImportReserved(ctx, j, out)
	case "IMPORT_UPLOAD":
		input, err := s.Repository.ImportPreparation(ctx, j)
		if err != nil {
			return err
		}
		var out uploads.Public
		if err = s.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/import-upload",
			"",
			input,
			&out,
		); err != nil {
			return err
		}
		return s.Repository.ImportPrepared(ctx, j, out)
	case "IMPORT_WAIT":
		var out uploads.Public
		if err := s.Media.Call(
			ctx,
			"POST",
			"/internal/v1/archive-storage/"+j.ID+"/import-upload",
			"",
			j.Workflow,
			&out,
		); err != nil {
			return err
		}
		switch out.State {
		case "STORED":
			return s.Repository.ImportUploaded(ctx, j, out)
		case "REJECTED", "ABORTED", "ABORTING", "EXPIRED":
			return fault.New("invalid_archive")
		default:
			return s.Repository.Retry(ctx, j, "upload_pending")
		}
	case "IMPORT_APPLY":
		return s.apply(ctx, j)
	case "IMPORT_RETAIN":
		var receipt wire.CloseReceipt
		if err := s.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/retain",
			"",
			j.Workflow,
			&receipt,
		); err != nil {
			return err
		}
		return s.Application.ImportRetained(ctx, j, receipt)
	case "IMPORT_VALIDATE":
		return s.validate(ctx, j)
	default:
		return fault.New("state_conflict")
	}
}
