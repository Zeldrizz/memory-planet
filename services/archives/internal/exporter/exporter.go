package exporter

import (
	"context"
	"net/http"
	"sync"
	"time"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/scratch"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Repository interface {
	BuildSnapshot(context.Context, workflow.Lease) (wire.Snapshot, error)
	ExportPage(context.Context, workflow.Lease, int64) (wire.SnapshotPage, error)
	Heartbeat(context.Context, workflow.Lease) (bool, error)
	Published(context.Context, workflow.Lease, wire.Output, map[string]int64, identity.AccountStatus) error
}
type Exporter struct {
	Repository      Repository
	Identity        workflow.Identity
	Memories, Media servicehttp.RPC
	Stream          *http.Client
	Scratch         string
}

func (e Exporter) Run(parent context.Context, j workflow.Lease) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var heartbeat sync.WaitGroup
	heartbeat.Go(func() {
		tick := time.NewTicker(20 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				check, stop := context.WithTimeout(ctx, 5*time.Second)
				ok, err := e.Repository.Heartbeat(check, j)
				stop()
				if err != nil || !ok {
					cancel()
					return
				}
			}
		}
	})
	defer func() { cancel(); heartbeat.Wait() }()
	snapshot, err := e.Repository.BuildSnapshot(ctx, j)
	if err != nil {
		return err
	}
	if e.Scratch == "" {
		return fault.New("dependency_unavailable")
	}
	work, err := scratch.Open(ctx, e.Scratch, j, j.ReservationBytes)
	if err != nil {
		return err
	}
	defer work.Close()
	dir := work.Path
	source := Source{Job: j, Repository: e.Repository, Memories: e.Memories, Media: e.Media, Stream: e.Stream}
	output, err := format.Build(ctx, snapshot, source, dir, j.ReservationBytes)
	if err != nil {
		return err
	}
	defer output.File.Close()
	var allocation wire.Output
	if err = e.Media.Call(
		ctx,
		"POST",
		"/internal/v1/archive-storage/"+j.ID+"/outputs",
		"",
		wire.OutputRequest{Workflow: j.Workflow, Bytes: output.Bytes, SHA256: output.SHA256},
		&allocation,
	); err != nil {
		return err
	}
	if allocation.Bytes != output.Bytes || allocation.SHA256 != output.SHA256 ||
		!workflow.ValidID(allocation.ID) {
		return fault.New("storage_integrity_error")
	}
	if !allocation.Ready {
		allocation, err = writeOutput(ctx, e.Stream, e.Media.Endpoint, j, allocation, output.File)
		if err != nil {
			return err
		}
	}
	status, err := e.Identity.Status(ctx, j.OwnerID)
	if err != nil {
		return err
	}
	return e.Repository.Published(ctx, j, allocation, output.Counts, status)
}
