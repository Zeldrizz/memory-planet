package exporter

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Source struct {
	Job             workflow.Lease
	Repository      Repository
	Memories, Media servicehttp.RPC
	Stream          *http.Client
}

func (s Source) Page(ctx context.Context, after int64) (wire.SnapshotPage, error) {
	return s.Repository.ExportPage(ctx, s.Job, after)
}
func (s Source) Included(ctx context.Context, memory, asset string) (bool, error) {
	var out wire.Inclusion
	err := s.Memories.Call(
		ctx,
		"POST",
		"/internal/v1/export-snapshots/"+s.Job.ID+"/inclusion",
		"",
		wire.InclusionQuery{Workflow: s.Job.Workflow, MemoryID: memory, AssetID: asset},
		&out,
	)
	return out.Allowed, err
}
func (s Source) Resolve(ctx context.Context, slot wire.Slot) (wire.Source, error) {
	var out wire.Source
	err := s.Media.Call(
		ctx,
		"POST",
		"/internal/v1/archive-storage/"+s.Job.ID+"/sources",
		"",
		wire.SourceRequest{Workflow: s.Job.Workflow, Slot: slot},
		&out,
	)
	return out, err
}
func (s Source) Open(ctx context.Context, source wire.Source) (io.ReadCloser, error) {
	body, err := json.Marshal(wire.SourceQuery{Workflow: s.Job.Workflow, PinID: source.PinID})
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(
		ctx,
		"POST",
		s.Media.Endpoint+"/internal/v1/archive-storage/"+s.Job.ID+"/source-content",
		bytes.NewReader(body),
	)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	response, err := s.Stream.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != 200 || response.ContentLength != source.Bytes ||
		response.Header.Get("X-Content-SHA256") != source.SHA256 {
		response.Body.Close()
		return nil, fault.New("archive_source_unavailable")
	}
	return response.Body, nil
}

func writeOutput(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	j workflow.Lease,
	output wire.Output,
	input io.Reader,
) (wire.Output, error) {
	request, err := http.NewRequestWithContext(
		ctx,
		"PUT",
		endpoint+"/internal/v1/archive-storage/"+j.ID+"/outputs/"+output.ID+"/content?owner_id="+j.OwnerID+"&generation="+strconv.FormatInt(
			j.Generation,
			10,
		),
		input,
	)
	if err != nil {
		return wire.Output{}, err
	}
	request.ContentLength = output.Bytes
	request.Header.Set("Content-Type", "application/zip")
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	response, err := client.Do(request)
	if err != nil {
		return wire.Output{}, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return wire.Output{}, err
	}
	if response.StatusCode != 200 {
		return wire.Output{}, fault.New("dependency_unavailable")
	}
	var received wire.Output
	if json.Unmarshal(raw, &received) != nil || received.ID != output.ID || received.Bytes != output.Bytes ||
		received.SHA256 != output.SHA256 ||
		!received.Ready {
		return wire.Output{}, fault.New("storage_integrity_error")
	}
	return received, nil
}
