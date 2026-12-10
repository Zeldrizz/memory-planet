package assetrefresh

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/attachments"
	events "memoryplanet/contracts/events"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

type repositoryStub struct {
	fence   wire.Fence
	done    bool
	err     error
	applied *wire.Result
	status  identity.AccountStatus
}

func (r *repositoryStub) AssetRefreshFence(context.Context, jobs.Job) (wire.Fence, bool, error) {
	return r.fence, r.done, r.err
}
func (r *repositoryStub) ApplyAssetRefresh(_ context.Context, _ jobs.Job, result wire.Result, status identity.AccountStatus) error {
	r.applied, r.status = &result, status
	return nil
}

type authorityFunc func(context.Context, string) (identity.AccountStatus, error)

func (f authorityFunc) Status(ctx context.Context, id string) (identity.AccountStatus, error) {
	return f(ctx, id)
}

type mediaFunc func(context.Context, string, wire.ReadyRequest) (wire.ReadyAsset, error)

func (f mediaFunc) Read(ctx context.Context, id string, request wire.ReadyRequest) (wire.ReadyAsset, error) {
	return f(ctx, id, request)
}

func refreshFixture(t *testing.T) (jobs.Job, wire.Fence, wire.ReadyAsset, identity.AccountStatus) {
	t.Helper()
	fence := wire.Fence{
		AssetID: uuid.NewString(), UploadID: uuid.NewString(),
		MemoryID: uuid.NewString(), OwnerID: uuid.NewString(),
		RecoveryEpoch:   uuid.NewString(),
		AssetGeneration: 2, MemoryGeneration: 3, OwnerGeneration: 4,
	}
	notice := Notice{EventID: uuid.NewString(), Generation: 2, Revision: 5, Epoch: fence.RecoveryEpoch}
	raw, err := json.Marshal(notice)
	if err != nil {
		t.Fatal(err)
	}
	job := jobs.Job{Kind: Kind, AggregateType: "asset", AggregateID: fence.AssetID, OwnerID: fence.OwnerID, Generation: 2, Payload: raw}
	status := identity.AccountStatus{ID: fence.OwnerID, State: "ACTIVE", Provisioned: true, Generation: 4, Version: 2}
	result := wire.ReadyAsset{
		AssetID: fence.AssetID, Generation: 2, Revision: 6,
		Descriptor: wire.ReadyDescriptor{
			Descriptor: wire.Descriptor{
				ManifestID: uuid.NewString(), SourceQuality: "ORIGINAL", OriginalAvailable: true,
				Variants: []wire.Variant{{
					ID: uuid.NewString(), BlobID: uuid.NewString(), Role: "DISPLAY",
					MIME: "image/webp", Bytes: 12, SHA256: strings.Repeat("a", 64),
				}},
			},
			DisplayName: "image.png", Kind: "IMAGE",
		},
	}
	return job, fence, result, status
}

func TestRefreshUsesCurrentAuthorityAndValidatedPhysicalDescriptor(t *testing.T) {
	cases := []string{
		"current", "already-applied", "repository-unavailable", "identity-unavailable",
		"owner-blocked", "owner-generation", "owner-unprovisioned", "wrong-owner",
		"media-unavailable", "asset-obsolete", "wrong-asset", "wrong-generation",
		"old-revision", "invalid-descriptor",
	}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			job, fence, result, status := refreshFixture(t)
			repo := &repositoryStub{fence: fence}
			var authorityCalls, mediaCalls int
			switch name {
			case "already-applied":
				repo.done = true
			case "repository-unavailable":
				repo.err = fault.New("dependency_unavailable")
			case "owner-blocked":
				status.Blocked = true
			case "owner-generation":
				status.Generation++
			case "owner-unprovisioned":
				status.Provisioned = false
			case "wrong-owner":
				status.ID = uuid.NewString()
			case "wrong-asset":
				result.AssetID = uuid.NewString()
			case "wrong-generation":
				result.Generation++
			case "old-revision":
				result.Revision = 4
			case "invalid-descriptor":
				result.Descriptor.Variants = nil
			}
			service := Service{Repository: repo, Identity: authorityFunc(func(ctx context.Context, id string) (identity.AccountStatus, error) {
				authorityCalls++
				if id != fence.OwnerID {
					t.Error("wrong authority owner")
				}
				if name == "identity-unavailable" {
					return identity.AccountStatus{}, fault.New("dependency_unavailable")
				}
				return status, nil
			}), Media: mediaFunc(func(ctx context.Context, id string, in wire.ReadyRequest) (wire.ReadyAsset, error) {
				mediaCalls++
				expected := wire.ReadyRequest{OwnerID: fence.OwnerID, MemoryID: fence.MemoryID, Generation: fence.AssetGeneration, RecoveryEpoch: fence.RecoveryEpoch}
				if id != fence.AssetID || in != expected {
					t.Error("wrong ready descriptor scope", id, in)
				}
				if name == "media-unavailable" {
					return wire.ReadyAsset{}, fault.New("dependency_unavailable")
				}
				if name == "asset-obsolete" {
					return wire.ReadyAsset{}, fault.New("resource_not_found")
				}
				return result, nil
			})}
			err := service.Run(t.Context(), job)
			if name == "current" {
				if err != nil || repo.applied == nil || repo.applied.Fence != fence || repo.applied.Revision != 6 || repo.applied.Descriptor.ManifestID != result.Descriptor.ManifestID || repo.status != status {
					t.Fatal("validated outcome not applied", err, repo.applied)
				}
				return
			}
			if repo.applied != nil {
				t.Fatal("untrusted or obsolete outcome applied")
			}
			switch name {
			case "already-applied":
				if err != nil || authorityCalls != 0 || mediaCalls != 0 {
					t.Fatal("completed refresh fetched another snapshot", err, authorityCalls, mediaCalls)
				}
			case "owner-blocked", "owner-generation", "owner-unprovisioned", "wrong-owner", "asset-obsolete":
				var permanent jobs.PermanentError
				if !errors.As(err, &permanent) {
					t.Fatal("obsolete work retried", err)
				}
				if name != "asset-obsolete" && mediaCalls != 0 {
					t.Fatal("inactive owner queried Media")
				}
			default:
				if fault.Code(err) != "dependency_unavailable" {
					t.Fatal("missing dependency failure", err)
				}
			}
		})
	}
}

func TestRefreshCancellationReachesPhysicalReadWithoutApplying(t *testing.T) {
	job, fence, _, status := refreshFixture(t)
	repo := &repositoryStub{fence: fence}
	entered := make(chan struct{})
	service := Service{Repository: repo, Identity: authorityFunc(func(context.Context, string) (identity.AccountStatus, error) { return status, nil }), Media: mediaFunc(func(ctx context.Context, _ string, _ wire.ReadyRequest) (wire.ReadyAsset, error) {
		close(entered)
		<-ctx.Done()
		return wire.ReadyAsset{}, ctx.Err()
	})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- service.Run(ctx, job) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("read did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || repo.applied != nil {
			t.Fatal("cancelled outcome applied", err)
		}
	case <-time.After(time.Second):
		t.Fatal("physical read ignored cancellation")
	}
}

func TestReadyNotificationRejectsPrivateOrAmbiguousPayload(t *testing.T) {
	job, fence, _, _ := refreshFixture(t)
	var notice Notice
	if err := json.Unmarshal(job.Payload, &notice); err != nil {
		t.Fatal(err)
	}
	event := events.Envelope{ID: notice.EventID, Type: "media.asset.ready.v1", Producer: "media", AggregateType: "asset", AggregateID: fence.AssetID, OwnerID: fence.OwnerID, Generation: notice.Generation, AggregateVersion: notice.Revision, RecoveryEpoch: fence.RecoveryEpoch, SchemaVersion: 1, OccurredAt: time.Now(), Data: json.RawMessage(`{"asset_id":"` + fence.AssetID + `","state":"READY"}`)}
	if got, err := FromEvent(event); err != nil || got != notice {
		t.Fatal(got, err)
	}
	cases := map[string]func(*events.Envelope){
		"private-data": func(e *events.Envelope) {
			e.Data = json.RawMessage(`{"asset_id":"` + fence.AssetID + `","state":"READY","filename":"private.png"}`)
		},
		"wrong-asset": func(e *events.Envelope) { e.AggregateID = uuid.NewString() },
		"non-ready": func(e *events.Envelope) {
			e.Data = json.RawMessage(`{"asset_id":"` + fence.AssetID + `","state":"PROCESSING"}`)
		},
		"wrong-producer":   func(e *events.Envelope) { e.Producer = "memories" },
		"wrong-type":       func(e *events.Envelope) { e.Type = "media.asset.failed.v1" },
		"wrong-aggregate":  func(e *events.Envelope) { e.AggregateType = "memory" },
		"missing-epoch":    func(e *events.Envelope) { e.RecoveryEpoch = "" },
		"missing-revision": func(e *events.Envelope) { e.AggregateVersion = 0 },
		"multiple-values":  func(e *events.Envelope) { e.Data = append(e.Data, []byte(" {}")...) },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			changed := event
			change(&changed)
			if _, err := FromEvent(changed); err == nil {
				t.Fatal("unsupported envelope accepted")
			}
		})
	}
	if _, err := FromJob(job); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*jobs.Job){
		func(j *jobs.Job) { j.OwnerID = "" },
		func(j *jobs.Job) { j.Generation++ },
		func(j *jobs.Job) { j.Payload = append(j.Payload, []byte(" {}")...) },
		func(j *jobs.Job) { j.Kind = "other" },
	} {
		changed := job
		change(&changed)
		if _, err := FromJob(changed); err == nil {
			t.Fatal("unfenced job accepted")
		}
	}
}
