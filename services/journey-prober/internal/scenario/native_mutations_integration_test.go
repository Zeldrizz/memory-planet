package scenario

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

func TestNativeMutationJourneys(t *testing.T) {
	path := os.Getenv("MP_JOURNEY_MUTATION_INTEGRATION")
	if path == "" {
		t.Skip("requires owned actual services")
	}
	var input struct {
		Origin  string                `json:"origin"`
		Objects []string              `json:"object_origins"`
		Owner   publicapi.Credentials `json:"credentials"`
		Reader  publicapi.Credentials `json:"reader_credentials"`
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal("cannot read private fixture")
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || info.Size() > 16<<10 || info.Mode().Perm()&0077 != 0 {
		t.Fatal("unsafe native fixture")
	}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil {
		t.Fatal("invalid native fixture")
	}
	makeClient := func(credentials publicapi.Credentials) *publicapi.Client {
		c, err := publicapi.New(publicapi.Options{Origin: input.Origin, ObjectOrigins: input.Objects, Credentials: credentials})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	owner, reader := makeClient(input.Owner), makeClient(input.Reader)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	for _, c := range []*publicapi.Client{owner, reader} {
		if err = c.Authenticate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	baseline, private := nativeBaseline(t, ctx, owner)
	node := func(path, name string) string {
		var row struct {
			ID string `json:"id"`
		}
		if _, err := owner.JSON(ctx, "POST", path, map[string]string{"name": name}, &row, publicapi.Call{Key: uuid.NewString(), Want: []int{201}}); err != nil || !validID(row.ID) {
			t.Fatal("control node preparation failed", err)
		}
		return row.ID
	}
	fixture := MutationFixture{Version: 1, Namespace: baseline.Namespace, OwnerID: owner.UserID(), ReaderID: reader.UserID(), PrivateCategoryID: private}
	fixture.TagID = node("/api/v1/tags", "Mutation probe "+fixture.Namespace)
	fixture.AccessCategoryID = node("/api/v1/access-categories", "Access probe "+fixture.Namespace)
	fixture.GroupID = node("/api/v1/audience-groups", "Probe reader "+fixture.Namespace)
	groupPath := "/api/v1/audience-groups/" + fixture.GroupID
	meta, err := owner.JSON(ctx, "GET", groupPath, nil, nil, publicapi.Call{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = owner.JSON(ctx, "PUT", groupPath+"/members/"+reader.UserID(), nil, nil, publicapi.Call{Key: uuid.NewString(), ETag: meta.ETag}); err != nil {
		t.Fatal("reader membership failed", err)
	}
	fixture.AccessRecord = Record{Title: "Access probe " + fixture.Namespace, Body: "Saved access control record.", Point: baseline.Records[0].Point}
	var control memoryCard
	meta, err = owner.JSON(ctx, "POST", "/api/v1/memories", map[string]any{"title": fixture.AccessRecord.Title, "body_markdown": fixture.AccessRecord.Body, "category_id": fixture.AccessCategoryID, "tag_ids": []string{}, "collection_ids": []string{}, "capture_time": nil, "location": map[string]any{"lon": fixture.AccessRecord.Point.Lon, "lat": fixture.AccessRecord.Point.Lat, "source": "MANUAL"}}, &control, publicapi.Call{Key: uuid.NewString(), Want: []int{201}})
	if err != nil || !validID(control.ID) {
		t.Fatal("access record preparation failed", err)
	}
	fixture.AccessRecord.ID = control.ID
	if _, err = owner.JSON(ctx, "POST", "/api/v1/memories/"+control.ID+"/publish?owner_id="+owner.UserID(), nil, &control, publicapi.Call{Key: uuid.NewString(), ETag: meta.ETag}); err != nil {
		t.Fatal(err)
	}
	reads, err := NewReads(owner, baseline)
	if err != nil {
		t.Fatal(err)
	}
	for _, which := range []journey.Scenario{journey.Globe, journey.List, journey.Card} {
		if _, err = reads.Run(ctx, which); err != nil {
			t.Fatal("saved read failed", which, err)
		}
	}
	statePath := filepath.Join(t.TempDir(), "mutations.db")
	cycles, err := OpenMutations(statePath, owner, reader, baseline, fixture)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cycles.Close() }()
	var polls, cleanupUnavailable uint32
	for _, which := range []journey.Scenario{journey.Publish, journey.Upload, journey.Access} {
		outcome, err := cycles.Run(ctx, which, journey.SlotStart(time.Now()))
		if err != nil || !outcome.Success || !outcome.Measured || outcome.Elapsed <= 0 {
			t.Fatal("real mutation failed", which, err)
		}
		polls += outcome.StatusPolls
		// Reopen the actual disk state before any cleanup. No in-memory continuation
		// or private SQL is needed to find and close the completed operation.
		if err = cycles.Close(); err != nil {
			t.Fatal(err)
		}
		cycles, err = OpenMutations(statePath, owner, reader, baseline, fixture)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = cycles.Run(ctx, which, journey.SlotStart(time.Now())); !errors.Is(err, pending.ErrPending) {
			t.Fatal("restart admitted duplicate action", which, err)
		}
		deadline := time.Now().Add(35 * time.Second)
		for {
			closed, err := cycles.Reconcile(ctx, which)
			if err == nil {
				if closed == nil || !closed.Closed || closed.Outcome == nil || *closed.Outcome != outcome {
					t.Fatal("recovery changed outcome", which)
				}
				// Calendar consumption precedes Release in the continuous runner. Here the
				// exact outcome is asserted before discarding this owned fixture plan.
				if err = cycles.Release(*closed); err != nil {
					t.Fatal(err)
				}
				break
			}
			var failure *publicapi.Error
			unavailable := errors.As(err, &failure) && failure.Kind == publicapi.Status && failure.Status == 503
			if unavailable {
				cleanupUnavailable++
			}
			if !errors.Is(err, pending.ErrPending) && !unavailable {
				t.Fatal("real cleanup failed", which, err)
			}
			if time.Now().After(deadline) {
				t.Fatal("real cleanup deadline", which, err)
			}
			select {
			case <-ctx.Done():
				t.Fatal("native mutation deadline")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	quota, err := cycles.quota(ctx)
	if err != nil || quota != (pending.Quota{}) {
		t.Fatal("mutation left physical quota", err)
	}
	if _, err = reader.JSON(ctx, "GET", cycles.memoryPath(fixture.AccessRecord.ID), nil, nil, publicapi.Call{Want: []int{404}}); err != nil {
		t.Fatal("reader remained authorized", err)
	}
	nativeRuntime(t, ctx, input.Origin, input.Objects, input.Owner, input.Reader, baseline, fixture)
	proof, _ := json.Marshal(map[string]any{"read_journeys": 3, "mutation_journeys": 3, "reopened_cycles": 3, "file_bytes": len(cycles.payload), "quota_restored": true, "access_revoked": true, "status_polls": polls, "cleanup_unavailable_reads": cleanupUnavailable, "daemon_slots_observed": 2, "annual_history_reopened": true, "daemon_restarted": true})
	fmt.Fprintln(os.Stdout, string(proof))
}
