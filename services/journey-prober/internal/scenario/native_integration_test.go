package scenario

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

// Invoked only by the owned full-process fixture. Every record is created and
// published through the real public API; no SQL or delegated token is injected.
func TestNativeReadJourneys(t *testing.T) {
	path := os.Getenv("MP_JOURNEY_HTTP_INTEGRATION")
	if path == "" {
		t.Skip("requires the disposable full-process fixture")
	}
	var input struct {
		Origin      string                `json:"origin"`
		Objects     []string              `json:"object_origins"`
		Credentials publicapi.Credentials `json:"credentials"`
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
	client, err := publicapi.New(publicapi.Options{Origin: input.Origin, ObjectOrigins: input.Objects, Credentials: input.Credentials})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	baseline, _ := nativeBaseline(t, ctx, client)
	reads, err := NewReads(client, baseline)
	if err != nil {
		t.Fatal(err)
	}
	for _, which := range []journey.Scenario{journey.Globe, journey.List, journey.Card} {
		if elapsed, err := reads.Run(ctx, which); err != nil || elapsed <= 0 {
			t.Fatal("real read journey failed", which, err)
		}
	}
	// An actual missing baseline record must fail all relevant observations;
	// probes must not automatically recreate it and disguise the data loss.
	path = "/api/v1/memories/" + baseline.Records[0].ID + "?owner_id=" + baseline.OwnerID
	meta, err := client.JSON(ctx, "GET", path, nil, nil, publicapi.Call{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.JSON(ctx, "DELETE", path, nil, nil, publicapi.Call{Key: uuid.NewString(), ETag: meta.ETag, Want: []int{200, 202}}); err != nil {
		t.Fatal("owned loss scenario failed", err)
	}
	for _, which := range []journey.Scenario{journey.Globe, journey.List} {
		if _, err = reads.Run(ctx, which); !errors.Is(err, ErrResponse) {
			t.Fatal("missing baseline was not detected in data", which, err)
		}
	}
	_, err = reads.Run(ctx, journey.Card)
	var failure *publicapi.Error
	if !errors.As(err, &failure) || failure.Kind != publicapi.Status || failure.Status != 404 {
		t.Fatal("missing saved card was not detected", err)
	}
	fmt.Fprintln(os.Stdout, `{"baseline_records":50,"read_journeys":3,"baseline_loss_detected":3}`)
}

func nativeBaseline(t *testing.T, ctx context.Context, client *publicapi.Client) (Baseline, string) {
	t.Helper()
	var err error
	var categories struct {
		Items []struct {
			ID      string `json:"id"`
			Private bool   `json:"is_private_system"`
		} `json:"items"`
	}
	if _, err = client.JSON(ctx, "GET", "/api/v1/access-categories", nil, &categories, publicapi.Call{}); err != nil {
		t.Fatal(err)
	}
	category := ""
	for _, row := range categories.Items {
		if row.Private {
			category = row.ID
			break
		}
	}
	if !validID(category) {
		t.Fatal("missing private category")
	}
	baseline := sampleBaseline()
	baseline.OwnerID = client.UserID()
	var tag struct {
		ID string `json:"id"`
	}
	if _, err = client.JSON(ctx, "POST", "/api/v1/tags", map[string]string{"name": "Read probe " + baseline.Namespace}, &tag, publicapi.Call{Key: uuid.NewString(), Want: []int{201}}); err != nil || !validID(tag.ID) {
		t.Fatal("cannot prepare baseline tag", err)
	}
	baseline.TagID = tag.ID
	for i := range baseline.Records {
		record := &baseline.Records[i]
		var created struct {
			ID    string `json:"id"`
			Owner string `json:"owner_id"`
			State string `json:"state"`
		}
		meta, err := client.JSON(ctx, "POST", "/api/v1/memories", map[string]any{
			"title": record.Title, "body_markdown": record.Body, "category_id": category, "tag_ids": []string{tag.ID}, "collection_ids": []string{},
			"location": map[string]any{"lon": record.Point.Lon, "lat": record.Point.Lat, "source": "MANUAL"}, "capture_time": nil}, &created, publicapi.Call{Key: uuid.NewString(), Want: []int{201}})
		if err != nil || !validID(created.ID) || created.Owner != baseline.OwnerID || created.State != "DRAFT" || meta.ETag == "" {
			t.Fatal("native draft preparation failed", i, err)
		}
		record.ID = created.ID
		if _, err = client.JSON(ctx, "POST", "/api/v1/memories/"+record.ID+"/publish?owner_id="+baseline.OwnerID, nil, &created, publicapi.Call{Key: uuid.NewString(), ETag: meta.ETag}); err != nil || created.State != "PUBLISHED" {
			t.Fatal("native publication failed", i, err)
		}
	}
	return baseline, category
}
