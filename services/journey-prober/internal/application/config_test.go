package application

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/scenario"
)

func testFixture() Fixture {
	b := scenario.Baseline{Version: 1, Namespace: uuid.NewString(), OwnerID: uuid.NewString(), TagID: uuid.NewString(), Bounds: scenario.Bounds{West: 69, East: 70, South: 41, North: 42}, Zoom: 13}
	for i := 0; i < scenario.LibraryPageSize; i++ {
		b.Records = append(b.Records, scenario.Record{ID: uuid.NewString(), Title: "saved", Body: "text", Point: scenario.Point{Lon: 69.21, Lat: 41.26}})
	}
	return Fixture{Baseline: b, Mutations: scenario.MutationFixture{
		Version: 1, Namespace: b.Namespace, OwnerID: b.OwnerID, ReaderID: uuid.NewString(), TagID: uuid.NewString(), PrivateCategoryID: uuid.NewString(), AccessCategoryID: uuid.NewString(), GroupID: uuid.NewString(),
		AccessRecord: scenario.Record{ID: uuid.NewString(), Title: "Access probe " + b.Namespace, Body: "saved", Point: b.Records[0].Point},
	}}
}
func TestConfigFilesAreBoundedStrictAndPrivate(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "config.json")
	fixture := filepath.Join(dir, "fixture.json")
	c := Config{Version: 1, Listen: "127.0.0.1:0", Origin: "https://example.test", ObjectOrigins: []string{"https://objects.example.test"}}
	raw, _ := json.Marshal(c)
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	raw, _ = json.Marshal(testFixture())
	if err := os.WriteFile(fixture, raw, 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Load(config, fixture); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(config, 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Load(config, fixture); err == nil {
		t.Fatal("world readable credentials accepted")
	}
	os.Chmod(config, 0600)
	os.WriteFile(config, []byte(`{"unknown":"secret"}`), 0600)
	if _, _, err := Load(config, fixture); err == nil {
		t.Fatal("unknown config accepted")
	}
}
func TestMissingInitializedHistoryIsNotRecreated(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "history")
	if err := checkState(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "mutations.db"), []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkState(dir); err == nil {
		t.Fatal("recreated missing annual history")
	}
	if err := os.WriteFile(filepath.Join(dir, "availability.db"), []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := markState(dir); err != nil {
		t.Fatal(err)
	}
	if err := checkState(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "availability.db")); err != nil {
		t.Fatal(err)
	}
	if err := checkState(dir); err == nil {
		t.Fatal("reset initialized state")
	}
}
