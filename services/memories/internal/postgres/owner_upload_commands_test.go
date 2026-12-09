package postgres

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

func TestDurableUploadRetainsCanonicalInputAndPolicy(t *testing.T) {
	id := uuid.NewString()
	path := "POST /api/v1/memories/" + id + "/uploads"
	data := ownerCommandData{Kind: "START_UPLOAD", ID: id,
		Upload: &ownerUploadData{Input: wire.Input{Filename: "Момент.png", MIME: "image/png", Bytes: 4096}, MaxBytes: 8192}}
	if err := data.validate(path); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	var restored ownerCommandData
	if err = decodeOwnerJSON(encoded, &restored); err != nil || restored.validate(path) != nil || *restored.Upload != *data.Upload {
		t.Fatal("worker restart changed admitted input or policy", restored, err)
	}
	for _, change := range []func(*ownerCommandData){
		func(d *ownerCommandData) { d.ID = uuid.NewString() },
		func(d *ownerCommandData) { d.Kind = "CREATE_MEMORY" },
		func(d *ownerCommandData) { d.Version = 1 },
		func(d *ownerCommandData) { d.Upload.MaxBytes = 0 },
		func(d *ownerCommandData) { d.Upload.MaxBytes = wire.MaxBytes + 1 },
		func(d *ownerCommandData) { d.Upload.Input.Bytes = d.Upload.MaxBytes + 1 },
		func(d *ownerCommandData) { d.Upload.Input.Filename = "  moment.png " },
		func(d *ownerCommandData) { d.Upload.Input.MIME = "image/png; charset=utf-8" },
		func(d *ownerCommandData) { d.Upload.Input.SHA256 = "invalid" },
		func(d *ownerCommandData) { d.Input = &memory.Input{} },
		func(d *ownerCommandData) { d.Library = &ownerLibraryData{Kind: library.Tag} },
		func(d *ownerCommandData) { d.Media = []string{} },
	} {
		changed := data
		upload := *data.Upload
		changed.Upload = &upload
		change(&changed)
		if changed.validate(path) == nil {
			t.Fatal("altered or ambiguous durable input accepted", changed)
		}
	}
}

func TestAdmittedUploadOutcomeKeepsPendingAcrossSerialization(t *testing.T) {
	outcome := successfulOwnerOutcome(memory.Mutation{ID: uuid.NewString(), Status: 201, Pending: true})
	encoded, err := json.Marshal(outcome)
	if err != nil {
		t.Fatal(err)
	}
	var restored ownedOutcome
	if json.Unmarshal(encoded, &restored) != nil || !restored.valid() {
		t.Fatal("admitted outcome could not be restored")
	}
	replay, err := restored.response(true)
	if err != nil || !replay.Pending || !replay.Replayed || replay.Status != 201 || replay.ID != outcome.Result.ID {
		t.Fatal("stored upload admission became a completed browser upload", replay, err)
	}
}

func TestUploadReplayCannotRedirectItsMethodResourceBeforeLookup(t *testing.T) {
	id := uuid.NewString()
	other := uuid.NewString()
	repository := &RoutedCommands{}
	_, err := repository.StartUpload(context.Background(), access.Snapshot{}, id,
		memory.Command{Scope: "POST /api/v1/memories/" + id + "/uploads", PublicRequest: []byte("untrusted")},
		other, wire.Input{}, 0)
	if fault.Code(err) != "invalid_request" {
		t.Fatal("method resource reached replay lookup", err)
	}
}
