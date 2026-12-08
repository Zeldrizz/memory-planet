package postgres

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
)

func TestDurableMaterialInputSeparatesOmittedAndClearedText(t *testing.T) {
	asset := uuid.NewString()
	scope := "PATCH /api/v1/media/" + asset
	empty := ""
	for _, caption := range []*string{nil, &empty} {
		data := ownerCommandData{Kind: "UPDATE_MEDIA", ID: asset, Version: 2,
			Material: &ownerMaterialData{Caption: cloneMaterialString(caption)}}
		encoded, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		var restored ownerCommandData
		if decodeOwnerJSON(encoded, &restored) != nil || restored.validate(scope) != nil || (restored.Material.Caption == nil) != (caption == nil) {
			t.Fatal("worker restart confused omission and explicit clearing", string(encoded))
		}
	}
	caption := "Admitted text"
	data := ownerMaterialData{Caption: cloneMaterialString(&caption)}
	caption = "Changed by caller"
	if *data.Caption != "Admitted text" {
		t.Fatal("caller retained a mutable alias to an admitted value")
	}
}

func TestDurableMaterialInputBindsOperationAndResource(t *testing.T) {
	asset := uuid.NewString()
	path := "/api/v1/media/" + asset
	bases := []struct {
		data  ownerCommandData
		scope string
	}{
		{ownerCommandData{Kind: "UPDATE_MEDIA", ID: asset, Version: 1, Material: &ownerMaterialData{}}, "PATCH " + path},
		{ownerCommandData{Kind: "DELETE_MEDIA", ID: asset, Version: 1, Material: &ownerMaterialData{}}, "DELETE " + path},
		{ownerCommandData{Kind: "RETRY_MEDIA", ID: asset, Version: 1, Material: &ownerMaterialData{}}, "POST " + path + "/retry"},
		{ownerCommandData{Kind: "REPROCESS_MEDIA", ID: asset, Version: 1, Material: &ownerMaterialData{}}, "POST " + path + "/reprocess"},
		{ownerCommandData{Kind: "ADMIT_ECONOMY", ID: asset, Version: 1, Material: &ownerMaterialData{VariantID: uuid.NewString()}}, "POST " + path + "/economy"},
		{ownerCommandData{Kind: "ADMIT_ECONOMY", ID: asset, Version: 1, Material: &ownerMaterialData{Cancel: true}}, "DELETE " + path + "/economy"},
	}
	for _, base := range bases {
		if err := base.data.validate(base.scope); err != nil {
			t.Fatal("valid material command rejected", base.data.Kind, err)
		}
		for _, change := range []func(*ownerCommandData){
			func(d *ownerCommandData) { d.ID = uuid.NewString() },
			func(d *ownerCommandData) { d.Version = 0 },
			func(d *ownerCommandData) { d.Input = &memory.Input{} },
			func(d *ownerCommandData) { d.Library = &ownerLibraryData{Kind: library.Tag} },
			func(d *ownerCommandData) { d.Upload = &ownerUploadData{} },
			func(d *ownerCommandData) { d.Material.Cancel = !d.Material.Cancel },
			func(d *ownerCommandData) { d.Patch = json.RawMessage(`{"body_markdown":"Injected"}`) },
		} {
			data := base.data
			input := *base.data.Material
			data.Material = &input
			change(&data)
			if data.validate(base.scope) == nil {
				t.Fatal("altered or ambiguous action accepted", base.data.Kind, data)
			}
		}
	}
}

func TestMetadataCommandCannotWriteUnrelatedFields(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	fence := wire.Fence{OwnerID: owner, MemoryID: id, UploadID: uuid.NewString(), AssetID: uuid.NewString(),
		RecoveryEpoch: uuid.NewString(), OwnerGeneration: 1, MemoryGeneration: 1, AssetGeneration: 1}
	data := ownerCommandData{Kind: "APPLY_MEDIA_METADATA", ID: id, Version: 3,
		Patch:    json.RawMessage(`{"location":{"lon":69.2,"lat":41.3,"source":"EXIF_ACCEPTED"}}`),
		Material: &ownerMaterialData{Source: &ownerMetadataSource{Fence: fence, Version: 2}}}
	scope := "POST /api/v1/memories/" + id + "/apply-metadata"
	if err := data.validate(scope); err != nil {
		t.Fatal(err)
	}
	for _, patch := range []string{`{"title":"Overwrite"}`, `{"location":null}`, `{"capture_time":null}`, `{"collection_ids":[]}`} {
		changed := data
		changed.Patch = json.RawMessage(patch)
		if changed.validate(scope) == nil {
			t.Fatal("metadata command escaped its accepted fields", patch)
		}
	}
}
