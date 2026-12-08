package postgres

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/library"
)

func TestDurableLibraryInputPreservesMemberIntent(t *testing.T) {
	for _, empty := range []bool{false, true} {
		in := library.Input{Title: "Album"}
		if empty {
			in.Members = []library.Member{}
		}
		command := ownerCommandData{Kind: "CREATE_LIBRARY", Library: &ownerLibraryData{Kind: library.Collection, Input: cloneLibraryInput(in)}}
		if err := command.validate("POST /api/v1/collections"); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		var restored ownerCommandData
		if err = decodeOwnerJSON(raw, &restored); err != nil || (restored.Library.Input.Members != nil) != empty {
			t.Fatal("omitted and cleared members became indistinguishable", string(raw), err)
		}
	}
	in := library.Input{Title: "Album", Members: []library.Member{{UserID: uuid.NewString()}}}
	copy := cloneLibraryInput(in)
	if err := copy.Validate(library.Collection); err != nil || in.Members[0].Role != "" || copy.Members[0].Role != "viewer" {
		t.Fatal("validation changed the caller's member list", in, copy, err)
	}
}

func TestDurableLibraryRejectsWrongVariantOrScope(t *testing.T) {
	id, memoryID := uuid.NewString(), uuid.NewString()
	cases := []struct {
		data  ownerCommandData
		scope string
	}{
		{ownerCommandData{Kind: "CREATE_MEMORY", Library: &ownerLibraryData{Kind: library.Tag}}, "POST /api/v1/memories"},
		{ownerCommandData{Kind: "CREATE_LIBRARY", Library: &ownerLibraryData{Kind: "app.subjects", Input: &library.Input{Name: "Tag"}}}, "POST /api/v1/tags"},
		{ownerCommandData{Kind: "CREATE_LIBRARY", Library: &ownerLibraryData{Kind: library.Tag, Input: &library.Input{Name: "Tag"}}}, "POST /api/v1/collections"},
		{ownerCommandData{Kind: "DELETE_LIBRARY", ID: id, Version: 1, Library: &ownerLibraryData{Kind: library.Tag, Destination: uuid.NewString()}}, "DELETE /api/v1/tags/" + id},
		{ownerCommandData{Kind: "DELETE_LIBRARY", ID: id, Version: 1, Library: &ownerLibraryData{Kind: library.Category}}, "DELETE /api/v1/access-categories/" + id},
		{ownerCommandData{Kind: "REPLACE_GRANTS", ID: id, Version: 1, Library: &ownerLibraryData{Kind: library.Group}}, "PUT /api/v1/audience-groups/" + id + "/grants"},
		{ownerCommandData{Kind: "SET_COLLECTION_MEMORY", ID: id, Version: 1, Library: &ownerLibraryData{Kind: library.Collection, MemoryID: memoryID, Add: true}}, "DELETE /api/v1/collections/" + id + "/memories/" + memoryID},
	}
	for _, test := range cases {
		if err := test.data.validate(test.scope); err == nil {
			t.Fatal("inconsistent durable command accepted", test.data.Kind, test.scope)
		}
	}
	var input ownerCommandData
	if err := decodeOwnerJSON([]byte(`{"kind":"CREATE_LIBRARY","library":{"kind":"tag","sql":"DROP TABLE app.subjects"}}`), &input); err == nil {
		t.Fatal("unknown executable field accepted")
	}
}
