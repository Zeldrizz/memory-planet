package memory

import (
	"reflect"
	"testing"
)

func TestChangedFieldsDoesNotCopyContentOrClaimUntouchedFields(t *testing.T) {
	before := Input{Title: "A title", Body: "Private description", Location: &Location{Lon: 10, Lat: 20, Source: "MANUAL"}}
	after := before
	if got := ChangedFields(before, after); len(got) != 0 {
		t.Fatal("unchanged input reported edits", got)
	}
	after.Body = "Different private description"
	after.Location = &Location{Lon: 10, Lat: 21, Source: "MANUAL"}
	if got := ChangedFields(before, after); !reflect.DeepEqual(got, []string{"body_markdown", "location"}) {
		t.Fatal("unexpected activity field vocabulary", got)
	}
	before.TagIDs, after.TagIDs = []string{"b", "a"}, []string{"a", "b"}
	after.Body, after.Location = before.Body, before.Location
	if got := ChangedFields(before, after); len(got) != 0 {
		t.Fatal("set ordering was reported as a content change", got)
	}
}
