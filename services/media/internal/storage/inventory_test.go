package storage

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestInventoryManifestRejectsAmbiguousOrUnboundedPages(t *testing.T) {
	page := InventoryPage{Kind: "OBJECTS", Lease: uuid.NewString(), Epoch: uuid.NewString(), Cursor: "previous"}
	if !page.ValidClaim(page.Epoch) || !page.ValidContents(nil, "") || !page.ValidContents([]InventoryItem{{Key: "valid/ключ"}}, "next") {
		t.Fatal("valid manifest rejected")
	}
	for _, items := range [][]InventoryItem{{{Key: ""}}, {{Key: "nul\x00key"}}, {{Key: strings.Repeat("a", 1025)}}, {{Key: "key", MultipartID: "part"}}, {{Key: string([]byte{0xff})}}} {
		if page.ValidContents(items, "next") {
			t.Fatal("invalid object manifest accepted", items)
		}
	}
	if page.ValidContents(nil, "previous") {
		t.Fatal("non-progressing provider cursor accepted")
	}
	items := make([]InventoryItem, InventoryObjectLimit+1)
	for i := range items {
		items[i].Key = "key"
	}
	if page.ValidContents(items, "next") {
		t.Fatal("oversized object page accepted")
	}
	page.Kind = "MULTIPARTS"
	if page.ValidContents([]InventoryItem{{Key: "key"}}, "") || !page.ValidContents([]InventoryItem{{Key: "key", MultipartID: "opaque-id"}}, "") {
		t.Fatal("multipart identity not enforced")
	}
	page.Kind = "invalid"
	if page.ValidClaim(page.Epoch) || page.ValidContents(nil, "") {
		t.Fatal("unknown inventory kind accepted")
	}
}
