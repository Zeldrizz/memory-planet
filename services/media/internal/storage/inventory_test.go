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

func TestListedObjectOwnerIsOnlyACanonicalRoutingHint(t *testing.T) {
	owner, object, asset, lease := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, key := range []string{"originals/" + owner + "/" + object, "imports/" + owner + "/" + object, "exports/" + owner + "/" + object, "variants/" + owner + "/" + asset + "/" + lease + "/" + object} {
		if result, ok := ListedObjectOwner(key); !ok || result != owner {
			t.Fatal("valid routing hint", key, result, ok)
		}
	}
	for _, key := range []string{"", "unknown/" + owner + "/" + object, "restore/" + lease + "/blobs/" + object, "restore/" + lease + "/blobs/" + object + "/attempts/" + asset, "/originals/" + owner + "/" + object, "originals/" + strings.ToUpper(owner) + "/" + object, "originals/" + owner + "/..", "variants/" + owner + "/" + asset + "/" + object, "originals/" + owner + "/" + object + "/suffix"} {
		if result, ok := ListedObjectOwner(key); ok || result != "" {
			t.Fatal("untrusted key selected an owner", key, result, ok)
		}
	}
	legacy := RetiredObject{OwnerID: owner, BlobID: object, Key: "restore/" + lease + "/blobs/" + object}
	if !legacy.Valid() {
		t.Fatal("explicit owner lead cannot represent historical key")
	}
	legacy.OwnerID = ""
	if legacy.Valid() {
		t.Fatal("ownerless lead accepted")
	}
}
