package storage

import (
	"strings"
	"unicode/utf8"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/upload"
)

// Limits match the bounded S3 listing calls. A page is persisted before any
// destructive I/O; its item position advances only after that item's effect.
const (
	InventoryObjectLimit    = 500
	InventoryMultipartLimit = 200
)

type InventoryItem struct {
	Key         string `json:"key"`
	MultipartID string `json:"multipart_id,omitempty"`
}

type InventoryPage struct {
	Kind, Cursor, Lease, Epoch string
	Items                      []InventoryItem
	Next                       string
	Position                   int
	Loaded                     bool
}

func (p InventoryPage) ValidClaim(epoch string) bool {
	return (p.Kind == "OBJECTS" || p.Kind == "MULTIPARTS") &&
		upload.ValidID(p.Lease) && p.Epoch == epoch
}

func (p InventoryPage) ValidContents(items []InventoryItem, next string) bool {
	limit := InventoryObjectLimit
	if p.Kind == "MULTIPARTS" {
		limit = InventoryMultipartLimit
	} else if p.Kind != "OBJECTS" {
		return false
	}
	if len(items) > limit || (next != "" && next == p.Cursor) {
		return false
	}
	for _, item := range items {
		if !validObjectKey(item.Key) ||
			(p.Kind == "OBJECTS" && item.MultipartID != "") ||
			(p.Kind == "MULTIPARTS" && item.MultipartID == "") {
			return false
		}
	}
	return true
}

// A database lead carries the owner even when a historical object key does not.
// Its fields are rechecked on that owner's primary before any physical effect.
type RetiredObject struct {
	OwnerID, BlobID, Key string
}

func (o RetiredObject) Valid() bool {
	return upload.ValidID(o.OwnerID) && upload.ValidID(o.BlobID) && validObjectKey(o.Key)
}

func validObjectKey(key string) bool {
	if _, _, pinned, valid := wire.SplitReplicaKey(key); pinned {
		return valid
	}
	return key != "" && len(key) <= 1024 && utf8.ValidString(key) && !strings.ContainsRune(key, 0)
}

// ListedObjectOwner extracts only a routing hint. A matching negative SQL row
// and its permanent deletion authority are still required. Historical restore
// keys have no owner; the owner-qualified database inventory handles those.
func ListedObjectOwner(key string) (string, bool) {
	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 3 && (parts[0] == "originals" || parts[0] == "imports" || parts[0] == "exports"):
	case len(parts) == 5 && parts[0] == "variants":
	default:
		return "", false
	}
	for _, part := range parts[1:] {
		if !upload.ValidID(part) {
			return "", false
		}
	}
	return parts[1], true
}
