package storage

import (
	"strings"
	"unicode/utf8"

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
		if item.Key == "" || len(item.Key) > 1024 || !utf8.ValidString(item.Key) ||
			strings.ContainsRune(item.Key, 0) ||
			(p.Kind == "OBJECTS" && item.MultipartID != "") ||
			(p.Kind == "MULTIPARTS" && item.MultipartID == "") {
			return false
		}
	}
	return true
}
