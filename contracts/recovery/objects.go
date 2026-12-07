// Package recovery contains offline operator wire formats, never public API DTOs.
package recovery

import (
	"regexp"
	"strings"

	"github.com/google/uuid"
)

type StorageTarget struct {
	RestoreID    string `json:"restore_id"`
	SourceBucket string `json:"source_bucket"`
	TargetBucket string `json:"target_bucket"`
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func (t StorageTarget) Valid() bool {
	id, err := uuid.Parse(t.RestoreID)
	return err == nil && id != uuid.Nil && id.String() == t.RestoreID && t.SourceBucket != t.TargetBucket &&
		bucketName.MatchString(t.SourceBucket) && bucketName.MatchString(t.TargetBucket) &&
		!strings.Contains(t.TargetBucket, "..")
}
func (t StorageTarget) Key(blobID string) string {
	return "restore/" + t.RestoreID + "/blobs/" + blobID
}

// OwnsKey accepts the first immutable key or a fresh, independently fenced
// attempt. Abandoned attempt keys are never reused by a later writer.
func (t StorageTarget) OwnsKey(blobID, key string) bool {
	if key == t.Key(blobID) {
		return true
	}
	prefix := t.Key(blobID) + "/attempts/"
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	raw := strings.TrimPrefix(key, prefix)
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}

type Object struct {
	BlobID    string `json:"blob_id"`
	SourceKey string `json:"source_key"`
	TargetKey string `json:"target_key"`
	Bytes     int64  `json:"bytes"`
	SHA256    string `json:"sha256"`
}
type ObjectPage struct {
	Storage StorageTarget `json:"storage"`
	Items   []Object      `json:"items"`
	Next    string        `json:"next,omitempty"`
}

// ObjectReceipt is written only by the isolated operator after GET/hash of the
// destination, not merely a successful PUT, HEAD or multipart ETag.
type ObjectReceipt struct {
	BlobID    string `json:"blob_id"`
	TargetKey string `json:"target_key"`
	Bytes     int64  `json:"bytes"`
	SHA256    string `json:"sha256"`
}

// ObjectDeletion binds a durable deletion claim to exact destination bytes.
type ObjectDeletion struct {
	BlobID    string `json:"blob_id"`
	TargetKey string `json:"target_key"`
	Token     string `json:"token"`
	Bytes     int64  `json:"bytes"`
	SHA256    string `json:"sha256"`
}

// StorageCommand is an offline pipe into the owning Media executable. Snapshot
// binds the encrypted recovery set selected by the coordinator to this target.
type StorageCommand struct {
	Quiescence    *WriteQuiescence `json:"quiescence,omitempty"`
	Deletion      *ObjectDeletion  `json:"deletion,omitempty"`
	Action        string           `json:"action"`
	SnapshotID    string           `json:"snapshot_id"`
	SnapshotEpoch int64            `json:"snapshot_epoch"`
	Storage       StorageTarget    `json:"storage"`
	After         string           `json:"after,omitempty"`
	Item          *Object          `json:"item,omitempty"`
	Receipts      []ObjectReceipt  `json:"receipts,omitempty"`
}
type StorageResult struct {
	Cut               *WriteCut       `json:"cut,omitempty"`
	Deletion          *ObjectDeletion `json:"deletion,omitempty"`
	Page              *ObjectPage     `json:"page,omitempty"`
	Item              *Object         `json:"item,omitempty"`
	Claimed           bool            `json:"claimed"`
	Complete          bool            `json:"complete"`
	ApplicationOpened bool            `json:"application_opened"`
}
