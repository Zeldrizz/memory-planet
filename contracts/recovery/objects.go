// Package recovery contains offline operator wire formats, never public API DTOs.
package recovery

import (
	"encoding/base64"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

type StorageTarget struct {
	RestoreID    string `json:"restore_id"`
	SourceBucket string `json:"source_bucket"`
	TargetBucket string `json:"target_bucket"`
	ReplicaID    string `json:"replica_id,omitempty"`
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func (t StorageTarget) Valid() bool {
	return canonicalUUID(t.RestoreID) && (t.ReplicaID == "" || canonicalUUID(t.ReplicaID) && t.ReplicaID != t.RestoreID) &&
		t.SourceBucket != t.TargetBucket &&
		bucketName.MatchString(t.SourceBucket) && bucketName.MatchString(t.TargetBucket) &&
		!strings.Contains(t.TargetBucket, "..")
}
func (t StorageTarget) Key(blobID string) string {
	prefix := t.RestoreID
	if t.ReplicaID != "" {
		prefix = t.ReplicaID
	}
	return "restore/" + prefix + "/blobs/" + blobID
}

// OwnsKey accepts the first immutable key or a fresh, independently fenced
// attempt. Abandoned attempt keys are never reused by a later writer.
func (t StorageTarget) OwnsKey(blobID, key string) bool {
	if t.ReplicaID != "" {
		location, _, pinned, valid := SplitReplicaKey(key)
		return pinned && valid && location == t.Key(blobID)
	}
	if key == t.Key(blobID) {
		return true
	}
	prefix := t.Key(blobID) + "/attempts/"
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	raw := strings.TrimPrefix(key, prefix)
	return canonicalUUID(raw)
}

func canonicalUUID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}

// ReplicaKey encodes a version pointer in the same internal object-key field
// as existing Media references. It is never sent as a literal S3 object name.
func (t StorageTarget) ReplicaKey(blobID, version string) (string, bool) {
	if t.ReplicaID == "" || !t.Valid() || !canonicalUUID(blobID) || !validReplicaVersion(version) {
		return "", false
	}
	return t.Key(blobID) + "/version/" + base64.RawURLEncoding.EncodeToString([]byte(version)), true
}

func validReplicaVersion(version string) bool {
	return version != "" && version != "null" && len(version) <= 1024 &&
		utf8.ValidString(version) && !strings.ContainsAny(version, "\x00\r\n")
}

// SplitReplicaKey detects our reserved version suffix only in the restore
// namespace. Malformed pointers must fail closed before an S3 operation.
func SplitReplicaKey(locator string) (key, version string, pinned, valid bool) {
	if !strings.HasPrefix(locator, "restore/") {
		return locator, "", false, true
	}
	key, encoded, pinned := strings.Cut(locator, "/version/")
	if !pinned {
		return locator, "", false, true
	}
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[2] != "blobs" || !canonicalUUID(parts[1]) || !canonicalUUID(parts[3]) ||
		len(encoded) > base64.RawURLEncoding.EncodedLen(1024) {
		return "", "", true, false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || !validReplicaVersion(string(raw)) ||
		base64.RawURLEncoding.EncodeToString(raw) != encoded {
		return "", "", true, false
	}
	return key, string(raw), true, true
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
