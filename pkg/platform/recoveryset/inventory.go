package recoveryset

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
)

// InventoryRecord is one line in the export of closed Media primaries. A shard
// header opens its objects, and a footer closes it, even when it is empty.
// Evidence verification uses signed metadata; it never fetches S3 objects.
type InventoryRecord struct {
	Kind   string       `json:"kind"`
	Header *MediaHeader `json:"header,omitempty"`
	Object *MediaObject `json:"object,omitempty"`
	Totals *MediaTotals `json:"totals,omitempty"`
}

type MediaHeader struct {
	SetID       string `json:"set_id"`
	SourceEpoch string `json:"source_epoch"`
	ReplicaID   string `json:"replica_id"`
	ShardID     string `json:"shard_id"`
	DatabaseID  string `json:"database_id"`
	Source      string `json:"source_bucket"`
	Replica     string `json:"replica_bucket"`
}

type MediaObject struct {
	BlobID    string `json:"blob_id"`
	VersionID string `json:"version_id"`
	SHA256    string `json:"sha256"`
	Bytes     uint64 `json:"bytes"`
}

type MediaTotals struct {
	Count uint64 `json:"count"`
	Bytes uint64 `json:"bytes"`
}

func (o MediaObject) Valid() bool {
	return validUUID(o.BlobID) && o.Bytes > 0 && digestPattern.MatchString(o.SHA256) &&
		o.VersionID != "" && o.VersionID != "null" && len(o.VersionID) <= 1024 &&
		!strings.ContainsAny(o.VersionID, "\x00\r\n")
}

func (t *MediaTotals) Add(other MediaTotals) bool {
	if other.Count > math.MaxUint64-t.Count || other.Bytes > math.MaxUint64-t.Bytes {
		return false
	}
	t.Count += other.Count
	t.Bytes += other.Bytes
	return true
}

// VerifyMediaInventory checks the line order, receipts, totals and exact shard
// membership in a single pass with bounded memory. The object key in S3 is
// restore/<replica_id>/blobs/<blob_id>, independent of the manifest set ID.
func (m Manifest) VerifyMediaInventory(ctx context.Context, input io.Reader) error {
	if len(m.Objects.Sections) != 0 {
		return fmt.Errorf("%w: sharded inventory is verified per section", ErrManifest)
	}
	return m.walkInventory(ctx, input, m.mediaShards(), MediaTotals{Count: m.Objects.Count, Bytes: m.Objects.TotalBytes}, nil)
}

func (m Manifest) mediaShards() []Shard {
	var media []Shard
	for _, database := range m.Databases {
		if database.Shard.Service == "media" {
			media = append(media, database.Shard)
		}
	}
	return media
}

func (m Manifest) validMediaEvidence(prefix string) bool {
	if len(m.Objects.Sections) == 0 {
		return m.Objects.Inventory.valid(prefix)
	}
	media := m.mediaShards()
	if m.Objects.Inventory != (Object{}) || len(media) != len(m.Objects.Sections) {
		return false
	}
	var total MediaTotals
	for i, entry := range m.Objects.Sections {
		shard := media[i]
		if entry.Shard != shard || !entry.File.valid(prefix+shard.ID+"/") ||
			(entry.Total.Count == 0) != (entry.Total.Bytes == 0) || !total.Add(entry.Total) {
			return false
		}
	}
	return total == (MediaTotals{Count: m.Objects.Count, Bytes: m.Objects.TotalBytes})
}

func (m Manifest) walkInventory(ctx context.Context, input io.Reader, media []Shard, want MediaTotals, visit func(MediaObject) error) error {
	if len(media) == 0 {
		return fmt.Errorf("%w: inventory has no expected Media primary", ErrManifest)
	}
	reader := bufio.NewScanner(input)
	reader.Buffer(make([]byte, 4096), 8192)
	var shard int
	var opened bool
	var lastBlob string
	var local, all MediaTotals
	for reader.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var entry InventoryRecord
		line := reader.Bytes()
		if json.Unmarshal(line, &entry) != nil {
			return fmt.Errorf("%w: invalid inventory record", ErrManifest)
		}
		// The exporter emits canonical compact JSON. This also rejects unknown,
		// repeated or ambiguously spelled fields without a second parser.
		canonical, err := json.Marshal(entry)
		if err != nil || !bytes.Equal(canonical, line) {
			return fmt.Errorf("%w: ambiguous inventory record", ErrManifest)
		}
		valid := false
		switch entry.Kind {
		case "header":
			if !opened && shard < len(media) && entry.Header != nil && entry.Object == nil && entry.Totals == nil {
				want := MediaHeader{
					SetID: m.ID, SourceEpoch: m.SourceEpoch, ReplicaID: m.Objects.ReplicaID,
					ShardID: media[shard].ID, DatabaseID: media[shard].DatabaseID,
					Source: m.Objects.SourceBucket, Replica: m.Objects.ReplicaBucket,
				}
				valid = *entry.Header == want
				opened, lastBlob, local = valid, "", MediaTotals{}
			}
		case "object":
			if opened && entry.Object != nil && entry.Header == nil && entry.Totals == nil &&
				entry.Object.Valid() && entry.Object.BlobID > lastBlob {
				valid = local.Add(MediaTotals{Count: 1, Bytes: entry.Object.Bytes})
				lastBlob = entry.Object.BlobID
				if valid && visit != nil {
					if err := visit(*entry.Object); err != nil {
						return err
					}
				}
			}
		case "end":
			if opened && entry.Totals != nil && entry.Header == nil && entry.Object == nil &&
				*entry.Totals == local {
				valid = all.Add(local)
				opened = false
				shard++
			}
		}
		if !valid {
			return fmt.Errorf("%w: inventory order, binding or receipt differs", ErrManifest)
		}
	}
	if err := reader.Err(); err != nil {
		return err
	}
	if opened || shard != len(media) || all != want {
		return fmt.Errorf("%w: incomplete Media inventory", ErrManifest)
	}
	return ctx.Err()
}
