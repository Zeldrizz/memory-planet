package recoveryset

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestMediaInventoryRejectsMixedOrIncompleteCuts(t *testing.T) {
	m, _, _ := exampleSet()
	media := m.Databases[3].Shard
	m.Objects.Count, m.Objects.TotalBytes = 1, 128
	header := InventoryRecord{Kind: "header", Header: &MediaHeader{
		SetID: m.ID, SourceEpoch: m.SourceEpoch, ReplicaID: m.Objects.ReplicaID, ShardID: media.ID,
		DatabaseID: media.DatabaseID, Source: m.Objects.SourceBucket, Replica: m.Objects.ReplicaBucket,
	}}
	object := InventoryRecord{Kind: "object", Object: &MediaObject{BlobID: uuid.NewString(), VersionID: "version-1", SHA256: strings.Repeat("a", 64), Bytes: 128}}
	end := InventoryRecord{Kind: "end", Totals: &MediaTotals{Count: 1, Bytes: 128}}
	encode := func(records ...InventoryRecord) []byte {
		var content bytes.Buffer
		for _, record := range records {
			if err := json.NewEncoder(&content).Encode(record); err != nil {
				t.Fatal(err)
			}
		}
		return content.Bytes()
	}
	if err := m.VerifyMediaInventory(t.Context(), bytes.NewReader(encode(header, object, end))); err != nil {
		t.Fatal(err)
	}
	foreign := *header.Header
	foreign.DatabaseID = uuid.NewString()
	for name, data := range map[string][]byte{
		"missing footer":  encode(header, object),
		"duplicate blob":  encode(header, object, object, end),
		"foreign primary": encode(InventoryRecord{Kind: "header", Header: &foreign}, object, end),
		"duplicate field": bytes.Replace(encode(header, object, end), []byte(`"kind":"object"`), []byte(`"kind":"object","kind":"object"`), 1),
		"late item":       encode(header, object, end, object),
	} {
		t.Run(name, func(t *testing.T) {
			if err := m.VerifyMediaInventory(t.Context(), bytes.NewReader(data)); err == nil {
				t.Fatal("inconsistent inventory accepted")
			}
		})
	}
}
