package witness

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

func TestReceiptIndexRejectsConflictsAndUntrustedDuplicates(t *testing.T) {
	index, err := newReceiptIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	receipt := wire.Receipt{ID: uuid.NewString(), Reference: strings.Repeat("a", 64)}
	if err := index.insert(t.Context(), []wire.Receipt{receipt}, false); err != nil {
		t.Fatal(err)
	}
	if err := index.insert(t.Context(), []wire.Receipt{receipt}, false); !errors.Is(err, ErrCorrupt) {
		t.Fatal("duplicate checkpoint entry accepted", err)
	}
	if err := index.insert(t.Context(), []wire.Receipt{receipt}, true); err != nil {
		t.Fatal("idempotent transport replay rejected", err)
	}
	changed := receipt
	changed.Reference = strings.Repeat("b", 64)
	if err := index.insert(t.Context(), []wire.Receipt{changed}, true); !errors.Is(err, ErrCorrupt) {
		t.Fatal("immutable UUID changed its digest", err)
	}
	summary, err := index.summary(t.Context())
	raw, _ := wire.ReceiptBytes(receipt)
	digest, _ := hex.DecodeString(wire.HexHash(raw[:]))
	if err != nil || summary != summaryFromDigest(digest, 1) {
		t.Fatal("replay changed receipt root", summary, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := index.insert(canceled, []wire.Receipt{receipt}, true); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled batch mutated index", err)
	}
}

func TestCheckpointModelRejectsCountAndPrefixForgery(t *testing.T) {
	config := Config{LedgerID: uuid.NewString(), Partitions: 1}
	emptyDigest, _ := hex.DecodeString(wire.HexHash(nil))
	head := Head{Version: 1, LedgerID: config.LedgerID, Partition: 0, Epoch: 1, Site: "local", Phase: "OPEN", Tail: zeroHash}
	good := checkpoint{Version: 1, LedgerID: config.LedgerID, Heads: []Head{head}, Summary: summaryFromDigest(emptyDigest, 0), Chunks: make([]checkpointChunk, 0)}
	if err := good.validate(config); err != nil {
		t.Fatal(err)
	}
	bad := good
	bad.Summary.Count = 1
	if bad.validate(config) == nil {
		t.Fatal("declared count manufactured an absent receipt")
	}
	bad = good
	bad.Summary.SnapshotID = uuid.NewString()
	if bad.validate(config) == nil {
		t.Fatal("snapshot UUID unrelated to digest accepted")
	}
	later := head
	later.Sequence = 1
	later.Tail = strings.Repeat("a", 64)
	later.LastID = uuid.NewString()
	later.LastReference = strings.Repeat("b", 64)
	if !precedes([]Head{head}, []Head{later}) || precedes([]Head{later}, []Head{head}) {
		t.Fatal("checkpoint sequence reversed")
	}
	fork := later
	fork.Tail = strings.Repeat("c", 64)
	if precedes([]Head{fork}, []Head{later}) {
		t.Fatal("equal sequence hid a different chain")
	}
}
