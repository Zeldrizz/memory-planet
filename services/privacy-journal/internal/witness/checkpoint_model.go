package witness

import (
	"encoding/hex"
	"math"

	wire "memoryplanet/contracts/privacy"
)

const checkpointChunkBytes = 16 << 20
const checkpointChunkEntries = checkpointChunkBytes / 48
const checkpointDescriptorBytes = 4 << 20

type checkpointChunk struct {
	Hash  string `json:"hash"`
	Count uint64 `json:"count"`
}

type checkpoint struct {
	Version  int                  `json:"version"`
	LedgerID string               `json:"ledger_id"`
	Previous string               `json:"previous,omitempty"`
	Heads    []Head               `json:"heads"`
	Summary  wire.ManifestSummary `json:"summary"`
	Chunks   []checkpointChunk    `json:"chunks"`
}

type CheckpointReceipt struct {
	Reference   string               `json:"reference"`
	HeadsDigest string               `json:"heads_digest"`
	Summary     wire.ManifestSummary `json:"summary"`
}

func (c checkpoint) validate(config Config) error {
	if c.Version != 1 || c.LedgerID != config.LedgerID || len(c.Heads) != config.Partitions || c.Chunks == nil {
		return ErrCorrupt
	}
	if c.Previous != "" && !validHash(c.Previous) {
		return ErrCorrupt
	}
	if !validHash(c.Summary.Digest) {
		return ErrCorrupt
	}
	raw, _ := hex.DecodeString(c.Summary.Digest)
	if summaryFromDigest(raw, c.Summary.Count) != c.Summary {
		return ErrCorrupt
	}
	var slots uint64
	for partition, head := range c.Heads {
		if head.validate(config, partition) != nil || slots > math.MaxUint64-head.Sequence {
			return ErrCorrupt
		}
		slots += head.Sequence
	}
	var count uint64
	for _, chunk := range c.Chunks {
		if !validHash(chunk.Hash) || chunk.Count == 0 || chunk.Count > checkpointChunkEntries || count > math.MaxUint64-chunk.Count {
			return ErrCorrupt
		}
		count += chunk.Count
	}
	if count != c.Summary.Count || count > slots {
		return ErrCorrupt
	}
	return nil
}

// precedes checks a prefix cut. A different hash at an equal sequence is a
// fork; a later checkpoint cannot be reinterpreted as an earlier reader's cut.
func precedes(earlier, later []Head) bool {
	if len(earlier) != len(later) {
		return false
	}
	for partition, a := range earlier {
		b := later[partition]
		if a.Sequence > b.Sequence || a.Epoch > b.Epoch || (a.Sequence == b.Sequence && a.Tail != b.Tail) {
			return false
		}
	}
	return true
}

func sameCoverage(a, b []Head) bool {
	if len(a) != len(b) {
		return false
	}
	for partition, head := range a {
		if head.Sequence != b[partition].Sequence || head.Tail != b[partition].Tail {
			return false
		}
	}
	return true
}
