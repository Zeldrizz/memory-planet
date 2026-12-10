package witness

import (
	"bytes"
	"context"
	"encoding/json"

	wire "memoryplanet/contracts/privacy"
)

// Checkpoint publishes a compact independent receipt set. Only the final
// catalogue CAS makes the fully written immutable descriptor authoritative.
func (l *Ledger) Checkpoint(ctx context.Context) (CheckpointReceipt, error) {
	return l.publishCheckpoint(ctx, checkpointChunkEntries)
}

func (l *Ledger) publishCheckpoint(ctx context.Context, entriesPerChunk int) (CheckpointReceipt, error) {
	if entriesPerChunk < 1 || entriesPerChunk > checkpointChunkEntries {
		return CheckpointReceipt{}, ErrCorrupt
	}
	control, tag, err := l.readCatalogue(ctx)
	if err != nil {
		return CheckpointReceipt{}, err
	}
	if control.Epoch != l.config.Epoch || control.Site != l.config.Site || (control.Phase != "OPEN" && control.Phase != "CLOSED") {
		return CheckpointReceipt{}, ErrFenced
	}
	heads, err := l.heads(ctx)
	if err != nil {
		return CheckpointReceipt{}, err
	}
	index, base, baseRef, err := l.materialize(ctx, heads, control.Checkpoint)
	if err != nil {
		return CheckpointReceipt{}, err
	}
	defer index.Close()
	summary, err := index.summary(ctx)
	if err != nil {
		return CheckpointReceipt{}, err
	}
	if baseRef == control.Checkpoint && baseRef != "" && sameCoverage(base.Heads, heads) {
		if summary != base.Summary {
			return CheckpointReceipt{}, ErrCorrupt
		}
		if err := ctx.Err(); err != nil {
			return CheckpointReceipt{}, err
		}
		return CheckpointReceipt{Reference: baseRef, HeadsDigest: hashVector(base.Heads), Summary: summary}, nil
	}
	// A stale captured vector must not replace a checkpoint that already covers
	// a later vector. Live appends do not change the catalogue ETag.
	if baseRef != control.Checkpoint {
		return CheckpointReceipt{}, ErrPrecondition
	}
	value := checkpoint{Version: 1, LedgerID: l.config.LedgerID, Previous: control.Checkpoint, Heads: heads, Summary: summary, Chunks: make([]checkpointChunk, 0)}
	buffer := make([]byte, 0, entriesPerChunk*48)
	flush := func() error {
		if len(buffer) == 0 {
			return nil
		}
		hash := wire.HexHash(buffer)
		if err := l.objects.bulkImmutable(ctx, "checkpoint-chunks/"+hash, bytes.Clone(buffer), "application/octet-stream"); err != nil {
			return err
		}
		value.Chunks = append(value.Chunks, checkpointChunk{Hash: hash, Count: uint64(len(buffer) / 48)})
		buffer = buffer[:0]
		return nil
	}
	if err := index.walk(ctx, func(key, digest []byte) error {
		buffer = append(buffer, key...)
		buffer = append(buffer, digest...)
		if len(buffer) == cap(buffer) {
			return flush()
		}
		return nil
	}); err != nil {
		return CheckpointReceipt{}, err
	}
	if err := flush(); err != nil {
		return CheckpointReceipt{}, err
	}
	if value.validate(l.config) != nil {
		return CheckpointReceipt{}, ErrCorrupt
	}
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > checkpointDescriptorBytes {
		return CheckpointReceipt{}, ErrCorrupt
	}
	reference := wire.HexHash(raw)
	if err := l.objects.bulkImmutable(ctx, "checkpoints/"+reference, raw, "application/json"); err != nil {
		return CheckpointReceipt{}, err
	}
	control.Checkpoint = reference
	raw, err = json.Marshal(control)
	if err != nil {
		return CheckpointReceipt{}, err
	}
	if _, err := l.objects.writeObject(ctx, l.objects.recovery, "control/catalogue", raw, tag, false, "application/json"); err != nil {
		return CheckpointReceipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return CheckpointReceipt{}, err
	}
	return CheckpointReceipt{Reference: reference, HeadsDigest: hashVector(heads), Summary: summary}, nil
}
