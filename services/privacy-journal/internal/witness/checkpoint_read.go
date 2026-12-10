package witness

import (
	"bytes"
	"context"

	wire "memoryplanet/contracts/privacy"
)

func (l *Ledger) readCheckpoint(ctx context.Context, reference string) (checkpoint, error) {
	var value checkpoint
	if !validHash(reference) {
		return value, ErrCorrupt
	}
	raw, _, err := l.objects.bulkGet(ctx, "checkpoints/"+reference, checkpointDescriptorBytes)
	if err != nil {
		return value, err
	}
	if wire.HexHash(raw) != reference || decodeCanonical(raw, &value) != nil || value.validate(l.config) != nil {
		return checkpoint{}, ErrCorrupt
	}
	return value, nil
}

// selectCheckpoint follows the immutable ancestry if a checkpoint advanced
// after this reader captured its heads. Missing/corrupt pointers never fall
// back to an apparently empty history.
func (l *Ledger) selectCheckpoint(ctx context.Context, reference string, heads []Head) (checkpoint, string, error) {
	var newer []Head
	for reference != "" {
		if err := ctx.Err(); err != nil {
			return checkpoint{}, "", err
		}
		value, err := l.readCheckpoint(ctx, reference)
		if err != nil {
			return checkpoint{}, "", err
		}
		if newer != nil && !precedes(value.Heads, newer) {
			return checkpoint{}, "", ErrCorrupt
		}
		if precedes(value.Heads, heads) {
			return value, reference, nil
		}
		newer = value.Heads
		reference = value.Previous
	}
	return checkpoint{Heads: make([]Head, len(heads))}, "", nil
}

func (l *Ledger) loadCheckpoint(ctx context.Context, index *receiptIndex, value checkpoint) error {
	var previous []byte
	for _, chunk := range value.Chunks {
		raw, _, err := l.objects.bulkGet(ctx, "checkpoint-chunks/"+chunk.Hash, checkpointChunkBytes)
		if err != nil {
			return err
		}
		if uint64(len(raw)) != 48*chunk.Count || wire.HexHash(raw) != chunk.Hash {
			return ErrCorrupt
		}
		batch := make([]wire.Receipt, 0, 1024)
		for offset := 0; offset < len(raw); offset += 48 {
			entry := raw[offset : offset+48]
			if previous != nil && bytes.Compare(previous, entry[:16]) >= 0 {
				return ErrCorrupt
			}
			receipt, err := decodeReceipt(entry)
			if err != nil {
				return err
			}
			previous = append(previous[:0], entry[:16]...)
			batch = append(batch, receipt)
			if len(batch) == cap(batch) {
				if err := index.insert(ctx, batch, false); err != nil {
					return err
				}
				batch = batch[:0]
			}
		}
		if err := index.insert(ctx, batch, false); err != nil {
			return err
		}
	}
	summary, err := index.summary(ctx)
	if err != nil {
		return err
	}
	if summary != value.Summary {
		return ErrCorrupt
	}
	return nil
}
