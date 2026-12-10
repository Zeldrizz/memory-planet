package witness

import (
	"context"
	"sync"

	wire "memoryplanet/contracts/privacy"
)

func (l *Ledger) materialize(ctx context.Context, heads []Head, reference string) (*receiptIndex, checkpoint, string, error) {
	if len(heads) != l.config.Partitions {
		return nil, checkpoint{}, "", ErrCorrupt
	}
	for partition, head := range heads {
		if head.validate(l.config, partition) != nil {
			return nil, checkpoint{}, "", ErrCorrupt
		}
	}
	base, baseRef, err := l.selectCheckpoint(ctx, reference, heads)
	if err != nil {
		return nil, checkpoint{}, "", err
	}
	index, err := newReceiptIndex()
	if err != nil {
		return nil, checkpoint{}, "", err
	}
	if baseRef != "" {
		if err := l.loadCheckpoint(ctx, index, base); err != nil {
			index.Close()
			return nil, checkpoint{}, "", err
		}
	}
	if err := l.overlay(ctx, index, base.Heads, heads); err != nil {
		index.Close()
		return nil, checkpoint{}, "", err
	}
	return index, base, baseRef, nil
}

// Each chain is sequential, but independent partitions are checked in parallel.
// Batched index transactions replace one transaction per historical receipt.
func (l *Ledger) overlay(ctx context.Context, index *receiptIndex, base, heads []Head) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	failures := make([]error, len(heads))
	semaphore := make(chan struct{}, recoveryParallelism)
	var group sync.WaitGroup
	for partition, head := range heads {
		group.Go(func() {
			select {
			case semaphore <- struct{}{}:
			case <-ctx.Done():
				failures[partition] = ctx.Err()
				return
			}
			defer func() { <-semaphore }()
			failures[partition] = l.overlayPartition(ctx, index, partition, base[partition], head)
			if failures[partition] != nil {
				cancel()
			}
		})
	}
	group.Wait()
	// Preserve an integrity/storage failure rather than a sibling's cancellation.
	for _, err := range failures {
		if err != nil && err != context.Canceled {
			return err
		}
	}
	for _, err := range failures {
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (l *Ledger) overlayPartition(ctx context.Context, index *receiptIndex, partition int, base, head Head) error {
	if base.Sequence > head.Sequence || base.Epoch > head.Epoch {
		return ErrCorrupt
	}
	tail, epoch := head.Tail, head.Epoch
	batch := make([]wire.Receipt, 0, 1024)
	for sequence := head.Sequence; sequence > base.Sequence; sequence-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry, err := l.readNode(ctx, tail, partition, sequence, epoch)
		if err != nil {
			return err
		}
		if sequence == head.Sequence && (entry.ID != head.LastID || entry.Reference != head.LastReference) {
			return ErrCorrupt
		}
		batch = append(batch, wire.Receipt{ID: entry.ID, Reference: entry.Reference})
		if len(batch) == cap(batch) {
			if err := index.insert(ctx, batch, true); err != nil {
				return err
			}
			batch = batch[:0]
		}
		tail, epoch = entry.Previous, entry.Epoch
	}
	expected := base.Tail
	if base.Sequence == 0 {
		expected = zeroHash
	}
	if tail != expected {
		return ErrCorrupt
	}
	return index.insert(ctx, batch, true)
}
