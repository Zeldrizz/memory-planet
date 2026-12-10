package witness

import (
	"context"

	wire "memoryplanet/contracts/privacy"
)

// Heads captures independently committed partition tips. The immutable prefix
// below each tip can be traversed after writers advance or the site is fenced.
func (l *Ledger) Heads(ctx context.Context) ([]Head, string, error) {
	if _, _, err := l.readCatalogue(ctx); err != nil {
		return nil, "", err
	}
	heads, err := l.heads(ctx)
	if err != nil {
		return nil, "", err
	}
	return heads, hashVector(heads), nil
}

// Summary derives receipt coverage from the independent chains, never from a
// count supplied by either data volume. Duplicate transport attempts may add a
// log slot, but identical event IDs occupy one receipt in the resulting index.
func (l *Ledger) Summary(ctx context.Context, heads []Head) (wire.ManifestSummary, error) {
	control, _, err := l.readCatalogue(ctx)
	if err != nil {
		return wire.ManifestSummary{}, err
	}
	index, _, _, err := l.materialize(ctx, heads, control.Checkpoint)
	if err != nil {
		return wire.ManifestSummary{}, err
	}
	defer index.Close()
	return index.summary(ctx)
}

func (l *Ledger) readNode(ctx context.Context, hash string, partition int, sequence, epoch uint64) (node, error) {
	var entry node
	if !validHash(hash) || hash == zeroHash {
		return entry, ErrCorrupt
	}
	raw, _, err := l.objects.bulkGet(ctx, "nodes/"+hash[:2]+"/"+hash, 64<<10)
	if err != nil {
		return entry, err
	}
	if wire.HexHash(raw) != hash || decodeCanonical(raw, &entry) != nil {
		return entry, ErrCorrupt
	}
	if entry.Version != 1 ||
		entry.LedgerID != l.config.LedgerID ||
		entry.Partition != partition ||
		entry.Sequence != sequence ||
		entry.Epoch == 0 ||
		entry.Epoch > epoch ||
		!siteName.MatchString(entry.Site) ||
		!validUUID(entry.ID) ||
		l.partition(entry.ID) != partition ||
		!validHash(entry.Reference) ||
		!validHash(entry.Previous) {
		return entry, ErrCorrupt
	}
	if (sequence == 1) != (entry.Previous == zeroHash) {
		return entry, ErrCorrupt
	}
	return entry, nil
}

// VerifySnapshot compares the full independent receipt set with a candidate
// data snapshot. A matching pair of rolled-back volumes is insufficient.
func (l *Ledger) VerifySnapshot(ctx context.Context, candidate wire.ManifestSummary) error {
	heads, _, err := l.Heads(ctx)
	if err != nil {
		return err
	}
	expected, err := l.Summary(ctx, heads)
	if err != nil {
		return err
	}
	if expected != candidate {
		return ErrCorrupt
	}
	return nil
}
