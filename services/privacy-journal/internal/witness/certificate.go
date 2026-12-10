package witness

import (
	"context"
	"encoding/json"

	wire "memoryplanet/contracts/privacy"
)

// Attest derives the current independent receipt set before publishing proof
// for a data snapshot. A previously certified root is never a freshness check.
func (l *Ledger) Attest(ctx context.Context, candidate wire.ManifestSummary) error {
	if err := l.VerifySnapshot(ctx, candidate); err != nil {
		return err
	}
	raw, err := json.Marshal(candidate)
	if err != nil {
		return err
	}
	return l.objects.immutable(ctx, "certificates/"+candidate.Digest, raw)
}

// Certified permits continuation of a previously checked immutable snapshot,
// including after coordinator restart. Starting a new walk always uses Attest.
func (l *Ledger) Certified(ctx context.Context, candidate wire.ManifestSummary) error {
	if !validHash(candidate.Digest) || !validUUID(candidate.SnapshotID) {
		return ErrCorrupt
	}
	raw, _, err := l.objects.get(ctx, "certificates/"+candidate.Digest, 4096)
	if err != nil {
		return err
	}
	var known wire.ManifestSummary
	if decodeCanonical(raw, &known) != nil || known != candidate {
		return ErrCorrupt
	}
	return nil
}
