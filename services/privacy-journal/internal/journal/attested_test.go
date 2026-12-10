package journal

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/testkit"
)

// This fault boundary checks coordinator lifecycle and ACK gating. Independent
// history integrity is covered separately against an actual conditional S3.
type faultWitness struct {
	release          <-chan struct{}
	unavailable      atomic.Bool
	wrongReceipt     atomic.Bool
	blockAttestation atomic.Bool
	closed           atomic.Bool
}

func (w *faultWitness) Append(ctx context.Context, event wire.Envelope) (wire.Receipt, error) {
	if w.unavailable.Load() {
		return wire.Receipt{}, ErrUnavailable
	}
	raw, err := event.Encode()
	if err != nil {
		return wire.Receipt{}, err
	}
	receipt := wire.Receipt{ID: event.ID, Reference: wire.HexHash(raw)}
	if w.wrongReceipt.Load() {
		receipt.Reference = wire.HexHash([]byte("wrong"))
	}
	return receipt, nil
}
func (w *faultWitness) Attest(ctx context.Context, _ wire.ManifestSummary) error {
	if w.release != nil {
		select {
		case <-w.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if w.blockAttestation.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	if w.unavailable.Load() {
		return ErrUnavailable
	}
	return nil
}
func (w *faultWitness) Certified(context.Context, wire.ManifestSummary) error { return nil }
func (w *faultWitness) Ready(context.Context) error {
	if w.unavailable.Load() {
		return ErrUnavailable
	}
	return nil
}
func (w *faultWitness) Close() { w.closed.Store(true) }

func TestAttestedAcknowledgementRequiresIndependentCommit(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	data := replicated(t, ca, first, second)
	independent := &faultWitness{}
	independent.unavailable.Store(true)
	backend := NewAttested(data, independent)
	defer backend.Close()
	event := fixture()
	if receipt, err := backend.Append(t.Context(), event); err == nil || receipt != (Receipt{}) {
		t.Fatal("writer bypassed initial completeness check")
	}
	if err := backend.Ready(t.Context()); err == nil {
		t.Fatal("missing witness accepted as an empty baseline")
	}
	independent.unavailable.Store(false)
	if err := backend.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	independent.unavailable.Store(true)
	if receipt, err := backend.Append(t.Context(), event); err == nil || receipt != (Receipt{}) {
		t.Fatal("two file copies bypassed independent commit")
	}
	for _, peer := range []*diskReplica{first, second} {
		if _, _, err := peer.store.Read(event.ID); err != nil {
			t.Fatal("parallel file branch missing", err)
		}
	}
	independent.unavailable.Store(false)
	receipt, err := backend.Append(t.Context(), event)
	if err != nil {
		t.Fatal("retry could not complete its stable receipt", err)
	}
	raw, _ := event.Encode()
	if receipt.Reference != wire.HexHash(raw) {
		t.Fatal("witness changed encrypted receipt")
	}
	independent.wrongReceipt.Store(true)
	if _, err := backend.Append(t.Context(), fixture()); !errors.Is(err, ErrCorrupt) {
		t.Fatal("mismatched witness receipt acknowledged", err)
	}
}

func TestAttestedPublisherOutlivesReaderButJoinsShutdown(t *testing.T) {
	ca := testkit.CA(t)
	data := replicated(t, ca, disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", ""))
	independent := &faultWitness{}
	independent.blockAttestation.Store(true)
	backend := NewAttested(data, independent)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := backend.Page(ctx, "", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("reader deadline ignored", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- backend.Close() }()
	select {
	case err := <-closed:
		if err != nil || !independent.closed.Load() {
			t.Fatal("publisher/transport not closed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel its publisher")
	}
	if _, err := backend.Page(t.Context(), "", 1); err == nil {
		t.Fatal("closed publisher restarted")
	}
}

func TestNewManifestWalkCannotConsumeAbandonedPublication(t *testing.T) {
	ca := testkit.CA(t)
	data := replicated(t, ca, disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", ""))
	independent := &faultWitness{}
	backend := NewAttested(data, independent)
	defer backend.Close()
	if err := backend.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.Append(t.Context(), fixture()); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	independent.release = release
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := backend.Page(ctx, "", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("canceled reader unexpectedly completed", err)
	}
	backend.mu.Lock()
	job := backend.job
	backend.mu.Unlock()
	if job == nil {
		t.Fatal("reader cancellation lost its bounded publication")
	}
	close(release)
	<-job.done
	if _, err := backend.Append(t.Context(), fixture()); err != nil {
		t.Fatal(err)
	}
	page, err := backend.Page(t.Context(), "", 1)
	if err != nil || page.Count != 2 {
		t.Fatal("new walk consumed the abandoned one-entry result", page.Count, err)
	}
}
