package journal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"

	wire "memoryplanet/contracts/privacy"
)

var ErrUnavailable = errors.New("journal replica unavailable")

// Replicated acknowledges only matching fsync receipts from both independent
// configured replicas. There is deliberately no one-copy success mode.
type Replicated struct{ replicas [2]remoteReplica }

// parallel keeps both regional branches in the same caller deadline. Each
// remote request has its own bounded transport; no background success is ACKed.
func parallel[T any](ctx context.Context, replicas [2]remoteReplica, run func(context.Context, remoteReplica) (T, error)) ([2]T, [2]error) {
	var values [2]T
	var failures [2]error
	var group sync.WaitGroup
	for index, replica := range replicas {
		group.Go(func() { values[index], failures[index] = run(ctx, replica) })
	}
	group.Wait()
	return values, failures
}

func (s *Replicated) Append(ctx context.Context, event Envelope) (Receipt, error) {
	raw, err := event.Encode()
	if err != nil {
		return Receipt{}, err
	}
	expected := Receipt{ID: event.ID, Reference: wire.HexHash(raw)}
	receipts, failures := parallel(ctx, s.replicas, func(ctx context.Context, peer remoteReplica) (Receipt, error) {
		return peer.append(ctx, event, raw)
	})
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	for i, err := range failures {
		if errors.Is(err, ErrConflict) {
			return Receipt{}, ErrConflict
		}
		if err != nil {
			return Receipt{}, ErrUnavailable
		}
		if receipts[i] != expected {
			return Receipt{}, ErrCorrupt
		}
	}
	return expected, nil
}

func (s *Replicated) Read(ctx context.Context, id string) ([]byte, Envelope, error) {
	raw, failures := parallel(ctx, s.replicas, func(ctx context.Context, peer remoteReplica) ([]byte, error) {
		return peer.read(ctx, "/replica/v1/events/"+id, 2<<20)
	})
	if err := ctx.Err(); err != nil {
		return nil, Envelope{}, err
	}
	if errors.Is(failures[0], ErrNotFound) && errors.Is(failures[1], ErrNotFound) {
		return nil, Envelope{}, ErrNotFound
	}
	for _, err := range failures {
		if err != nil {
			return nil, Envelope{}, ErrUnavailable
		}
	}
	if !bytes.Equal(raw[0], raw[1]) {
		return nil, Envelope{}, ErrCorrupt
	}
	var event Envelope
	if json.Unmarshal(raw[0], &event) != nil || event.Validate() != nil || event.ID != id {
		return nil, Envelope{}, ErrCorrupt
	}
	canonical, err := event.Encode()
	if err != nil || !bytes.Equal(raw[0], canonical) {
		return nil, Envelope{}, ErrCorrupt
	}
	return raw[0], event, nil
}

// Manifest refuses an incomplete or disagreeing pair. Snapshot pagination and
// an independent checkpoint are separate requirements; no union can substitute
// for them by silently hiding an event missing from one acknowledged replica.
func (s *Replicated) Manifest(ctx context.Context) (wire.Manifest, error) {
	manifests, failures := parallel(ctx, s.replicas, func(ctx context.Context, peer remoteReplica) (wire.Manifest, error) {
		var manifest wire.Manifest
		raw, err := peer.read(ctx, "/replica/v1/manifest", 32<<20)
		if err != nil {
			return manifest, err
		}
		if json.Unmarshal(raw, &manifest) != nil || manifest.Validate() != nil {
			return wire.Manifest{}, ErrCorrupt
		}
		return manifest, nil
	})
	if err := ctx.Err(); err != nil {
		return wire.Manifest{}, err
	}
	for _, err := range failures {
		if err != nil {
			return wire.Manifest{}, ErrUnavailable
		}
	}
	if manifests[0].Digest != manifests[1].Digest || manifests[0].Count != manifests[1].Count {
		return wire.Manifest{}, ErrCorrupt
	}
	return manifests[0], nil
}

func (s *Replicated) Ready(ctx context.Context) error {
	_, failures := parallel(ctx, s.replicas, func(ctx context.Context, peer remoteReplica) (struct{}, error) {
		return struct{}{}, peer.ready(ctx)
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, err := range failures {
		if err != nil {
			return ErrUnavailable
		}
	}
	return nil
}

func (s *Replicated) Close() error {
	for _, peer := range s.replicas {
		peer.client.CloseIdleConnections()
	}
	return nil
}
