package journal

import (
	"context"

	wire "memoryplanet/contracts/privacy"
)

// Backend keeps domain encryption outside the journal. Every successful Append
// must return only after the backend's complete durability contract is met.
type Backend interface {
	Append(context.Context, Envelope) (Receipt, error)
	Read(context.Context, string) ([]byte, Envelope, error)
	Page(context.Context, string, int) (wire.ManifestPage, error)
	Ready(context.Context) error
}

// Local adapts one fsync-backed volume. It is a replica, not a two-region proof.
type Local struct{ Store *Store }

func (l Local) Append(ctx context.Context, event Envelope) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	receipt, err := l.Store.Append(event)
	if err != nil {
		return Receipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	return receipt, nil
}

func (l Local) Read(ctx context.Context, id string) ([]byte, Envelope, error) {
	if err := ctx.Err(); err != nil {
		return nil, Envelope{}, err
	}
	return l.Store.Read(id)
}

func (l Local) Page(ctx context.Context, cursor string, limit int) (wire.ManifestPage, error) {
	return l.Store.Page(ctx, cursor, limit)
}

func (l Local) Ready(ctx context.Context) error { return l.Store.Ready(ctx) }
