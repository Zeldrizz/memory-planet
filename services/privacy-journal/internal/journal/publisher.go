package journal

import (
	"context"
	"errors"

	wire "memoryplanet/contracts/privacy"
)

type snapshotPublication struct {
	done chan struct{}
	err  error
}

// requestSnapshot coalesces readers onto one asynchronous scan. Cancellation of
// an HTTP request stops its wait, not the durable publication another operator
// may already be using. Store.Close cancels and joins the publisher.
func (s *Store) requestSnapshot() (*snapshotPublication, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.index == nil || s.lock == nil {
		return nil, ErrUnavailable
	}
	if s.publication != nil {
		return s.publication, nil
	}
	publication := &snapshotPublication{done: make(chan struct{})}
	s.publication = publication
	s.publisher.Add(1)
	go func() {
		defer s.publisher.Done()
		err := s.PrepareManifest(s.lifetime)
		s.mu.Lock()
		publication.err = err
		s.publication = nil
		close(publication.done)
		s.mu.Unlock()
	}()
	return publication, nil
}

func (s *Store) Page(ctx context.Context, cursor string, limit int) (wire.ManifestPage, error) {
	page, err := s.ManifestPage(ctx, cursor, limit)
	if cursor != "" || !errors.Is(err, ErrSnapshotStale) {
		return page, err
	}
	publication, err := s.requestSnapshot()
	if err != nil {
		return wire.ManifestPage{}, err
	}
	select {
	case <-ctx.Done():
		return wire.ManifestPage{}, ctx.Err()
	case <-publication.done:
	}
	if publication.err != nil {
		return wire.ManifestPage{}, publication.err
	}
	return s.ManifestPage(ctx, cursor, limit)
}
