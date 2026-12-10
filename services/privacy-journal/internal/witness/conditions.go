package witness

import (
	"bytes"
	"context"
	"errors"

	"github.com/google/uuid"
)

// verifyConditions refuses a server that silently ignores conditional headers.
// This explicit initialization check runs before a catalogue can be created.
// The tiny probe object is retained; ordinary writers need no DeleteObject grant.
func (s *objects) verifyConditions(ctx context.Context) error {
	key := "checks/" + uuid.NewString()
	initial, changed := []byte(`{"revision":1}`), []byte(`{"revision":2}`)
	tag, err := s.put(ctx, key, initial, "", true)
	if err != nil {
		return err
	}
	if _, err := s.put(ctx, key, changed, "", true); !errors.Is(err, ErrPrecondition) {
		return ErrCorrupt
	}
	if _, err := s.put(ctx, key, changed, `"absent-etag"`, false); !errors.Is(err, ErrPrecondition) {
		return ErrCorrupt
	}
	raw, actual, err := s.get(ctx, key, 1024)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, initial) || actual != tag {
		return ErrCorrupt
	}
	next, err := s.put(ctx, key, changed, tag, false)
	if err != nil {
		return err
	}
	if next == tag {
		return ErrCorrupt
	}
	if _, err := s.put(ctx, key, initial, tag, false); !errors.Is(err, ErrPrecondition) {
		return ErrCorrupt
	}
	raw, actual, err = s.get(ctx, key, 1024)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, changed) || actual != next {
		return ErrCorrupt
	}
	return nil
}
