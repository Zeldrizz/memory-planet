package journal

import (
	"context"
	"errors"
	"syscall"
)

// Ready checks the live writer lock and its filesystem without rewriting any
// immutable journal record. Contention/storage failure removes readiness only.
func (s *Store) Ready(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !s.mu.TryLock() {
		return errors.New("journal writer busy")
	}
	defer s.mu.Unlock()
	if s.closing || s.lock == nil {
		return errors.New("journal writer closed")
	}
	var capacity syscall.Statfs_t
	if err := syscall.Fstatfs(int(s.lock.Fd()), &capacity); err != nil {
		return err
	}
	if capacity.Bavail == 0 {
		return errors.New("journal storage full")
	}
	if _, err := s.lock.WriteAt([]byte{0}, 0); err != nil {
		return err
	}
	return s.lock.Sync()
}
