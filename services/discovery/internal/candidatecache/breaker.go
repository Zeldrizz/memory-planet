package candidatecache

import (
	"sync"
	"time"
)

// Generation tickets prevent a late result from an earlier request from
// reopening or closing a newer circuit. Only one half-open probe is admitted.
type breaker struct {
	mu         sync.Mutex
	generation uint64
	until      time.Time
	probing    bool
}

const openInterval = 5 * time.Second

func (b *breaker) allow(now time.Time) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.until.IsZero() {
		return b.generation, true
	}
	if now.Before(b.until) || b.probing {
		return b.generation, false
	}
	b.probing = true
	return b.generation, true
}
func (b *breaker) finish(ticket uint64, now time.Time, success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ticket != b.generation {
		return
	}
	if success {
		if !b.until.IsZero() {
			b.generation++
			b.until = time.Time{}
			b.probing = false
		}
		return
	}
	b.generation++
	b.until = now.Add(openInterval)
	b.probing = false
}

func (b *breaker) abandon(ticket uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ticket == b.generation {
		b.probing = false
	}
}
