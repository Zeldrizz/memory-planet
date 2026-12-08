package shards

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func waitPending(t *testing.T, r *Router) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for len(r.pending) != 1 {
		select {
		case <-deadline.C:
			t.Fatal("request did not enter the bounded admission queue")
		case <-tick.C:
		}
	}
}

func TestGlobalAdmissionQueueHandoffAndOverflow(t *testing.T) {
	r := &Router{active: make(chan struct{}, 1), pending: make(chan struct{}, 1), wait: time.Second}
	first := &shard{active: make(chan struct{}, 1)}
	second := &shard{active: make(chan struct{}, 1)}
	third := &shard{active: make(chan struct{}, 1)}
	release, err := r.acquire(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(release)
	defer release()
	type result struct {
		release func()
		err     error
	}
	done := make(chan result, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { release, err := r.acquire(ctx, second); done <- result{release, err} }()
	waitPending(t, r)
	if _, err := r.acquire(context.Background(), third); !errors.Is(err, ErrBusy) {
		t.Fatal("overflow was not rejected", err)
	}
	if len(third.active) != 0 {
		t.Fatal("overflow leaked a shard slot")
	}
	release()
	select {
	case outcome := <-done:
		if outcome.err != nil {
			t.Fatal("queued request did not acquire released capacity", outcome.err)
		}
		outcome.release()
	case <-time.After(time.Second):
		t.Fatal("queued request was not awakened")
	}
	if len(r.active)+len(r.pending)+len(first.active)+len(second.active)+len(third.active) != 0 {
		t.Fatal("admission handoff leaked capacity")
	}
}

func TestQueuedAdmissionCancellationAndTimeoutReleaseEverySlot(t *testing.T) {
	for _, cancelRequest := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeout", true: "cancellation"}[cancelRequest], func(t *testing.T) {
			r := &Router{active: make(chan struct{}, 1), pending: make(chan struct{}, 1), wait: 30 * time.Millisecond}
			if cancelRequest {
				r.wait = time.Second
			}
			first, second := &shard{active: make(chan struct{}, 1)}, &shard{active: make(chan struct{}, 1)}
			release, err := r.acquire(context.Background(), first)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				release, err := r.acquire(ctx, second)
				if release != nil {
					release()
				}
				done <- err
			}()
			if cancelRequest {
				waitPending(t, r)
				cancel()
			}
			want := ErrBusy
			if cancelRequest {
				want = context.Canceled
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("queued request remained blocked")
			}
			if len(r.active) != 1 || len(r.pending) != 0 || len(second.active) != 0 {
				t.Fatal("cancelled or expired request leaked admission")
			}
		})
	}
}

func TestLocalAdmissionHandoffOverflowAndHealthyShardIsolation(t *testing.T) {
	r := &Router{active: make(chan struct{}, 2), pending: make(chan struct{}, 1), wait: time.Second}
	blocked := &shard{active: make(chan struct{}, 1), pending: make(chan struct{}, 1)}
	healthy := &shard{active: make(chan struct{}, 1), pending: make(chan struct{}, 1)}
	first, err := r.acquire(context.Background(), blocked)
	if err != nil {
		t.Fatal(err)
	}
	first = sync.OnceFunc(first)
	defer first()
	type result struct {
		release func()
		err     error
	}
	done := make(chan result, 1)
	go func() { release, err := r.acquire(context.Background(), blocked); done <- result{release, err} }()
	waitPending(t, r)
	if len(r.active) != 1 || len(blocked.pending) != 1 {
		t.Fatal("local waiter consumed active capacity")
	}
	if _, err := r.acquire(context.Background(), blocked); !errors.Is(err, ErrBusy) {
		t.Fatal("local overflow not rejected", err)
	}
	release, err := r.acquire(context.Background(), healthy)
	if err != nil {
		t.Fatal("stalled primary prevented healthy admission", err)
	}
	release()
	first()
	select {
	case next := <-done:
		if next.err != nil {
			t.Fatal("local waiter did not receive released connection", next.err)
		}
		next.release()
	case <-time.After(time.Second):
		t.Fatal("local handoff timed out")
	}
	if len(r.active)+len(r.pending)+len(blocked.active)+len(blocked.pending)+len(healthy.active)+len(healthy.pending) != 0 {
		t.Fatal("local handoff leaked admission capacity")
	}
}

func TestLocalAdmissionCancellationAndTimeoutReleasePendingCapacity(t *testing.T) {
	for _, cancelRequest := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeout", true: "cancellation"}[cancelRequest], func(t *testing.T) {
			r := &Router{active: make(chan struct{}, 2), pending: make(chan struct{}, 1), wait: 30 * time.Millisecond}
			if cancelRequest {
				r.wait = time.Second
			}
			target := &shard{active: make(chan struct{}, 1), pending: make(chan struct{}, 1)}
			first, err := r.acquire(context.Background(), target)
			if err != nil {
				t.Fatal(err)
			}
			defer first()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				release, err := r.acquire(ctx, target)
				if release != nil {
					release()
				}
				done <- err
			}()
			if cancelRequest {
				waitPending(t, r)
				cancel()
			}
			want := ErrBusy
			if cancelRequest {
				want = context.Canceled
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("local waiter remained blocked")
			}
			if len(r.active) != 1 || len(target.active) != 1 || len(r.pending) != 0 || len(target.pending) != 0 {
				t.Fatal("cancelled local waiter leaked capacity")
			}
		})
	}
}

func TestLocalAndGlobalAdmissionShareOneQueueDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &Router{active: make(chan struct{}, 1), pending: make(chan struct{}, 2), wait: 100 * time.Millisecond}
		target := &shard{active: make(chan struct{}, 1), pending: make(chan struct{}, 1)}
		// Different running requests occupy the target and global slots.
		target.active <- struct{}{}
		r.active <- struct{}{}
		done := make(chan error, 1)
		started := time.Now()
		go func() {
			release, err := r.acquire(context.Background(), target)
			if release != nil {
				release()
			}
			done <- err
		}()
		synctest.Wait()
		time.Sleep(60 * time.Millisecond)
		<-target.active
		synctest.Wait()
		if len(target.active) != 1 || len(r.pending) != 1 {
			t.Fatal("request did not advance to the global queue")
		}
		time.Sleep(40 * time.Millisecond)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, ErrBusy) || time.Since(started) != 100*time.Millisecond {
				t.Fatal("two admission stages exceeded one queue budget", err, time.Since(started))
			}
		default:
			t.Fatal("queue budget restarted after the local handoff")
		}
		if len(target.active)+len(target.pending)+len(r.pending) != 0 || len(r.active) != 1 {
			t.Fatal("deadline leaked local or global capacity")
		}
		<-r.active
	})
}
