package runtimehealth

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestDependencyFailureOnlyClosesReadinessAndCancellationDrains(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var unavailable atomic.Bool
	stopped := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- supervise(ctx, listener, func(context.Context) error {
			if unavailable.Load() {
				return errors.New("synthetic dependency failure")
			}
			return nil
		}, func(ctx context.Context) error { <-ctx.Done(); close(stopped); return nil })
	}()
	client := &http.Client{Timeout: time.Second}
	assert := func(path string, wanted int) {
		t.Helper()
		response, err := client.Get("http://" + listener.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != wanted {
			t.Fatalf("%s: got %d", path, response.StatusCode)
		}
	}
	assert("/health/ready", 204)
	unavailable.Store(true)
	assert("/health/ready", 503)
	assert("/health/live", 204)
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("work not drained")
	}
}

func TestWorkFailureStopsDiagnostics(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("synthetic worker failure")
	err = supervise(
		context.Background(),
		listener,
		func(context.Context) error { return nil },
		func(context.Context) error { return failure },
	)
	if !errors.Is(err, failure) {
		t.Fatal("worker failure lost", err)
	}
	c, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err == nil {
		c.Close()
		t.Fatal("diagnostics outlived work")
	}
}
