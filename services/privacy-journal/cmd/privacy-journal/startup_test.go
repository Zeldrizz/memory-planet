package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"memoryplanet/platform/identitytls"
)

func diagnosticsAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func waitStartup[T any](t *testing.T, result <-chan T) T {
	t.Helper()
	select {
	case value := <-result:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("journal startup did not reach its checkpoint")
	}
	var zero T
	return zero
}

func diagnosticStatus(t *testing.T, address, path string, expected int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	response, err := client.Get("http://" + address + path)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != expected {
		t.Fatalf("%s: status %d, want %d", path, response.StatusCode, expected)
	}
}

func TestDiagnosticsRemainLiveWhileJournalIsAudited(t *testing.T) {
	address := diagnosticsAddress(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opening, release, serving, closed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- superviseJournal(ctx, address, func(ctx context.Context) (journalRuntime, error) {
			close(opening)
			select {
			case <-ctx.Done():
				return journalRuntime{}, ctx.Err()
			case <-release:
			}
			return journalRuntime{ready: func(context.Context) error { return nil }, close: func() error { close(closed); return nil }}, nil
		}, func(ctx context.Context, _ journalRuntime) error { close(serving); <-ctx.Done(); return nil })
	}()
	waitStartup(t, opening)
	diagnosticStatus(t, address, "/health/live", 204)
	diagnosticStatus(t, address, "/health/ready", 503)
	diagnosticStatus(t, address, "/metrics", 200)
	close(release)
	waitStartup(t, serving)
	diagnosticStatus(t, address, "/health/ready", 204)
	cancel()
	if err := waitStartup(t, result); err != nil {
		t.Fatal(err)
	}
	waitStartup(t, closed)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal("diagnostics listener was leaked", err)
	}
	listener.Close()
}

func TestShutdownCancelsStorageInitialization(t *testing.T) {
	address := diagnosticsAddress(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opening := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- superviseJournal(ctx, address, func(ctx context.Context) (journalRuntime, error) {
			close(opening)
			<-ctx.Done()
			return journalRuntime{}, ctx.Err()
		}, func(context.Context, journalRuntime) error {
			t.Error("API started before audit completion")
			return nil
		})
	}()
	waitStartup(t, opening)
	cancel()
	if err := waitStartup(t, result); err != nil {
		t.Fatal(err)
	}
}

func TestStorageFailureStopsDiagnosticsWithoutServing(t *testing.T) {
	failure := errors.New("damaged receipt index")
	err := superviseJournal(t.Context(), diagnosticsAddress(t), func(context.Context) (journalRuntime, error) {
		return journalRuntime{}, failure
	}, func(context.Context, journalRuntime) error { t.Error("corrupt storage was exposed"); return nil })
	if !errors.Is(err, failure) {
		t.Fatal("initialization error was lost", err)
	}
}

func TestReplicaInitializationPreservesContextCancellation(t *testing.T) {
	t.Setenv("MP_JOURNAL_MODE", "replica")
	t.Setenv("MP_JOURNAL_DIR", filepath.Join(t.TempDir(), "journal"))
	t.Setenv("MP_JOURNAL_REPLICAS_FILE", "")
	t.Setenv("MP_JOURNAL_WITNESS_FILE", "")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := openJournal(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), identitytls.Files{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown was reported as storage failure: %v", err)
	}
}
