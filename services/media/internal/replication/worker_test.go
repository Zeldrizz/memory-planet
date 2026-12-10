package replication

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

type repositoryFixture struct{ finished, retried int }

func (r *repositoryFixture) Claim(context.Context, Target) (*Candidate, error) { return nil, nil }
func (r *repositoryFixture) Renew(context.Context, Candidate) error            { return nil }
func (r *repositoryFixture) Finish(context.Context, Candidate, Receipt) error {
	r.finished++
	return nil
}
func (r *repositoryFixture) Retry(context.Context, Candidate) error { r.retried++; return nil }
func (r *repositoryFixture) Backfill(context.Context, Target) error { return nil }

type copyFunc func(context.Context, Candidate) (Receipt, error)

func (f copyFunc) Copy(ctx context.Context, c Candidate) (Receipt, error) { return f(ctx, c) }

func TestWorkerCompletionFailureAndCancellation(t *testing.T) {
	target := Target{ID: uuid.NewString(), Epoch: uuid.NewString(), SourceBucket: "example-source", Bucket: "example-target"}
	candidate := Candidate{BlobID: uuid.NewString(), OwnerID: uuid.NewString(), Key: "owners/test/object", SHA256: strings.Repeat("a", 64), Bytes: 1, LeaseToken: uuid.NewString(), Target: target}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repository := &repositoryFixture{}
	worker := Worker{Repository: repository, Target: target, Logger: logger, CopyTimeout: time.Minute, Copier: copyFunc(func(context.Context, Candidate) (Receipt, error) {
		return Receipt{VersionID: "one", Bytes: 1, SHA256: candidate.SHA256}, nil
	})}
	if err := worker.once(t.Context(), candidate); err != nil || repository.finished != 1 || repository.retried != 0 {
		t.Fatal(repository, err)
	}
	worker.Copier = copyFunc(func(context.Context, Candidate) (Receipt, error) { return Receipt{}, errors.New("offline store") })
	if err := worker.once(t.Context(), candidate); err == nil || repository.finished != 1 || repository.retried != 1 {
		t.Fatal(repository, err)
	}
	entered := make(chan struct{})
	worker.Copier = copyFunc(func(ctx context.Context, _ Candidate) (Receipt, error) {
		close(entered)
		<-ctx.Done()
		return Receipt{}, ctx.Err()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.once(ctx, candidate) }()
	<-entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("copy did not stop on cancellation")
	}
	if repository.finished != 1 || repository.retried != 1 {
		t.Fatal("cancelled parent started another external operation", repository)
	}
}
