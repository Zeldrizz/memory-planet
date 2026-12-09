//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/shards"
)

// The first ACK meets a real owner transaction occupying the router's only
// connection. No SQL ACK is allowed to start until that rejection is returned.
type pressuredJobAck struct {
	jobs.Repository
	fixture   memoryReadFixture
	router    *shards.Router
	job       jobs.Job
	cancel    context.CancelFunc
	claimed   bool
	calls     int
	rejected  bool
	preserved bool
	rootError error
}

func (r *pressuredJobAck) Claim(context.Context, []string, string) (*jobs.Job, error) {
	if r.claimed {
		r.cancel()
		return nil, nil
	}
	r.claimed = true
	return &r.job, nil
}
func (r *pressuredJobAck) acknowledge(ctx context.Context, run func() error) error {
	r.calls++
	if r.calls != 1 {
		return run()
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	hold, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	go func() {
		done <- r.router.WithOwner(hold, r.job.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case err := <-done:
		r.rootError = err
		return fault.New("dependency_unavailable")
	case <-hold.Done():
		close(release)
		r.rootError = <-done
		return hold.Err()
	}
	err := run()
	r.rejected = shards.IsAdmissionRejected(err)
	inspectErr := r.fixture.admins[0].QueryRow(ctx, `SELECT state='RUNNING' AND attempt_count=1 AND lease_token=$2 FROM app.jobs WHERE id=$1`, r.job.ID, r.job.LeaseToken).Scan(&r.preserved)
	close(release)
	r.rootError = errors.Join(inspectErr, <-done)
	return err
}
func (r *pressuredJobAck) Finish(ctx context.Context, j jobs.Job, state string) error {
	return r.acknowledge(ctx, func() error { return r.Repository.Finish(ctx, j, state) })
}
func (r *pressuredJobAck) Fail(ctx context.Context, j jobs.Job, code string, permanent bool, delay time.Duration) error {
	return r.acknowledge(ctx, func() error { return r.Repository.Fail(ctx, j, code, permanent, delay) })
}

func testOwnedJobAcknowledgementPressure(t *testing.T, f memoryReadFixture, repository *postgres.RoutedJobs, router *shards.Router) {
	t.Helper()
	for _, failed := range []bool{false, true} {
		name := "finish"
		expected := "SUCCEEDED"
		if failed {
			name = "failure"
			expected = "RETRY_WAIT"
		}
		t.Run(name, func(t *testing.T) {
			id := uuid.NewString()
			if _, err := f.admins[0].Exec(t.Context(), `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
               VALUES($1,$2,'ATTACHMENT_ACTION','attachment_action',$3,$1::uuid::text,5)`, id, f.actor, uuid.NewString()); err != nil {
				t.Fatal(err)
			}
			job := requireOwnedJob(t, repository, "ATTACHMENT_ACTION")
			if job.ID != id {
				t.Fatal("wrong native job selected")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo := &pressuredJobAck{Repository: repository, fixture: f, router: router, job: job, cancel: cancel}
			handled := 0
			runner := jobs.Runner{Repo: repo, Role: "ack-pressure", Concurrency: 1, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Handlers: map[string]jobs.Handler{"ATTACHMENT_ACTION": func(context.Context, jobs.Job) error {
				handled++
				if failed {
					return fault.New("resource_not_found")
				}
				return nil
			}}}
			if err := runner.Run(ctx); err != nil {
				t.Fatal(err)
			}
			var state string
			if err := f.admins[0].QueryRow(t.Context(), `SELECT state FROM app.jobs WHERE id=$1`, id).Scan(&state); err != nil {
				t.Fatal(err)
			}
			if repo.rootError != nil || !repo.rejected || !repo.preserved || handled != 1 || repo.calls != 2 || state != expected {
				t.Fatalf("native ACK admission: rejected=%t no_effect_before_admission=%t root_error=%v handled=%d acknowledgements=%d state=%s expected=%s", repo.rejected, repo.preserved, repo.rootError, handled, repo.calls, state, expected)
			}
		})
	}
}
