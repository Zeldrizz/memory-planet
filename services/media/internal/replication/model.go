// Package replication maintains a warm, immutable copy of confirmed blobs.
// Copying never grants application access or changes the owner's quota.
package replication

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
)

const Concurrency = 8
const Lease = 2 * time.Minute

var ErrChanged = errors.New("replication source or lease changed")
var ErrIntegrity = errors.New("replication content differs")
var hashPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

type Target struct {
	ID           string `json:"id"`
	Epoch        string `json:"epoch"`
	SourceBucket string `json:"source_bucket"`
	Bucket       string `json:"bucket"`
}

func UUID(s string) bool { v, e := uuid.Parse(s); return e == nil && v != uuid.Nil && v.String() == s }
func (t Target) Valid() bool {
	bucket := regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	return UUID(t.ID) && UUID(t.Epoch) && bucket.MatchString(t.SourceBucket) && bucket.MatchString(t.Bucket) && t.SourceBucket != t.Bucket && !strings.Contains(t.Bucket, "..") && !strings.Contains(t.SourceBucket, "..")
}
func (t Target) Key(blob string) string { return "restore/" + t.ID + "/blobs/" + blob }

type Candidate struct {
	BlobID, OwnerID, Key, SHA256, MIME, LeaseToken string
	Bytes                                          int64
	Target                                         Target
}

func (c Candidate) Valid() bool {
	_, _, pinned, valid := wire.SplitReplicaKey(c.Key)
	return valid && c.Target.Valid() && UUID(c.BlobID) && UUID(c.OwnerID) && UUID(c.LeaseToken) && c.Key != "" && (pinned || len(c.Key) <= 1024) && !strings.ContainsAny(c.Key, "\x00\r\n") && c.Bytes > 0 && c.Bytes <= uploads.MaxBytes && hashPattern.MatchString(c.SHA256)
}

type Receipt struct {
	VersionID string
	Bytes     int64
	SHA256    string
}

type Repository interface {
	Claim(context.Context, Target) (*Candidate, error)
	Renew(context.Context, Candidate) error
	Finish(context.Context, Candidate, Receipt) error
	Retry(context.Context, Candidate) error
	Backfill(context.Context, Target) error
}

type Copier interface {
	Copy(context.Context, Candidate) (Receipt, error)
}

type Worker struct {
	Repository  Repository
	Copier      Copier
	Target      Target
	Logger      *slog.Logger
	CopyTimeout time.Duration
}

func (w Worker) Run(ctx context.Context) error {
	if w.Repository == nil || w.Copier == nil || !w.Target.Valid() || w.Logger == nil || w.CopyTimeout < time.Minute || w.CopyTimeout > 24*time.Hour {
		return errors.New("replication worker configuration incomplete")
	}
	group, work := errgroup.WithContext(ctx)
	for i := 0; i < Concurrency; i++ {
		group.Go(func() error {
			for work.Err() == nil {
				job, err := w.Repository.Claim(work, w.Target)
				if err != nil {
					w.Logger.Warn("object replication claim retry")
				}
				if err == nil && job != nil {
					if err = w.once(work, *job); err != nil && work.Err() == nil {
						w.Logger.Warn("object replication copy retry")
					}
					continue
				}
				if wait(work, time.Second) != nil {
					return nil
				}
			}
			return nil
		})
	}
	group.Go(func() error {
		for work.Err() == nil {
			if err := w.Repository.Backfill(work, w.Target); err != nil && work.Err() == nil {
				w.Logger.Warn("object replication seed retry")
			}
			if wait(work, 5*time.Second) != nil {
				return nil
			}
		}
		return nil
	})
	return group.Wait()
}

func (w Worker) once(parent context.Context, c Candidate) error {
	if !c.Valid() || c.Target != w.Target {
		return ErrChanged
	}
	ctx, cancel := context.WithTimeout(parent, w.CopyTimeout)
	defer cancel()
	finished := make(chan struct{})
	renewed := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(Lease / 4)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				renewed <- ctx.Err()
				return
			case <-finished:
				renewed <- nil
				return
			case <-ticker.C:
				if err := w.Repository.Renew(ctx, c); err != nil {
					cancel()
					renewed <- err
					return
				}
			}
		}
	}()
	receipt, copyErr := w.Copier.Copy(ctx, c)
	close(finished)
	renewErr := <-renewed
	if copyErr == nil {
		copyErr = renewErr
	}
	if copyErr == nil {
		copyErr = w.Repository.Finish(ctx, c, receipt)
	}
	if copyErr != nil && parent.Err() == nil {
		retry, done := context.WithTimeout(parent, 2*time.Second)
		defer done()
		if err := w.Repository.Retry(retry, c); err != nil {
			return errors.Join(copyErr, err)
		}
	}
	return copyErr
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
