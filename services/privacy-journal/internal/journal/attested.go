package journal

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/privacy-journal/internal/witness"
)

// ReceiptWitness is independent of the two journal volumes and their backups.
// Attest derives a fresh root; Certified only checks an immutable continuation.
type ReceiptWitness interface {
	Append(context.Context, wire.Envelope) (wire.Receipt, error)
	Attest(context.Context, wire.ManifestSummary) error
	Certified(context.Context, wire.ManifestSummary) error
	Ready(context.Context) error
	Close()
}

type durableBackend interface {
	Backend
	Close() error
}

type manifestRequestKey struct{}

type attestation struct {
	request   string
	done      chan struct{}
	limit     int
	bootstrap bool
	page      wire.ManifestPage
	err       error
}

// Attested requires both fsync copies and an independent conditional commit.
// The initial full comparison gates writes. Later complete manifest walks get
// a new independent comparison; saved certificates authorize only continuations.
type Attested struct {
	data        durableBackend
	witness     ReceiptWitness
	mu          sync.Mutex
	initialized bool
	closing     bool
	job         *attestation
	lifetime    context.Context
	cancel      context.CancelFunc
	workers     sync.WaitGroup
}

func NewAttested(data durableBackend, witness ReceiptWitness) *Attested {
	lifetime, cancel := context.WithCancel(context.Background())
	return &Attested{data: data, witness: witness, lifetime: lifetime, cancel: cancel}
}

func (s *Attested) Append(ctx context.Context, event Envelope) (Receipt, error) {
	s.mu.Lock()
	allowed := s.initialized && !s.closing
	s.mu.Unlock()
	if !allowed {
		return Receipt{}, ErrUnavailable
	}
	var receipts [2]Receipt
	var failures [2]error
	var group sync.WaitGroup
	group.Go(func() { receipts[0], failures[0] = s.data.Append(ctx, event) })
	group.Go(func() { receipts[1], failures[1] = s.witness.Append(ctx, event) })
	group.Wait()
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	for _, err := range failures {
		if errors.Is(err, ErrConflict) || errors.Is(err, witness.ErrConflict) {
			return Receipt{}, ErrConflict
		}
		if err != nil {
			return Receipt{}, ErrUnavailable
		}
	}
	raw, err := event.Encode()
	if err != nil {
		return Receipt{}, err
	}
	expected := Receipt{ID: event.ID, Reference: wire.HexHash(raw)}
	if receipts[0] != expected || receipts[1] != expected {
		return Receipt{}, ErrCorrupt
	}
	return expected, nil
}

func (s *Attested) Read(ctx context.Context, id string) ([]byte, Envelope, error) {
	return s.data.Read(ctx, id)
}

func summary(page wire.ManifestPage) wire.ManifestSummary {
	return wire.ManifestSummary{SnapshotID: page.SnapshotID, Count: page.Count, Digest: page.Digest}
}

// begin joins one publication. A delivered result is consumed, so a later
// first-page request cannot reuse proof captured before newer acknowledgements.
func (s *Attested) begin(limit int, bootstrap bool, request string) (*attestation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, ErrUnavailable
	}
	if s.job != nil {
		if s.job.limit == limit && s.job.bootstrap == bootstrap && s.job.request == request {
			return s.job, nil
		}
		select {
		case <-s.job.done:
			s.job = nil
		default:
			return nil, ErrSnapshotBusy
		}
	}
	job := &attestation{done: make(chan struct{}), limit: limit, bootstrap: bootstrap, request: request}
	s.job = job
	s.workers.Add(1)
	go s.publish(job)
	return job, nil
}

func (s *Attested) publish(job *attestation) {
	defer s.workers.Done()
	// Work outlives a short regional HTTP request, but not shutdown or this
	// bounded operation. No acknowledgement waits for a full history scan.
	ctx, cancel := context.WithTimeout(s.lifetime, 30*time.Minute)
	defer cancel()
	for {
		job.page, job.err = s.data.Page(ctx, "", job.limit)
		if !errors.Is(job.err, ErrSnapshotStale) && !errors.Is(job.err, ErrSnapshotBusy) {
			break
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			job.err = ctx.Err()
		case <-timer.C:
			continue
		}
		break
	}
	if job.err == nil {
		job.err = s.witness.Attest(ctx, summary(job.page))
	}
	s.mu.Lock()
	if job.bootstrap {
		if job.err == nil {
			s.initialized = true
		}
		if s.job == job {
			s.job = nil
		}
	}
	close(job.done)
	s.mu.Unlock()
}

func (s *Attested) initialize(ctx context.Context) error {
	s.mu.Lock()
	initialized, closing := s.initialized, s.closing
	s.mu.Unlock()
	if closing {
		return ErrUnavailable
	}
	if !initialized {
		job, err := s.begin(wire.MaxManifestPage, true, "bootstrap")
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-job.done:
			if job.err != nil {
				return ErrUnavailable
			}
		}
	}
	return nil
}

func (s *Attested) Ready(ctx context.Context) error {
	if err := s.initialize(ctx); err != nil {
		return err
	}
	if err := s.witness.Ready(ctx); err != nil {
		return ErrUnavailable
	}
	return s.data.Ready(ctx)
}

func (s *Attested) Page(ctx context.Context, cursor string, limit int) (wire.ManifestPage, error) {
	if limit < 1 || limit > wire.MaxManifestPage {
		return wire.ManifestPage{}, ErrCursor
	}
	if cursor != "" {
		page, err := s.data.Page(ctx, cursor, limit)
		if err != nil {
			return wire.ManifestPage{}, err
		}
		if err := s.witness.Certified(ctx, summary(page)); err != nil {
			return wire.ManifestPage{}, ErrUnavailable
		}
		return page, nil
	}
	if err := s.initialize(ctx); err != nil {
		return wire.ManifestPage{}, err
	}
	request, _ := ctx.Value(manifestRequestKey{}).(string)
	if request == "" {
		request = uuid.NewString()
	}
	job, err := s.begin(limit, false, request)
	if err != nil {
		return wire.ManifestPage{}, err
	}
	// Publish a retry response before the short HTTP transport expires. A retry
	// with the same request ID joins this work; a new walk gets a fresh check.
	wait := time.NewTimer(100 * time.Millisecond)
	defer wait.Stop()
	select {
	case <-ctx.Done():
		return wire.ManifestPage{}, ctx.Err()
	case <-wait.C:
		return wire.ManifestPage{}, ErrSnapshotStale
	case <-job.done:
	}
	s.mu.Lock()
	if s.job == job {
		s.job = nil
	}
	s.mu.Unlock()
	if job.err != nil {
		return wire.ManifestPage{}, ErrUnavailable
	}
	return job.page, nil
}

func (s *Attested) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	s.cancel()
	s.mu.Unlock()
	s.workers.Wait()
	err := s.data.Close()
	s.witness.Close()
	return err
}
