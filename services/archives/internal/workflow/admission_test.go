package workflow

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type competingWorker struct {
	Repository
	record     Record
	reads      int
	admitAfter int
}

func (r *competingWorker) BeginExport(context.Context, Command, identity.AccountStatus) (Record, error) {
	return r.record, nil
}
func (r *competingWorker) Claim(context.Context, string) (*Lease, error) { return nil, nil }
func (r *competingWorker) Workflow(context.Context, string) (Record, error) {
	r.reads++
	r.record.Admitted = r.reads == r.admitAfter
	return r.record, nil
}
func (r *competingWorker) Status(context.Context, identity.AccountStatus, string) (Status, error) {
	return Status{ID: r.record.ID, State: "PENDING"}, nil
}

type admissionIdentity struct{}

func (admissionIdentity) Status(context.Context, string) (identity.AccountStatus, error) {
	return identity.AccountStatus{}, nil
}
func TestCreateExportObservesCompetingWorkerAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := &competingWorker{admitAfter: 2}
		repo.record.ID = "workflow"
		coordinator := Coordinator{Repository: repo, Identity: admissionIdentity{}}
		out, err := coordinator.CreateExport(context.Background(), Command{})
		if err != nil || out.ID != "workflow" || out.State != "PENDING" || repo.reads != 2 {
			t.Fatalf("competing admission not observed: %#v, %v; reads=%d", out, err, repo.reads)
		}
	})
}
func TestCreateExportLeaseWaitIsBoundedAndCancelable(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			repo := &competingWorker{admitAfter: -1}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if cancelEarly {
				cancel()
			}
			started := time.Now()
			_, err := (Coordinator{Repository: repo, Identity: admissionIdentity{}}).CreateExport(
				ctx,
				Command{},
			)
			expected := context.DeadlineExceeded
			if cancelEarly {
				expected = context.Canceled
			}
			if fault.Code(err) != "dependency_unavailable" || !errors.Is(err, expected) {
				t.Fatalf("lease wait did not preserve cancellation: %v", err)
			}
			if time.Since(started) > 5*time.Second || repo.reads > 50 {
				t.Fatal("unbounded admission polling")
			}
		})
	}
}
