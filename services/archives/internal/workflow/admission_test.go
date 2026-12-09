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

const (
	admissionOwner = "5a17e002-79ef-4105-a184-1aed251785f0"
	admissionID    = "32f23222-e237-4650-a991-338bc8391230"
)

type competingWorker struct {
	Repository
	record     Record
	reads      int
	admitAfter int
	references []Reference
}

func (r *competingWorker) BeginExport(context.Context, Command, identity.AccountStatus) (Record, error) {
	return r.record, nil
}
func (r *competingWorker) Claim(_ context.Context, ref Reference) (*Lease, error) {
	r.references = append(r.references, ref)
	return nil, nil
}
func (r *competingWorker) Workflow(_ context.Context, ref Reference) (Record, error) {
	r.references = append(r.references, ref)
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
		repo.record.ID = admissionID
		repo.record.OwnerID = admissionOwner
		coordinator := Coordinator{Repository: repo, Identity: admissionIdentity{}}
		out, err := coordinator.CreateExport(context.Background(), Command{OwnerID: admissionOwner})
		if err != nil || out.ID != admissionID || out.State != "PENDING" || repo.reads != 2 {
			t.Fatalf("competing admission not observed: %#v, %v; reads=%d", out, err, repo.reads)
		}
		for _, ref := range repo.references {
			if ref != (Reference{OwnerID: admissionOwner, ID: admissionID}) {
				t.Fatal("admission dropped the authenticated owner", ref)
			}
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
			repo.record.ID, repo.record.OwnerID = admissionID, admissionOwner
			started := time.Now()
			_, err := (Coordinator{Repository: repo, Identity: admissionIdentity{}}).CreateExport(
				ctx,
				Command{OwnerID: admissionOwner},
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
