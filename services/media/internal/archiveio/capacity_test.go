package archiveio

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

type capacityTestQueue struct {
	batch    *CapacityBatch
	advanced []string
}

func (q *capacityTestQueue) ClaimArchiveCapacity(context.Context) (*CapacityBatch, error) {
	return q.batch, nil
}
func (q *capacityTestQueue) AdvanceArchiveCapacity(_ context.Context, token string) error {
	q.advanced = append(q.advanced, token)
	return nil
}

type capacityTestAuthority func(context.Context, string, string) (wire.Proof, error)

func (f capacityTestAuthority) Proof(ctx context.Context, id, owner string) (wire.Proof, error) {
	return f(ctx, id, owner)
}

type capacityTestCloser func(context.Context, wire.Workflow) (wire.CloseReceipt, error)

func (f capacityTestCloser) Close(ctx context.Context, w wire.Workflow) (wire.CloseReceipt, error) {
	return f(ctx, w)
}

func TestCapacityReconciliationRequiresCanonicalClosedWorkflow(t *testing.T) {
	for _, scenario := range []string{"active", "expired", "closed", "wrong-owner", "wrong-id", "wrong-kind", "wrong-generation", "wrong-epoch", "missing-proof", "cleanup-failed"} {
		t.Run(scenario, func(t *testing.T) {
			w := wire.Workflow{ID: uuid.NewString(), OwnerID: uuid.NewString(), Kind: "EXPORT", Generation: 1, OwnerGeneration: 1, RecoveryEpoch: uuid.NewString()}
			q := &capacityTestQueue{batch: &CapacityBatch{Token: uuid.NewString(), Workflows: []wire.Workflow{w}}}
			closed := 0
			r := CapacityReconciler{Repository: q, Epoch: w.RecoveryEpoch,
				Authority: capacityTestAuthority(func(_ context.Context, id, owner string) (wire.Proof, error) {
					if id != w.ID || owner != w.OwnerID {
						t.Fatal("wrong authority routing")
					}
					p := wire.Proof{Workflow: w, Closed: scenario != "active" && scenario != "expired", ExpiresAt: time.Now().Add(-time.Hour)}
					p.Generation++
					switch scenario {
					case "wrong-owner":
						p.OwnerID = uuid.NewString()
					case "wrong-id":
						p.ID = uuid.NewString()
					case "wrong-kind":
						p.Kind = "IMPORT"
					case "wrong-generation":
						p.OwnerGeneration++
					case "wrong-epoch":
						p.RecoveryEpoch = uuid.NewString()
					case "missing-proof":
						return wire.Proof{}, fault.New("resource_not_found")
					}
					return p, nil
				}),
				Closer: capacityTestCloser(func(_ context.Context, actual wire.Workflow) (wire.CloseReceipt, error) {
					expected := w
					expected.Generation++
					if actual != expected {
						t.Fatal("wrong close generation", actual)
					}
					closed++
					if scenario == "cleanup-failed" {
						return wire.CloseReceipt{}, fault.New("dependency_unavailable")
					}
					return wire.CloseReceipt{Workflow: actual, Closed: true, Complete: true}, nil
				}),
			}
			err := r.Once(t.Context())
			wantsClose := scenario == "closed" || scenario == "cleanup-failed"
			if (closed == 1) != wantsClose {
				t.Fatal("unsafe or missing closure", closed, err)
			}
			wantsError := scenario != "active" && scenario != "expired" && scenario != "closed"
			if (err != nil) != wantsError || len(q.advanced) != 1 || q.advanced[0] != q.batch.Token {
				t.Fatal("item failure blocked fair progress", q.advanced, err)
			}
		})
	}
}

func TestCapacityReconciliationDoesNotCommitAnInterruptedVisit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := wire.Workflow{ID: uuid.NewString(), OwnerID: uuid.NewString(), Kind: "EXPORT", Generation: 1, OwnerGeneration: 1, RecoveryEpoch: uuid.NewString()}
	q := &capacityTestQueue{batch: &CapacityBatch{Token: uuid.NewString(), Workflows: []wire.Workflow{w, w}}}
	calls := 0
	r := CapacityReconciler{Repository: q, Epoch: w.RecoveryEpoch,
		Authority: capacityTestAuthority(func(context.Context, string, string) (wire.Proof, error) {
			calls++
			cancel()
			return wire.Proof{}, context.Canceled
		}),
		Closer: capacityTestCloser(func(context.Context, wire.Workflow) (wire.CloseReceipt, error) {
			t.Fatal("cancelled authority allowed cleanup")
			return wire.CloseReceipt{}, nil
		}),
	}
	if err := r.Once(ctx); err == nil || calls != 1 || len(q.advanced) != 0 {
		t.Fatal("cancelled visit skipped unvisited items", calls, q.advanced, err)
	}
}
