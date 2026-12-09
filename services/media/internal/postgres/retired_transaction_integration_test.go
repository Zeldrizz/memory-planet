//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	attachments "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/storage"
)

func TestRetiredKeyUsesOneOwnerTransactionOnPool(t *testing.T) {
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(t.Context(), in, status); err != nil {
		t.Fatal(err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: in.Fence}
	if _, err := store.ApplyAction(t.Context(), action); err != nil {
		t.Fatal(err)
	}
	var key string
	if err := store.Pool.QueryRow(t.Context(), `UPDATE app.blob_objects SET state='RETIRED',actual_bytes=128,retirement_id=$2
        WHERE id=(SELECT original_blob_id FROM app.physical_assets WHERE id=$1) RETURNING object_key`, in.Fence.AssetID, action.ID).Scan(&key); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	type outcome struct {
		claim *storage.DeleteClaim
		err   error
	}
	result := make(chan outcome, 1)
	go func() { claim, err := store.RetiredKey(ctx, key); result <- outcome{claim, err} }()
	// Inspect only lock metadata, not SQL parameters or object identifiers.
	blockedByOwnIdleRoot := false
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case out := <-result:
			if out.err != nil || out.claim == nil || blockedByOwnIdleRoot {
				t.Fatalf("retired lookup did not reuse its owner transaction: blocked_by_own_idle_root=%t, claim_present=%t, error=%v", blockedByOwnIdleRoot, out.claim != nil, out.err)
			}
			return
		case <-ticker.C:
			var blocked bool
			if err := store.Pool.QueryRow(t.Context(), `SELECT EXISTS(
                SELECT 1 FROM pg_stat_activity waiting JOIN pg_stat_activity holding
                  ON holding.pid=ANY(pg_blocking_pids(waiting.pid))
                WHERE waiting.datname=current_database() AND holding.datname=waiting.datname
                  AND waiting.usename=current_user AND holding.usename=current_user
                  AND waiting.wait_event_type='Lock' AND holding.state='idle in transaction')`).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			blockedByOwnIdleRoot = blockedByOwnIdleRoot || blocked
		}
	}
}
