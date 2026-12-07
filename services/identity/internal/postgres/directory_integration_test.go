//go:build integration

package postgres_test

import (
	"context"
	"testing"
)

func TestStatusBatchUsesTheSameRowForProfileAndAccessFacts(t *testing.T) {
	store, _ := fixtureStore(t)
	ctx := context.Background()
	active, _ := seedAccount(t, store, false)
	deleting, _ := seedAccount(t, store, false)
	if _, err := store.Pool.Exec(ctx, `UPDATE app.users SET blocked_at=now(),display_name='Shared author',version=version+1 WHERE id=$1`, active); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.users SET state='DELETING',version=version+1 WHERE id=$1`, deleting); err != nil {
		t.Fatal(err)
	}
	batch, err := store.AccountStatusBatch(ctx, []string{active, deleting, active})
	if err != nil || len(batch.Items) != 2 {
		t.Fatalf("batch rows=%d error=%v", len(batch.Items), err)
	}
	for _, item := range batch.Items {
		switch item.ID {
		case active:
			if !item.Blocked || item.State != "ACTIVE" || item.DisplayName != "Shared author" || item.Handle == "" || item.Avatar == "" || item.Version != 2 {
				t.Fatal("profile and current access facts do not match", item)
			}
			single, err := store.AccountStatus(ctx, active)
			if err != nil || single != item {
				t.Fatal("single and batch status contracts differ", err)
			}
		case deleting:
			if item.State != "DELETING" || item.DisplayName != "" || item.Handle != "" || item.Avatar != "" {
				t.Fatal("inactive account exposed a profile", item)
			}
		default:
			t.Fatal("unexpected identity returned")
		}
	}
}
