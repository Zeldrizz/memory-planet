//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/format"
	auditwire "memoryplanet/contracts/audit"
)

func TestArchiveAuditIsBoundedPrivateAndUsesStableWindow(t *testing.T) {
	ctx := context.Background()
	s, owner := fixture(t)
	id := validatedImport(t, s, owner, []format.Item{{Key: uuid.NewString(), Title: "Audit fixture"}})
	cutoff := time.Now().UTC().Truncate(time.Microsecond)
	window := auditwire.Window{Cutoff: cutoff, CreatedAt: cutoff, ID: "ffffffff-ffff-ffff-ffff-ffffffffffff"}
	page, err := s.AuditWindow(ctx, owner.ID, window)
	if err != nil || len(page.Items) != 1 || page.Items[0].Action != "import.created" ||
		page.Items[0].EntityID != id {
		t.Fatal("admission audit", page, err)
	}
	for range 70 {
		if _, err = s.Pool.Exec(
			ctx,
			`INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,created_at)
   VALUES($1,$1,'fixture.test','import',$2,$3)`,
			owner.ID,
			id,
			cutoff.Add(-time.Second),
		); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.Pool.Exec(
		ctx,
		`INSERT INTO app.audit_events(owner_id,action,entity_type,entity_id,created_at)
   VALUES($1,'fixture.future','import',$2,$3)`,
		owner.ID,
		id,
		cutoff.Add(time.Second),
	); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for {
		page, err = s.AuditWindow(ctx, owner.ID, window)
		if err != nil || len(page.Items) > 51 {
			t.Fatal(page, err)
		}
		if len(page.Items) == 0 {
			break
		}
		for _, item := range page.Items {
			if seen[item.ID] || item.Action == "fixture.future" {
				t.Fatal("duplicate or cutoff escape", item)
			}
			seen[item.ID] = true
		}
		last := page.Items[len(page.Items)-1]
		window.CreatedAt = last.CreatedAt
		window.ID = last.ID
	}
	if len(seen) != 71 {
		t.Fatal("lost audit records", len(seen))
	}
	private, err := s.AuditWindow(
		ctx,
		uuid.NewString(),
		auditwire.Window{Cutoff: cutoff, CreatedAt: cutoff, ID: "ffffffff-ffff-ffff-ffff-ffffffffffff"},
	)
	if err != nil || len(private.Items) != 0 {
		t.Fatal("foreign audit exposed", private, err)
	}
}
