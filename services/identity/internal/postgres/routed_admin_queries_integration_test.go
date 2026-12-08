//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestRoutedAdminDirectory(t *testing.T) {
	f := registrationDatabaseFor(t, "mp_identity_directory")
	label := "directory_" + uuid.NewString()
	created := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	expected := []string{}
	for node := range 2 {
		for i := range 65 {
			id := accountAdminOwnerID(t, f, node)
			if _, err := f.admins[node].Exec(f.ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state,created_at)
                VALUES($1,$2,$3,$4,'ACTIVE',$5)`, id, fmt.Sprintf("dir%d_%d@example.test", node, i), fmt.Sprintf("dir%d_%d", node, i), label, created); err != nil {
				t.Fatal(err)
			}
			if _, err := f.admins[node].Exec(f.ctx, `INSERT INTO app.account_admin_audit(actor_id,action,reason,created_at)
                VALUES($1,'quota.default','Directory fixture',$2)`, id, created); err != nil {
				t.Fatal(err)
			}
			expected = append(expected, id)
		}
	}
	slices.Sort(expected)
	cutoff := time.Now().UTC()
	seen := []string{}
	q := administration.AccountQuery{Text: label, Status: "active", Cutoff: cutoff}
	for {
		page, err := f.repo.AdminAccounts(f.ctx, q)
		if err != nil || len(page) > 51 {
			t.Fatal("bounded merge", len(page), err)
		}
		more := len(page) > 50
		if more {
			page = page[:50]
		}
		for _, item := range page {
			seen = append(seen, item.ID)
		}
		if !more {
			break
		}
		q.After = page[49].ID
	}
	if !slices.Equal(seen, expected) {
		t.Fatal("merged accounts skipped or repeated an owner", len(seen), len(expected))
	}
	seenAudit := map[string]bool{}
	auditQuery := administration.AuditQuery{Cutoff: cutoff}
	for {
		page, err := f.repo.AdminAudit(f.ctx, auditQuery)
		if err != nil || len(page) > 51 {
			t.Fatal("bounded audit merge", len(page), err)
		}
		more := len(page) > 50
		if more {
			page = page[:50]
		}
		for _, item := range page {
			if seenAudit[item.ID] {
				t.Fatal("audit ID collided", item.ID)
			}
			seenAudit[item.ID] = true
		}
		if !more {
			break
		}
		auditQuery, err = administration.AuditSeek(cutoff, page[49].SeekKey())
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(seenAudit) != 130 {
		t.Fatal("equal timestamps/local sequences lost audit rows", len(seenAudit))
	}
	// Retained source copies must not become a second owner after placement.
	sourceOwner := expected[0] // A duplicate must fall on the first page.
	routeForOwner, err := f.catalog.Owner(sourceOwner)
	if err != nil {
		t.Fatal(err)
	}
	destination := 1 - f.node(routeForOwner.Bucket)
	if _, err := f.admins[destination].Exec(f.ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state,created_at)
        VALUES($1,'retained@example.test','retained',$2,'ACTIVE',$3)`, sourceOwner, label, created); err != nil {
		t.Fatal(err)
	}
	// Select the globally greatest audit UUID, making copy exclusion checks
	// deterministic rather than dependent on a random record's page position.
	var sourceEntry, auditOwner string
	var localNumber int64
	sourceNode := 0
	for node := range 2 {
		var entry, owner string
		var number int64
		if err := f.admins[node].QueryRow(f.ctx, `SELECT entry_id::text,actor_id::text,id FROM app.account_admin_audit ORDER BY entry_id DESC LIMIT 1`).Scan(&entry, &owner, &number); err != nil {
			t.Fatal(err)
		}
		if entry > sourceEntry {
			sourceEntry, auditOwner, localNumber, sourceNode = entry, owner, number, node
		}
	}
	destination = 1 - sourceNode
	if _, err := f.admins[destination].Exec(f.ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state,created_at)
        VALUES($1,$2,$3,$4,'ACTIVE',$5) ON CONFLICT(id) DO NOTHING`, auditOwner, "retained_audit@example.test", "retained_audit", label, created); err != nil {
		t.Fatal(err)
	}
	// Copy keeps both keys despite the destination's colliding sequence.
	if _, err := f.admins[destination].Exec(f.ctx, `INSERT INTO app.account_admin_audit(entry_id,id,actor_id,action,reason,created_at) OVERRIDING SYSTEM VALUE
        VALUES($1,$2,$3,'quota.default','Retained source copy',$4)`, sourceEntry, localNumber, auditOwner, created); err != nil {
		t.Fatal("audit could not retain ID during copy", err)
	}

	q.After = ""
	page, err := f.repo.AdminAccounts(f.ctx, q)
	if err != nil || len(page) != 51 {
		t.Fatal("retained account changed page", err)
	}
	for i, item := range page {
		if item.ID != expected[i] {
			t.Fatal("foreign partition row escaped", item.ID)
		}
	}
	allAudit, err := f.repo.AdminAudit(f.ctx, administration.AuditQuery{Cutoff: cutoff})
	if err != nil || len(allAudit) != 51 || allAudit[0].ID != sourceEntry {
		t.Fatal("first audit page changed after retained copy", err)
	}
	for _, item := range allAudit {
		if item.Reason == "Retained source copy" {
			t.Fatal("foreign partition audit escaped")
		}
	}
	// Even an otherwise empty fenced bucket invalidates a complete listing.
	route, _ := f.catalog.Bucket(0)
	node := f.node(0)
	if _, err := f.admins[node].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=0`); err != nil {
		t.Fatal(err)
	}
	page, err = f.repo.AdminAccounts(f.ctx, q)
	if fault.Code(err) != "dependency_unavailable" || page != nil {
		t.Fatal("partial directory returned as complete", page, err)
	}
	if _, err := f.admins[node].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=0 AND generation=$1`, route.Generation); err != nil {
		t.Fatal(err)
	}
	// Literal LIKE metacharacters must not broaden a search to all users.
	page, err = f.repo.AdminAccounts(f.ctx, administration.AccountQuery{Text: "%", Cutoff: cutoff})
	if err != nil || len(page) != 0 {
		t.Fatal("wildcard injection broadened directory", len(page), err)
	}
	if _, err := f.admins[0].Exec(f.ctx, `UPDATE app.account_admin_audit SET created_at=now()`); err == nil {
		t.Fatal("seek key was mutable")
	}
}

func TestAdminDirectoryRejectsIncompletePageWithPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_directory")
	_, router := identityRouter(t, fixture)
	repo, err := postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	started := time.Now()
	page, err := repo.AdminAccounts(ctx, administration.AccountQuery{Cutoff: time.Now()})
	if err == nil || page != nil {
		t.Fatal("paused primary produced a partial directory", page, err)
	}
	t.Logf("Full directory failed closed in %s with A physically paused", time.Since(started))
}
