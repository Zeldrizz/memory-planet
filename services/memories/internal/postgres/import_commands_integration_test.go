//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestImportRetryPreservesEditsAndNeverRecreatesDeletedContent(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	w := exportWorkflow(s, owner)
	w.Kind = "IMPORT"
	library := wire.ImportLibraryRequest{Workflow: w, Nodes: []wire.ImportNode{
		{Key: uuid.NewString(), Kind: "tag", Name: "Summer"},
		{Key: uuid.NewString(), Kind: "collection", Name: "Holiday"},
		{Key: uuid.NewString(), Kind: "category", Name: "Imported category"},
	}}
	var results [4]wire.ImportLibraryReceipt
	var failures [4]error
	var group sync.WaitGroup
	for i := range results {
		group.Add(1)
		go func() {
			defer group.Done()
			results[i], failures[i] = s.ImportLibrary(ctx, library, dir.statuses[owner])
		}()
	}
	group.Wait()
	for i, out := range results {
		if failures[i] != nil || len(out.Mappings) != 3 || out.Mappings[0].ID != results[0].Mappings[0].ID {
			t.Fatal("duplicate library", out, failures[i])
		}
	}
	content, _ := json.Marshal(memory.Input{Title: "Original title", Body: "Original note"})
	q := wire.ImportMemoryRequest{
		Workflow:    w,
		Key:         uuid.NewString(),
		Content:     content,
		Tags:        []string{library.Nodes[0].Key},
		Collections: []string{library.Nodes[1].Key},
	}
	var memories [4]wire.ImportMemoryReceipt
	for i := range memories {
		group.Add(1)
		go func() { defer group.Done(); memories[i], failures[i] = s.ImportMemory(ctx, q, dir.statuses[owner]) }()
	}
	group.Wait()
	for i, out := range memories {
		if failures[i] != nil || out.MemoryID != memories[0].MemoryID || out.MemoryID == q.Key {
			t.Fatal("duplicate memory", out, failures[i])
		}
	}
	created := memories[0]
	var private bool
	if err := s.Pool.QueryRow(ctx, `SELECT c.is_private_system AND m.state='DRAFT'
        FROM app.memories m JOIN app.access_categories c ON c.id=m.access_category_id WHERE m.id=$1`, created.MemoryID).Scan(&private); err != nil || !private {
		t.Fatal("import did not start private", private, err)
	}
	title := "Edited by owner"
	if err := scoped(t, s, dir, owner, func(r *postgres.Store) error {
		_, err := r.PatchMemory(
			ctx,
			command(owner, "PATCH /api/v1/memories/"+created.MemoryID),
			created.MemoryID,
			1,
			memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}},
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	again, err := s.ImportMemory(ctx, q, dir.statuses[owner])
	if err != nil || again.MemoryID != created.MemoryID {
		t.Fatal(again, err)
	}
	var saved string
	var version int64
	if err = s.Pool.QueryRow(ctx, `SELECT title,version FROM app.memories WHERE id=$1`, created.MemoryID).
		Scan(&saved, &version); err != nil || saved != title ||
		version != 2 {
		t.Fatal("retry overwrote edit", saved, version, err)
	}
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.tags SET name='Renamed',normalized_name='renamed' WHERE id=$1`,
		results[0].Mappings[0].ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ImportLibrary(ctx, library, dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	if err = s.Pool.QueryRow(ctx, `SELECT name FROM app.tags WHERE id=$1`, results[0].Mappings[0].ID).
		Scan(&saved); err != nil ||
		saved != "Renamed" {
		t.Fatal("retry renamed tag", saved, err)
	}
	changed := q
	changed.Content = json.RawMessage(`{"title":"Different content"}`)
	if _, err = s.ImportMemory(ctx, changed, dir.statuses[owner]); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("conflicting replay accepted", err)
	}
	if err = scoped(t, s, dir, owner, func(r *postgres.Store) error {
		_, err := r.TransitionMemory(
			ctx,
			command(owner, "DELETE /api/v1/memories/"+created.MemoryID),
			created.MemoryID,
			2,
			"trash",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ImportMemory(ctx, q, dir.statuses[owner]); fault.Code(err) != "state_conflict" {
		t.Fatal("deleted record recreated", err)
	}
	w.Generation++
	receipt, err := s.CloseImport(ctx, w, dir.statuses[owner])
	if err != nil || !receipt.Closed || !receipt.Complete {
		t.Fatal(receipt, err)
	}
	if _, err = s.ImportLibrary(ctx, library, dir.statuses[owner]); fault.Code(err) != "state_conflict" {
		t.Fatal("closed import accepted library", err)
	}
	q.Workflow = w
	q.Key = uuid.NewString()
	if _, err = s.ImportMemory(ctx, q, dir.statuses[owner]); fault.Code(err) != "state_conflict" {
		t.Fatal("new generation reopened import", err)
	}
}

func TestImportCloseBeforeCreationAndNoAudienceInjection(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	w := exportWorkflow(s, owner)
	w.Kind = "IMPORT"
	if _, err := s.CloseImport(ctx, w, dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	q := wire.ImportMemoryRequest{
		Workflow: w,
		Key:      uuid.NewString(),
		Content:  json.RawMessage(`{"title":"Late"}`),
	}
	if _, err := s.ImportMemory(ctx, q, dir.statuses[owner]); fault.Code(err) != "state_conflict" {
		t.Fatal("late write accepted", err)
	}
	q.Workflow.ID = uuid.NewString()
	q.Content = json.RawMessage(`{"title":"Private","category_id":"` + uuid.NewString() + `"}`)
	if _, err := s.ImportMemory(ctx, q, dir.statuses[owner]); fault.Code(err) != "invalid_request" {
		t.Fatal("destination ACL accepted from ZIP", err)
	}
	q.Content = json.RawMessage(`{"title":"Late"}`)
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.subjects SET tombstoned=true,generation=generation+1 WHERE id=$1`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportMemory(ctx, q, dir.statuses[owner]); err == nil {
		t.Fatal("stale owner admitted after local deletion fence")
	}
}
