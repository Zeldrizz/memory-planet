package postgres

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/library"
	security "memoryplanet/platform/securetoken"
)

func TestLibraryPageByteBudgetKeepsEveryMemberAndContinuation(t *testing.T) {
	keys := security.Keyring{Current: "page", Keys: map[string][]byte{"page": []byte(strings.Repeat("k", 32))}}
	actor := uuid.NewString()
	epoch := uuid.NewString()
	q, err := libraryQuery(keys, actor, library.Collection, false, nil, epoch, 1, 10, "")
	if err != nil {
		t.Fatal(err)
	}
	members := make([]library.Member, 1000)
	for i := range members {
		members[i] = library.Member{UserID: uuid.NewString(), Role: "editor"}
	}
	nodes := []library.Node{}
	for i := range 3 {
		nodes = append(nodes, library.Node{ID: fmt.Sprintf("%08x-0000-4000-8000-000000000001", i+1),
			Title: strings.Repeat("&", 200), Description: strings.Repeat("&", 2000), Members: members})
	}
	page, err := libraryPage(keys, q, nodes)
	raw, encodeErr := json.Marshal(page)
	if err != nil || encodeErr != nil || len(raw) > libraryBodyBudgetBytes || len(page.Items) != 1 ||
		len(page.Items[0].Members) != len(members) || page.NextCursor == "" {
		t.Fatal("page was oversized or member list was clipped", len(raw), len(page.Items), err, encodeErr)
	}
	continued, err := libraryQuery(keys, actor, library.Collection, false, nil, epoch, 1, 10, page.NextCursor)
	if err != nil || continued.After != nodes[0].ID || !continued.Cutoff.Equal(q.Cutoff) {
		t.Fatal("byte-limited page skipped its continuation", continued, err)
	}
}

func TestLibraryMergeBoundsGlobalCandidates(t *testing.T) {
	order := func(a, b library.Node) int { return cmp.Compare(a.ID, b.ID) }
	merged := newBoundedMerge(11, order)
	all := []library.Node{}
	var work sync.WaitGroup
	for batch := range 71 {
		nodes := []library.Node{}
		for index := range 31 {
			nodes = append(nodes, library.Node{ID: fmt.Sprintf("%08x-0000-4000-8000-%012x", index, batch)})
		}
		all = append(all, nodes...)
		work.Go(func() { merged.add(nodes) })
	}
	work.Wait()
	slices.SortFunc(all, order)
	if got := merged.items(); len(merged.candidates) != 11 || !slices.EqualFunc(got, all[:11], func(a, b library.Node) bool { return a.ID == b.ID }) {
		t.Fatal("bounded merge differs from full sort", got)
	}
}
