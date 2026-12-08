package postgres

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/memory"
	security "memoryplanet/platform/securetoken"
)

func TestMergedSummaryResponseBudget(t *testing.T) {
	keys := security.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{9}, 32)}}
	now := time.Now().UTC()
	position := security.Cursor{Actor: uuid.NewString(), Filter: "scope", Cutoff: now, CreatedAt: now, ExpiresAt: now.Add(time.Minute)}
	items := []memory.Summary{}
	for i := range memory.ListMaxItems + 1 {
		items = append(items, memory.Summary{ID: uuid.NewString(), OwnerID: position.Actor,
			Title: strings.Repeat("<", 200), BodyExcerpt: strings.Repeat("<", 280),
			Location: &memory.Location{Label: strings.Repeat("<", 300)}, CreatedAt: now.Add(-time.Duration(i+1) * time.Second)})
	}
	page, err := summaryPage(items, memory.ListMaxItems, position, keys)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(page)
	if err != nil || len(raw) > memory.ListBodyBudgetBytes || len(page.Items) == 0 || len(page.Items) >= memory.ListMaxItems || page.NextCursor == "" {
		t.Fatal("escaped response did not respect byte budget", len(raw), len(page.Items), err)
	}
	next, err := keys.DecodeCursor(page.NextCursor, position.Actor, position.Filter, now)
	last := page.Items[len(page.Items)-1]
	if err != nil || next.ID != last.ID || !next.CreatedAt.Equal(last.CreatedAt) || !next.Cutoff.Equal(position.Cutoff) {
		t.Fatal("response clipping lost global continuation position", err)
	}
}

func TestSummaryMergeGlobalOrder(t *testing.T) {
	merged := newSummaryMerge(13)
	all := []memory.Summary{}
	base := time.Now().UTC()
	var work sync.WaitGroup
	for batch := range 73 {
		items := []memory.Summary{}
		for index := range 53 {
			items = append(items, memory.Summary{ID: fmt.Sprintf("%08d-%04d", batch, index), CreatedAt: base.Add(-time.Duration(index%11) * time.Second)})
		}
		all = append(all, items...)
		work.Go(func() { merged.add(items) })
	}
	work.Wait()
	slices.SortFunc(all, summaryOrder)
	got := merged.items()
	if len(got) != 13 || len(merged.candidates) != 13 {
		t.Fatal("candidate memory was not bounded", len(got), len(merged.candidates))
	}
	for i, item := range got {
		if item.ID != all[i].ID || !item.CreatedAt.Equal(all[i].CreatedAt) {
			t.Fatal("bounded merge differs from full sort", i)
		}
	}
}
