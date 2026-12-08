package postgres

import (
	"bytes"
	"encoding/json"
	security "memoryplanet/platform/securetoken"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

func TestProjectionPageKeepsWholeRowsAndContinuation(t *testing.T) {
	actor := uuid.NewString()
	keys := testProjectionKeys()
	q, err := paging.Decode(keys, actor, "projection-fixture", "", 100, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rows := []memory.Activity{{ID: uuid.NewString(), Action: "memory.updated", ActorName: strings.Repeat("Я", 40000)}, {ID: uuid.NewString(), Action: "memory.updated", ActorName: strings.Repeat("Ю", 40000)}}
	page, err := projectionPage(keys, q, rows, func(row memory.Activity) string { return row.ID })
	if err != nil || len(page.Items) != 1 || page.NextCursor == "" || page.Items[0].ActorName != rows[0].ActorName {
		t.Fatal("row clipped", len(page.Items), err)
	}
	raw, _ := json.Marshal(page)
	if len(raw) > projectionBodyBudgetBytes {
		t.Fatal("wire budget exceeded", len(raw))
	}
	next, err := paging.Decode(keys, actor, "projection-fixture", page.NextCursor, 100, time.Now())
	if err != nil || next.After != rows[0].ID || !next.Cutoff.Equal(q.Cutoff) {
		t.Fatal("continuation lost", next, err)
	}
	rows[0].ActorName = strings.Repeat("Я", projectionBodyBudgetBytes)
	if _, err = projectionPage(keys, q, rows, func(row memory.Activity) string { return row.ID }); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("oversized row accepted", err)
	}
}
func TestProjectionCursorsRejectMalformedSeekKeys(t *testing.T) {
	keys := testProjectionKeys()
	actor, owner, id := uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, after := range []string{"authors:not-a-uuid", "unknown:" + id} {
		q, err := facetQuery(keys, actor, "route", 1, "")
		if err != nil {
			t.Fatal(err)
		}
		page, err := paging.Complete(keys, q, []string{after, "more"}, func(s string) string { return s })
		if err != nil {
			t.Fatal(err)
		}
		if _, err = facetQuery(keys, actor, "route", 1, page.NextCursor); fault.Code(err) != "invalid_cursor" {
			t.Fatal("malformed facet position accepted", err)
		}
	}
	q, err := activityQuery(keys, actor, owner, id, "route", 1, "")
	if err != nil {
		t.Fatal(err)
	}
	page, err := paging.Complete(keys, q, []string{"broken|" + id, "more"}, func(s string) string { return s })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = activityQuery(keys, actor, owner, id, "route", 1, page.NextCursor); fault.Code(err) != "invalid_cursor" {
		t.Fatal("malformed activity position accepted", err)
	}
}

func testProjectionKeys() security.Keyring {
	return security.Keyring{Current: "projection", Keys: map[string][]byte{"projection": bytes.Repeat([]byte{9}, 32)}}
}
