package postgres

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

func socialKeys() security.Keyring {
	return security.Keyring{Current: "social", Keys: map[string][]byte{"social": []byte(strings.Repeat("q", 32))}}
}
func TestSocialPageBodyBudgetAndBoundCursor(t *testing.T) {
	actor, epoch := uuid.NewString(), uuid.NewString()
	keys := socialKeys()
	selection := socialSelection{Kind: "friends"}
	q, err := socialQuery(keys, actor, selection, epoch, 1, 3, "")
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]json.RawMessage, 3)
	for i, id := range []string{"00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000003"} {
		rows[i], _ = json.Marshal(map[string]string{"id": id, "display_name": strings.Repeat("x", 50000)})
	}
	page, err := socialPage(keys, q, rows, "id")
	if err != nil || len(page.Items) != 2 || page.NextCursor == "" {
		t.Fatal("body budget lost continuation", len(page.Items), err)
	}
	var row map[string]string
	if err := json.Unmarshal(page.Items[0], &row); err != nil || len(row["display_name"]) != 50000 {
		t.Fatal("profile was truncated", err)
	}
	continued, err := socialQuery(keys, actor, selection, epoch, 1, 3, page.NextCursor)
	if err != nil || continued.After != "00000000-0000-0000-0000-000000000002" {
		t.Fatal("continuation skipped a profile", continued.After, err)
	}
	for _, tc := range []struct {
		actor, epoch string
		version      int64
		selection    socialSelection
	}{
		{uuid.NewString(), epoch, 1, selection}, {actor, uuid.NewString(), 1, selection}, {actor, epoch, 2, selection}, {actor, epoch, 1, socialSelection{Kind: "blocks"}},
	} {
		if _, err := socialQuery(keys, tc.actor, tc.selection, tc.epoch, tc.version, 3, page.NextCursor); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor crossed actor, route or catalogue", err)
		}
	}
	oversized, _ := json.Marshal(map[string]string{"id": uuid.NewString(), "display_name": strings.Repeat("x", libraryBodyBudgetBytes)})
	if _, err := socialPage(keys, q, []json.RawMessage{oversized}, "id"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("oversized profile was silently clipped", err)
	}
	if _, err := socialPage(keys, q, []json.RawMessage{rows[1], rows[0]}, "id"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("unordered rows accepted", err)
	}
	if _, err := socialPage(keys, q, []json.RawMessage{json.RawMessage(`{"id":null}`)}, "id"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("missing projection key accepted", err)
	}
}

func TestAudienceSelectionPreservesDefaultAndExplicitlyEmptyGroups(t *testing.T) {
	actor, category, epoch := uuid.NewString(), uuid.NewString(), uuid.NewString()
	keys := socialKeys()
	defaults, err := audienceSelection(category, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := audienceSelection(category, "", []string{})
	if err != nil || empty.Proposed == nil {
		t.Fatal("empty grants became defaults", err)
	}
	q, err := socialQuery(keys, actor, defaults, epoch, 1, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	rows := []json.RawMessage{json.RawMessage(`{"user_id":"00000000-0000-0000-0000-000000000001"}`), json.RawMessage(`{"user_id":"00000000-0000-0000-0000-000000000002"}`)}
	page, err := socialPage(keys, q, rows, "user_id")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := socialQuery(keys, actor, empty, epoch, 1, 1, page.NextCursor); fault.Code(err) != "invalid_cursor" {
		t.Fatal("default audience cursor reused for an empty audience", err)
	}
	other, _ := audienceSelection(uuid.NewString(), "", nil)
	if _, err := socialQuery(keys, actor, other, epoch, 1, 1, page.NextCursor); fault.Code(err) != "invalid_cursor" {
		t.Fatal("cursor crossed category", err)
	}
	groups := []string{"00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000001"}
	canonical, _ := audienceSelection(category, "", groups)
	if canonical.Proposed[0] != groups[1] || groups[0] != "00000000-0000-0000-0000-000000000002" {
		t.Fatal("selection changed caller storage")
	}
	if _, err := audienceSelection(category, uuid.NewString(), nil); fault.Code(err) != "invalid_request" {
		t.Fatal("ambiguous audience owner accepted", err)
	}
}

func TestGroupMembershipPayloadIsClosedAndRetainsPeer(t *testing.T) {
	group, peer := uuid.NewString(), uuid.NewString()
	for _, add := range []bool{false, true} {
		method := "DELETE"
		if add {
			method = "PUT"
		}
		input := ownerCommandData{Kind: "SET_GROUP_MEMBER", ID: group, Version: 2, Library: &ownerLibraryData{Kind: library.Group, MemberID: peer, Add: add}}
		scope := method + " /api/v1/audience-groups/" + group + "/members/" + peer
		if err := input.validate(scope); err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(input)
		var restored ownerCommandData
		if err := decodeOwnerJSON(raw, &restored); err != nil || restored.Library.MemberID != peer || restored.Library.Add != add {
			t.Fatal("membership intent changed on recovery", err)
		}
		if got := restored.participants(peer, group); len(got) != 3 || got[2] != peer {
			t.Fatal("peer omitted from fresh facts")
		}
		if err := input.validate("PUT /api/v1/collections/" + group + "/memories/" + peer); fault.Code(err) != "invalid_request" {
			t.Fatal("membership could select another domain operation", err)
		}
	}
	input := ownerCommandData{Kind: "CREATE_LIBRARY", Library: &ownerLibraryData{Kind: library.Tag, MemberID: peer, Input: &library.Input{Name: "Tag"}}}
	if err := input.validate("POST /api/v1/tags"); fault.Code(err) != "invalid_request" {
		t.Fatal("membership field smuggled into another command", err)
	}
}
