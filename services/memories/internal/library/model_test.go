package library

import (
	"testing"

	"github.com/google/uuid"
)

func TestMemberPermissionsDefaultToViewing(t *testing.T) {
	friend := uuid.NewString()
	in := Input{Title: "Album", Members: []Member{{UserID: friend}}}
	if err := in.Validate(Collection); err != nil || in.Members[0].Role != "viewer" {
		t.Fatal("default permission is not view-only", err)
	}
	for _, members := range [][]Member{
		{{UserID: friend, Role: "owner"}},
		{{UserID: friend, Role: "viewer"}, {UserID: friend, Role: "editor"}},
		{{UserID: "invalid", Role: "editor"}},
	} {
		input := Input{Title: "Album", Members: members}
		if err := input.Validate(Collection); err == nil {
			t.Fatal("invalid grant accepted", members)
		}
	}
}
