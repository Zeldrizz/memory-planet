package memory

import (
	"testing"
	"time"

	"memoryplanet/platform/fault"
)

func TestLifecycleTransitions(t *testing.T) {
	now := time.Date(2026, 9, 28, 12, 0, 0, 0, time.UTC)
	future := now.Add(time.Hour)
	for _, tc := range []struct {
		name, state, previous, action, title string
		location, ready                      bool
		expiry                               *time.Time
		want, privacy, code                  string
	}{
		{name: "publish text", state: "DRAFT", action: "publish", title: "Seoul", location: true, want: "PUBLISHED"},
		{name: "publish media", state: "DRAFT", action: "publish", location: true, ready: true, want: "PUBLISHED"},
		{name: "empty publication", state: "DRAFT", action: "publish", location: true, code: "empty_published_memory"},
		{name: "location required", state: "DRAFT", action: "publish", title: "Seoul", code: "state_conflict"},
		{name: "unpublish", state: "PUBLISHED", action: "unpublish", want: "DRAFT", privacy: "MEMORY_PRIVATE"},
		{name: "trash", state: "PUBLISHED", action: "trash", want: "TRASHED", privacy: "MEMORY_TRASH"},
		{
			name:     "restore published",
			state:    "TRASHED",
			previous: "PUBLISHED",
			action:   "restore",
			title:    "Seoul",
			location: true,
			expiry:   &future,
			want:     "PUBLISHED",
		},
		{
			name:     "restore missing location",
			state:    "TRASHED",
			previous: "PUBLISHED",
			action:   "restore",
			title:    "Seoul",
			expiry:   &future,
			want:     "DRAFT",
		},
		{
			name:     "restore lost media",
			state:    "TRASHED",
			previous: "PUBLISHED",
			action:   "restore",
			location: true,
			expiry:   &future,
			want:     "DRAFT",
		},
		{
			name:     "restore ready media",
			state:    "TRASHED",
			previous: "PUBLISHED",
			action:   "restore",
			location: true,
			ready:    true,
			expiry:   &future,
			want:     "PUBLISHED",
		},
		{name: "expired restore", state: "TRASHED", action: "restore", expiry: &now, code: "state_conflict"},
		{name: "purge", state: "TRASHED", action: "purge", want: "PURGING", privacy: "MEMORY_PURGE"},
		{name: "cannot purge published", state: "PUBLISHED", action: "purge", code: "state_conflict"},
		{name: "unknown", state: "DRAFT", action: "unknown", code: "invalid_request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Record{
				State:         tc.state,
				PreviousState: tc.previous,
				Version:       4,
				PurgeAfter:    tc.expiry,
				Input:         Input{Title: tc.title},
			}
			if tc.location {
				r.Location = &Location{Lon: 127, Lat: 37, Source: "MANUAL"}
			}
			plan, err := r.Transition(4, tc.action, now, tc.ready)
			if tc.code != "" {
				if fault.Code(err) != tc.code {
					t.Fatalf("want %s, got %v", tc.code, err)
				}
				return
			}
			if err != nil || plan.State != tc.want || plan.PrivacyIntent != tc.privacy {
				t.Fatalf("plan=%+v err=%v", plan, err)
			}
			if plan.Restore != (tc.action == "restore") || plan.EnterTrash != (tc.action == "trash") ||
				plan.Purge != (tc.action == "purge") {
				t.Fatalf("wrong persistence effects: %+v", plan)
			}
			if _, err := r.Transition(3, tc.action, now, tc.ready); fault.Code(err) != "version_conflict" {
				t.Fatalf("stale command: %v", err)
			}
		})
	}
}

func TestEditPreservesPublicationAndLockedSnapshot(t *testing.T) {
	r := Record{
		State:   "PUBLISHED",
		Version: 3,
		Input:   Input{Title: "Original", Location: &Location{Lon: 1, Lat: 2, Source: "MANUAL"}},
	}
	title := "Updated"
	in, err := r.Edit(3, Patch{Title: Optional[string]{Set: true, Value: &title}})
	if err != nil || in.Title != title || r.Title != "Original" {
		t.Fatalf("edit=%+v original=%+v error=%v", in, r, err)
	}
	if _, err = r.Edit(
		3,
		Patch{Location: Optional[Location]{Set: true}},
	); fault.Code(
		err,
	) != "validation_failed" {
		t.Fatalf("published location removed: %v", err)
	}
	if _, err = r.Edit(2, Patch{}); fault.Code(err) != "version_conflict" {
		t.Fatalf("stale edit accepted: %v", err)
	}
	r.State = "TRASHED"
	if _, err = r.Edit(3, Patch{}); fault.Code(err) != "state_conflict" {
		t.Fatalf("trash edited: %v", err)
	}
}
