package memory

import (
	"slices"
	"time"

	"memoryplanet/platform/fault"
)

const TrashRetention = 30 * 24 * time.Hour

// Edit validates domain policy against the locked version, without touching storage.
// The caller persists the result and privacy intent in the same transaction.
func (r Record) Edit(version int64, patch Patch) (Input, error) {
	if r.Version != version {
		return Input{}, fault.New("version_conflict")
	}
	if r.State != "DRAFT" && r.State != "PUBLISHED" {
		return Input{}, fault.New("state_conflict")
	}
	in := r.Input
	if in.Capture != nil {
		copy := *in.Capture
		in.Capture = &copy
	}
	if in.Location != nil {
		copy := *in.Location
		in.Location = &copy
	}
	in.TagIDs = slices.Clone(in.TagIDs)
	in.CollectionIDs = slices.Clone(in.CollectionIDs)
	if err := patch.Apply(&in); err != nil {
		return Input{}, err
	}
	if r.State == "PUBLISHED" && in.Location == nil {
		return Input{}, fault.Invalid("location", "Сначала снимите воспоминание с публикации.")
	}
	return in, nil
}

func (r Record) RequiresReadyMedia() bool { return r.State == "PUBLISHED" && !r.HasText() }
func (r Record) ValidatePublication(readyMedia bool) error {
	if r.RequiresReadyMedia() && !readyMedia {
		return fault.New("empty_published_memory")
	}
	return nil
}

// LifecycleChange describes persistence effects, not SQL. Restores always reset
// sharing to private, even when the earlier publication state can be recovered.
type LifecycleChange struct {
	State                      string
	PrivacyIntent              string
	EnterTrash, Restore, Purge bool
}

func (r Record) Transition(
	version int64,
	action string,
	now time.Time,
	readyMedia bool,
) (LifecycleChange, error) {
	out := LifecycleChange{}
	if r.Version != version {
		return out, fault.New("version_conflict")
	}
	switch action {
	case "publish":
		if r.State != "DRAFT" || r.Location == nil {
			return out, fault.New("state_conflict")
		}
		r.State = "PUBLISHED"
		if err := r.ValidatePublication(readyMedia); err != nil {
			return out, err
		}
		out.State = r.State
	case "unpublish":
		if r.State != "PUBLISHED" {
			return out, fault.New("state_conflict")
		}
		out.State, out.PrivacyIntent = "DRAFT", "MEMORY_PRIVATE"
	case "trash":
		if r.State != "DRAFT" && r.State != "PUBLISHED" {
			return out, fault.New("state_conflict")
		}
		out.State, out.PrivacyIntent, out.EnterTrash = "TRASHED", "MEMORY_TRASH", true
	case "restore":
		if r.State != "TRASHED" || r.PurgeAfter == nil || !now.Before(*r.PurgeAfter) {
			return out, fault.New("state_conflict")
		}
		out.State, out.Restore = "DRAFT", true
		if r.PreviousState == "PUBLISHED" && r.Location != nil && (r.HasText() || readyMedia) {
			out.State = "PUBLISHED"
		}
	case "purge":
		if r.State != "TRASHED" {
			return out, fault.New("state_conflict")
		}
		out.State, out.PrivacyIntent, out.Purge = "PURGING", "MEMORY_PURGE", true
	default:
		return out, fault.New("invalid_request")
	}
	return out, nil
}
