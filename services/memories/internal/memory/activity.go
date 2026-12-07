package memory

import (
	"reflect"
	"slices"
	"time"
)

// Activity describes a committed action without retaining old private content.
// Field names are a bounded vocabulary, never user-provided strings or values.
type Activity struct {
	ID        string    `json:"id"`
	ActorID   *string   `json:"actor_id"`
	ActorName string    `json:"actor_name"`
	Action    string    `json:"action"`
	Fields    []string  `json:"fields"`
	CreatedAt time.Time `json:"created_at"`
}

func (a Activity) Key() string {
	return a.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + a.ID
}

// ChangedFields compares persisted input, including normalized dates and access.
// Submitting an unchanged form must not claim that its description was changed.
func ChangedFields(before, after Input) []string {
	fields := []string{}
	for _, field := range []struct {
		name          string
		before, after any
	}{
		{"title", before.Title, after.Title},
		{"body_markdown", before.Body, after.Body},
		{"location", before.Location, after.Location},
		{"capture_time", before.Capture, after.Capture},
		{"category_id", before.CategoryID, after.CategoryID},
		{"tag_ids", sortedIDs(before.TagIDs), sortedIDs(after.TagIDs)},
		{"collection_ids", sortedIDs(before.CollectionIDs), sortedIDs(after.CollectionIDs)},
	} {
		if !reflect.DeepEqual(field.before, field.after) {
			fields = append(fields, field.name)
		}
	}
	return fields
}

func sortedIDs(ids []string) []string {
	out := append([]string{}, ids...)
	slices.Sort(out)
	return out
}
