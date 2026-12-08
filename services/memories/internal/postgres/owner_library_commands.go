package postgres

import (
	"context"
	"slices"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// Each variant contains only its domain input. The enum and table mapping are
// closed; the durable payload cannot select an SQL statement or a Go function.
type ownerLibraryData struct {
	Kind        library.Kind   `json:"kind"`
	Input       *library.Input `json:"input,omitempty"`
	Groups      []string       `json:"groups,omitempty"`
	Destination string         `json:"destination,omitempty"`
	MemberID    string         `json:"member_id,omitempty"`
	MemoryID    string         `json:"memory_id,omitempty"`
	Add         bool           `json:"add,omitempty"`
}

func libraryRoute(kind library.Kind) string {
	switch kind {
	case library.Category:
		return "/api/v1/access-categories"
	case library.Group:
		return "/api/v1/audience-groups"
	case library.Tag:
		return "/api/v1/tags"
	case library.Collection:
		return "/api/v1/collections"
	}
	return ""
}

func (d ownerCommandData) validateLibrary(scope string) error {
	in := d.Library
	path := libraryRoute(in.Kind)
	if (d.Kind != "SET_GROUP_MEMBER" && in.MemberID != "") || path == "" || d.Input != nil || len(d.Patch) != 0 || len(d.Media) != 0 || d.Action != "" {
		return fault.New("invalid_request")
	}
	if d.Kind == "CREATE_LIBRARY" || d.Kind == "UPDATE_LIBRARY" {
		if in.Input == nil || in.Groups != nil || in.Destination != "" || in.MemoryID != "" || in.Add {
			return fault.New("invalid_request")
		}
		if err := in.Input.Validate(in.Kind); err != nil {
			return err
		}
		if d.Kind == "CREATE_LIBRARY" {
			if d.ID != "" || d.Version != 0 || scope != "POST "+path {
				return fault.New("invalid_request")
			}
		} else if !canonicalID(d.ID) || d.Version < 1 || scope != "PATCH "+path+"/"+d.ID {
			return fault.New("invalid_request")
		}
		return nil
	}
	if !canonicalID(d.ID) || d.Version < 1 || in.Input != nil {
		return fault.New("invalid_request")
	}
	path += "/" + d.ID
	switch d.Kind {
	case "DELETE_LIBRARY":
		expected := "DELETE " + path
		if in.Kind == library.Category {
			expected = "POST " + path + "/deletion"
		} else if in.Destination != "" {
			return fault.New("invalid_request")
		}
		if scope != expected || in.Groups != nil || in.MemoryID != "" || in.Add ||
			(in.Destination != "" && !canonicalID(in.Destination)) {
			return fault.New("invalid_request")
		}
	case "REPLACE_GRANTS":
		if in.Kind != library.Category || in.Destination != "" || in.MemoryID != "" || in.Add || scope != "PUT "+path+"/grants" {
			return fault.New("invalid_request")
		}
		return library.ValidateIDs(in.Groups)
	case "SET_GROUP_MEMBER":
		method := "DELETE "
		if in.Add {
			method = "PUT "
		}
		if in.Kind != library.Group || !canonicalID(in.MemberID) || in.Groups != nil || in.Destination != "" || in.MemoryID != "" || scope != method+path+"/members/"+in.MemberID {
			return fault.New("invalid_request")
		}
	case "SET_COLLECTION_MEMORY":
		method := "DELETE "
		if in.Add {
			method = "PUT "
		}
		if in.Kind != library.Collection || !canonicalID(in.MemoryID) || in.Groups != nil || in.Destination != "" || scope != method+path+"/memories/"+in.MemoryID {
			return fault.New("invalid_request")
		}
	default:
		return fault.New("invalid_request")
	}
	return nil
}

func (d ownerCommandData) participants(actor, owner string) []string {
	out := []string{actor, owner}
	if d.Library != nil && d.Library.MemberID != "" {
		out = append(out, d.Library.MemberID)
	}
	if d.Library != nil && d.Library.Input != nil {
		for _, member := range d.Library.Input.Members {
			out = append(out, member.UserID)
		}
	}
	return out
}

func (d ownerCommandData) ownerTable() string {
	if d.Material != nil && d.Kind != "APPLY_MEDIA_METADATA" {
		return "app.attachment_slots"
	}
	if d.Library != nil {
		return libraryTable(d.Library.Kind)
	}
	return "app.memories"
}

func checkOwnerRow(ctx context.Context, tx pgx.Tx, table, id, owner string) error {
	var actual string
	if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM `+table+` WHERE id=$1`, id).Scan(&actual); err != nil {
		return err
	}
	if actual != owner {
		return fault.New("resource_not_found")
	}
	return nil
}

func (d ownerCommandData) checkOwner(ctx context.Context, tx pgx.Tx, w ownerCommandWorkflow) error {
	if d.Material != nil {
		return d.checkMaterialOwner(ctx, tx, w)
	}
	if d.Library != nil && d.Kind != "SET_COLLECTION_MEMORY" && w.actor != w.target {
		// Album editing permission never grants its owner's library settings.
		return fault.New("operation_not_allowed")
	}
	if d.ID != "" {
		if err := checkOwnerRow(ctx, tx, d.ownerTable(), d.ID, w.target); err != nil {
			return err
		}
	}
	if d.Kind == "START_UPLOAD" {
		return requireOwnedMemoryGraph(ctx, tx, w.target, d.ID)
	}
	if d.Kind == "SET_COLLECTION_MEMORY" {
		// Linking changes neither the billing owner nor the resource's shard.
		return checkOwnerRow(ctx, tx, "app.memories", d.Library.MemoryID, w.target)
	}
	return nil
}

func (d ownerCommandData) applyLibrary(ctx context.Context, s *Store, c memory.Command, keys security.Keyring) (memory.Mutation, error) {
	in := d.Library
	if in == nil {
		return memory.Mutation{}, fault.New("state_conflict")
	}
	switch d.Kind {
	case "CREATE_LIBRARY":
		return s.CreateLibrary(ctx, c, in.Kind, *in.Input)
	case "UPDATE_LIBRARY":
		return s.UpdateLibrary(ctx, c, d.ID, d.Version, in.Kind, *in.Input, keys)
	case "DELETE_LIBRARY":
		return s.DeleteLibrary(ctx, c, d.ID, d.Version, in.Kind, in.Destination, keys)
	case "REPLACE_GRANTS":
		return s.ReplaceGrants(ctx, c, d.ID, d.Version, in.Groups, keys)
	case "SET_GROUP_MEMBER":
		return s.SetMembership(ctx, c, d.ID, in.MemberID, d.Version, in.Add, keys)
	case "SET_COLLECTION_MEMORY":
		return s.SetCollectionMemory(ctx, c, d.ID, in.MemoryID, d.Version, in.Add, keys)
	}
	return memory.Mutation{}, fault.New("state_conflict")
}

func cloneLibraryInput(in library.Input) *library.Input {
	in.Members = slices.Clone(in.Members)
	return &in
}

func (r *RoutedCommands) CreateLibrary(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, kind library.Kind, in library.Input) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "CREATE_LIBRARY", Library: &ownerLibraryData{Kind: kind, Input: cloneLibraryInput(in)}})
}
func (r *RoutedCommands) UpdateLibrary(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64, kind library.Kind, in library.Input) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "UPDATE_LIBRARY", ID: id, Version: version, Library: &ownerLibraryData{Kind: kind, Input: cloneLibraryInput(in)}})
}
func (r *RoutedCommands) DeleteLibrary(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64, kind library.Kind, destination string) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "DELETE_LIBRARY", ID: id, Version: version, Library: &ownerLibraryData{Kind: kind, Destination: destination}})
}
func (r *RoutedCommands) ReplaceGrants(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64, groups []string) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "REPLACE_GRANTS", ID: id, Version: version, Library: &ownerLibraryData{Kind: library.Category, Groups: slices.Clone(groups)}})
}
func (r *RoutedCommands) SetCollectionMemory(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, collectionID, memoryID string, version int64, add bool) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "SET_COLLECTION_MEMORY", ID: collectionID, Version: version, Library: &ownerLibraryData{Kind: library.Collection, MemoryID: memoryID, Add: add}})
}

// Group membership is owned by its group creator. A friendship or block change
// uses the same account locks on this primary, so a stale grant cannot win later.
func (r *RoutedCommands) SetMembership(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, groupID, peer string, version int64, add bool) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "SET_GROUP_MEMBER", ID: groupID, Version: version, Library: &ownerLibraryData{Kind: library.Group, MemberID: peer, Add: add}})
}
