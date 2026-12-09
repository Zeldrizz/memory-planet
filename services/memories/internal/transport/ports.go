package transport

import (
	"context"
	"encoding/json"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/paging"
	"memoryplanet/platform/securetoken"
)

// Repository is the request-scoped application boundary, supplied by the
// composition root. Transport cannot reach SQL, pools or another owner's DB.
type Repository interface {
	EconomyCommands
	MediaMetadata
	OwnerInspection
	UploadCommands
	AttachmentCommands
	MediaCommands
	PrivacyPort
	MemoriesPort
	MemoryCommandsPort
	MapPort
	LibraryPort
	LibraryCommandsPort
	SocialPort
	SocialCommandsPort
}

type PrivacyPort interface {
	PrivacyOperation(ctx context.Context, actor, id string) (map[string]any, error)
}

type MemoriesPort interface {
	ListMemoryActivity(ctx context.Context, actor, id string, limit int, cursor string, keys securetoken.Keyring) (paging.Page[memory.Activity], error)
	Memory(ctx context.Context, actor, id string) (memory.Record, error)
	ListMemories(
		ctx context.Context,
		actor string,
		f memory.Filter,
		limit int,
		cursor string,
		keys securetoken.Keyring,
	) (memory.Page, error)
}

type MemoryCommandsPort interface {
	ReplayPublicCommand(context.Context, memory.Command) (memory.Mutation, bool, error)
	CreateMemory(ctx context.Context, c memory.Command, in memory.Input) (memory.Mutation, error)
	PatchMemory(
		ctx context.Context,
		c memory.Command,
		id string,
		version int64,
		patch memory.Patch,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
	TransitionMemory(
		ctx context.Context,
		c memory.Command,
		id string,
		version int64,
		action string,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
	OrderMedia(
		ctx context.Context,
		c memory.Command,
		id string,
		version int64,
		ids []string,
	) (memory.Mutation, error)
}

type MapPort interface {
	ClusterPreviews(ctx context.Context, actor, token, cursor string, limit int, keys securetoken.Keyring) (memory.PreviewPage, error)
	ListMemoryFilters(ctx context.Context, actor string, limit int, cursor string, keys securetoken.Keyring) (paging.Page[memory.Facet], error)
	ExpandCluster(
		ctx context.Context,
		actor, token, cursor string,
		limit int,
		keys securetoken.Keyring,
	) (memory.Page, error)
	MapMemories(
		ctx context.Context,
		actor string,
		f memory.Filter,
		b memory.Bounds,
		zoom float64,
		keys securetoken.Keyring,
	) ([]memory.MapItem, error)
}

type LibraryPort interface {
	Library(ctx context.Context, actor string, kind library.Kind, id string) ([]library.Node, error)
	ListLibrary(ctx context.Context, actor string, kind library.Kind, shared bool,
		limit int, cursor string, keys securetoken.Keyring) (paging.Page[library.Node], error)
}

type LibraryCommandsPort interface {
	SetCollectionMemory(
		ctx context.Context,
		c memory.Command,
		collectionID, memoryID string,
		version int64,
		add bool,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
	CreateLibrary(
		ctx context.Context,
		c memory.Command,
		kind library.Kind,
		in library.Input,
	) (memory.Mutation, error)
	UpdateLibrary(
		ctx context.Context,
		c memory.Command,
		id string,
		v int64,
		kind library.Kind,
		in library.Input,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
	DeleteLibrary(
		ctx context.Context,
		c memory.Command,
		id string,
		v int64,
		kind library.Kind,
		destination string,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
	ReplaceGrants(
		ctx context.Context,
		c memory.Command,
		id string,
		v int64,
		groups []string,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
}

type SocialPort interface {
	ListSocial(ctx context.Context, actor, kind, direction string, limit int, cursor string, keys securetoken.Keyring) (paging.Page[json.RawMessage], error)
	Friendship(ctx context.Context, actor, id string) (json.RawMessage, error)
	ListGroupMembers(ctx context.Context, actor, id string, limit int, cursor string, keys securetoken.Keyring) (paging.Page[json.RawMessage], error)
	PreviewAudience(ctx context.Context, actor, categoryID, memoryID string, proposed []string,
		limit int, cursor string, keys securetoken.Keyring) (paging.Page[json.RawMessage], error)
	FriendPreview(ctx context.Context, actor, id, viewer string) (map[string]any, error)
	ProfileByID(ctx context.Context, actor, handle string) (json.RawMessage, error)
}

type SocialCommandsPort interface {
	FriendRequest(ctx context.Context, c memory.Command, handle string) (memory.Mutation, error)
	RequestAction(
		ctx context.Context,
		c memory.Command,
		id string,
		v int64,
		accept bool,
	) (memory.Mutation, error)
	RestrictPerson(
		ctx context.Context,
		c memory.Command,
		peer, action string,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
	SetMembership(
		ctx context.Context,
		c memory.Command,
		id, peer string,
		v int64,
		add bool,
		keys securetoken.Keyring,
	) (memory.Mutation, error)
}
