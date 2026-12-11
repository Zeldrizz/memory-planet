package postgres

import (
	"context"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	security "memoryplanet/platform/securetoken"
)

func (r *RequestRepository) CreateMemory(ctx context.Context, c memory.Command, input memory.Input) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.CreateMemory(ctx, r.snapshot, r.owner, c, input)
}

func (r *RequestRepository) PatchMemory(ctx context.Context, c memory.Command, id string, version int64, patch memory.Patch, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.PatchMemory(ctx, r.snapshot, r.owner, c, id, version, patch)
}

func (r *RequestRepository) TransitionMemory(ctx context.Context, c memory.Command, id string, version int64, action string, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.TransitionMemory(ctx, r.snapshot, r.owner, c, id, version, action)
}

func (r *RequestRepository) OrderMedia(ctx context.Context, c memory.Command, id string, version int64, ids []string) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.OrderMedia(ctx, r.snapshot, r.owner, c, id, version, ids)
}

func (r *RequestRepository) CreateLibrary(ctx context.Context, c memory.Command, kind library.Kind, input library.Input) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.CreateLibrary(ctx, r.snapshot, r.owner, c, kind, input)
}

func (r *RequestRepository) UpdateLibrary(ctx context.Context, c memory.Command, id string, version int64, kind library.Kind, input library.Input, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.UpdateLibrary(ctx, r.snapshot, r.owner, c, id, version, kind, input)
}

func (r *RequestRepository) DeleteLibrary(ctx context.Context, c memory.Command, id string, version int64, kind library.Kind, destination string, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.DeleteLibrary(ctx, r.snapshot, r.owner, c, id, version, kind, destination)
}

func (r *RequestRepository) ReplaceGrants(ctx context.Context, c memory.Command, id string, version int64, groups []string, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.ReplaceGrants(ctx, r.snapshot, r.owner, c, id, version, groups)
}

func (r *RequestRepository) SetCollectionMemory(ctx context.Context, c memory.Command, collectionID, memoryID string, version int64, add bool, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.SetCollectionMemory(ctx, r.snapshot, r.owner, c, collectionID, memoryID, version, add)
}
