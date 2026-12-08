package postgres

import (
	"context"
	"encoding/json"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func (r *RequestRepository) ListSocial(ctx context.Context, actor, kind, direction string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	if err := r.actor(actor); err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return r.root.social.ListSocial(ctx, actor, kind, direction, limit, cursor, keys)
}

func (r *RequestRepository) Friendship(ctx context.Context, actor, id string) (json.RawMessage, error) {
	if err := r.actor(actor); err != nil {
		return nil, err
	}
	return r.root.social.Friendship(ctx, actor, id)
}

func (r *RequestRepository) ListGroupMembers(ctx context.Context, actor, id string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	if err := r.actor(actor); err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return r.root.social.ListGroupMembers(ctx, actor, id, limit, cursor, keys)
}

func (r *RequestRepository) PreviewAudience(ctx context.Context, actor, categoryID, memoryID string, proposed []string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	if err := r.actor(actor); err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return r.root.social.PreviewAudience(ctx, actor, categoryID, memoryID, proposed, limit, cursor, keys)
}

func (r *RequestRepository) FriendPreview(ctx context.Context, actor, id, viewer string) (map[string]any, error) {
	if err := r.actor(actor); err != nil {
		return nil, err
	}
	return r.root.social.FriendPreview(ctx, actor, id, viewer)
}

func (r *RequestRepository) ProfileByID(ctx context.Context, actor, target string) (json.RawMessage, error) {
	if err := r.actor(actor); err != nil {
		return nil, err
	}
	return r.root.social.ProfileByID(ctx, actor, target)
}

func (r *RequestRepository) FriendRequest(ctx context.Context, c memory.Command, peer string) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.relations.FriendRequest(ctx, r.snapshot, c, peer)
}

func (r *RequestRepository) RequestAction(ctx context.Context, c memory.Command, id string, version int64, accept bool) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.relations.RequestAction(ctx, r.snapshot, c, id, version, accept)
}

func (r *RequestRepository) RestrictPerson(ctx context.Context, c memory.Command, peer, action string, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.relations.RestrictPerson(ctx, r.snapshot, c, peer, action)
}

func (r *RequestRepository) SetMembership(ctx context.Context, c memory.Command, id, peer string, version int64, add bool, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.SetMembership(ctx, r.snapshot, r.owner, c, id, peer, version, add)
}
