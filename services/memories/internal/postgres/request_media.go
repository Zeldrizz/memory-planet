package postgres

import (
	"context"

	wire "memoryplanet/contracts/attachments"
	uploadwire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

func (r *RequestRepository) ReserveAttachment(ctx context.Context, input wire.Reservation) (wire.Receipt, error) {
	if input.OwnerID != r.owner {
		return wire.Receipt{}, fault.New("resource_not_found")
	}
	if err := r.actor(r.snapshot.Actor); err != nil {
		return wire.Receipt{}, err
	}
	return r.root.attachments.ReserveAttachment(ctx, r.snapshot, input)
}

func (r *RequestRepository) BindAttachment(ctx context.Context, fence wire.Fence) (wire.Receipt, error) {
	if fence.OwnerID != r.owner {
		return wire.Receipt{}, fault.New("resource_not_found")
	}
	if err := r.actor(r.snapshot.Actor); err != nil {
		return wire.Receipt{}, err
	}
	return r.root.attachments.BindAttachment(ctx, r.snapshot, fence)
}

func (r *RequestRepository) AuthorizeMedia(ctx context.Context, actor, asset, variant string) (wire.Permission, error) {
	if err := r.actor(actor); err != nil {
		return wire.Permission{}, err
	}
	return r.root.attachments.AuthorizeMedia(ctx, r.snapshot, r.owner, asset, variant)
}

func (r *RequestRepository) InspectAttachment(ctx context.Context, actor, asset string) (wire.LogicalStatus, error) {
	if err := r.actor(actor); err != nil {
		return wire.LogicalStatus{}, err
	}
	return r.root.attachments.InspectAttachment(ctx, r.snapshot, r.owner, asset)
}

func (r *RequestRepository) AuthorizeUpload(ctx context.Context, actor, id string, write bool) (uploadwire.Access, error) {
	if err := r.actor(actor); err != nil {
		return uploadwire.Access{}, err
	}
	return r.root.uploads.AuthorizeUpload(ctx, r.snapshot, r.owner, id, write)
}

func (r *RequestRepository) StartUpload(ctx context.Context, c memory.Command, id string, input uploadwire.Input, maxBytes int64) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.StartUpload(ctx, r.snapshot, r.owner, c, id, input, maxBytes)
}

func (r *RequestRepository) UpdateMedia(ctx context.Context, c memory.Command, id string, version int64, caption, name *string) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.UpdateMedia(ctx, r.snapshot, r.owner, c, id, version, caption, name)
}

func (r *RequestRepository) DeleteMedia(ctx context.Context, c memory.Command, id string, version int64, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.DeleteMedia(ctx, r.snapshot, r.owner, c, id, version)
}

func (r *RequestRepository) RetryMedia(ctx context.Context, c memory.Command, id string, version int64) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.RetryMedia(ctx, r.snapshot, r.owner, c, id, version)
}

func (r *RequestRepository) ReprocessMedia(ctx context.Context, c memory.Command, id string, version int64) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.ReprocessMedia(ctx, r.snapshot, r.owner, c, id, version)
}

func (r *RequestRepository) AdmitEconomyCommand(ctx context.Context, c memory.Command, id string, version int64, variant string, cancel bool) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.AdmitEconomyCommand(ctx, r.snapshot, r.owner, c, id, version, variant, cancel)
}

func (r *RequestRepository) ApplyMediaMetadata(ctx context.Context, c memory.Command, id string, version int64, source wire.LogicalStatus, patch memory.Patch, _ security.Keyring) (memory.Mutation, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, err
	}
	return r.root.commands.ApplyMediaMetadata(ctx, r.snapshot, r.owner, c, id, version, source, patch)
}
