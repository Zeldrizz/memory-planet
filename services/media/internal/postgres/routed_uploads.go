package postgres

import (
	"context"

	attachment "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/provisioning"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (r *RoutedRepository) Provision(ctx context.Context, command identity.ProvisionCommand, status identity.AccountStatus) error {
	if command.OwnerID != status.ID || !upload.ValidID(command.WorkflowID) {
		return fault.New("invalid_request")
	}
	return r.withOwner(ctx, command.OwnerID, func(ctx context.Context, store *Store) error { return store.Provision(ctx, command, status) })
}

func (r *RoutedRepository) PrepareUpload(ctx context.Context, input wire.Preparation, status identity.AccountStatus) (wire.Prepared, error) {
	if status.ID != input.Fence.OwnerID {
		return wire.Prepared{}, fault.New("state_conflict")
	}
	return ownedResult(ctx, r, input.Fence.OwnerID, func(ctx context.Context, store *Store) (wire.Prepared, error) {
		return store.PrepareUpload(ctx, input, status)
	})
}

func (r *RoutedRepository) PreparedUpload(ctx context.Context, id, owner string, status identity.AccountStatus) (wire.Public, error) {
	if !upload.ValidID(id) || owner != status.ID {
		return wire.Public{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.Public, error) {
		return store.PreparedUpload(ctx, id, owner, status)
	})
}

func validTransfer(status identity.AccountStatus, proof wire.Access) bool {
	f := proof.Fence
	if !upload.ValidID(f.OwnerID) || !upload.ValidID(f.UploadID) || status.ID != f.OwnerID {
		return false
	}
	if proof.Archive != nil {
		w := proof.Archive
		return w.Kind == "IMPORT" && w.OwnerID == f.OwnerID && w.OwnerGeneration == f.OwnerGeneration && w.RecoveryEpoch == f.RecoveryEpoch && archiveio.Validate(*w, f.RecoveryEpoch) == nil
	}
	return upload.ValidID(f.AssetID) && upload.ValidID(f.MemoryID)
}

func (r *RoutedRepository) ReadUpload(ctx context.Context, status identity.AccountStatus, proof wire.Access) (processing.Upload, error) {
	if !validTransfer(status, proof) {
		return processing.Upload{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, proof.Fence.OwnerID, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.ReadUpload(ctx, status, proof)
	})
}

func (r *RoutedRepository) RenewUpload(ctx context.Context, status identity.AccountStatus, proof wire.Access, key string) (processing.Upload, error) {
	if !validTransfer(status, proof) {
		return processing.Upload{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, proof.Fence.OwnerID, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.RenewUpload(ctx, status, proof, key)
	})
}

func (r *RoutedRepository) DeclareParts(ctx context.Context, status identity.AccountStatus, proof wire.Access, parts []blob.Part) (processing.Upload, error) {
	if !validTransfer(status, proof) {
		return processing.Upload{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, proof.Fence.OwnerID, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.DeclareParts(ctx, status, proof, parts)
	})
}

func (r *RoutedRepository) CompleteUpload(ctx context.Context, status identity.AccountStatus, proof wire.Access, input processing.Completion) (processing.Upload, error) {
	if !validTransfer(status, proof) {
		return processing.Upload{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, proof.Fence.OwnerID, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.CompleteUpload(ctx, status, proof, input)
	})
}

func (r *RoutedRepository) InspectAsset(ctx context.Context, status identity.AccountStatus, f attachment.Fence) (attachment.Inspection, error) {
	if !upload.ValidID(f.AssetID) || !upload.ValidID(f.MemoryID) || !upload.ValidID(f.UploadID) || status.ID != f.OwnerID {
		return attachment.Inspection{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, f.OwnerID, func(ctx context.Context, store *Store) (attachment.Inspection, error) {
		return store.InspectAsset(ctx, status, f)
	})
}

func (r *RoutedRepository) Content(ctx context.Context, permission attachment.Permission) (processing.Content, error) {
	f := permission.Fence
	if !upload.ValidID(f.AssetID) || !upload.ValidID(f.MemoryID) || !upload.ValidID(f.UploadID) {
		return processing.Content{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, f.OwnerID, func(ctx context.Context, store *Store) (processing.Content, error) {
		return store.Content(ctx, permission)
	})
}

var _ upload.Repository = (*RoutedRepository)(nil)
var _ provisioning.Repository = (*RoutedRepository)(nil)
