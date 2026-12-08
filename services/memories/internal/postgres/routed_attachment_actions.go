package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

// RoutedAttachmentActions serves only owner-bound background instructions.
// Deleting a published attachment requires a durable privacy journal decision.
// Invisible reservation compensation can retain its original journal-free action.
type RoutedAttachmentActions struct {
	reads *RoutedReads
	keys  securetoken.Keyring
}

func NewRoutedAttachmentActions(router *shards.Router, keys securetoken.Keyring) (*RoutedAttachmentActions, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if _, err = keys.Key(keys.Current); err != nil {
		return nil, err
	}
	return &RoutedAttachmentActions{reads: reads, keys: keys}, nil
}

func (r *RoutedAttachmentActions) row(ctx context.Context, store *Store, owner, id string, requireJournal bool) (wire.Action, error) {
	result, err := attachmentActionRow(ctx, store.Pool, id, owner, requireJournal)
	if err != nil {
		return wire.Action{}, err
	}
	if result.Fence.RecoveryEpoch != r.reads.router.Catalog().Epoch() {
		return wire.Action{}, fault.New("dependency_unavailable")
	}
	return result, nil
}

func (r *RoutedAttachmentActions) AttachmentAction(ctx context.Context, owner, id string) (wire.Action, error) {
	if !canonicalID(id) {
		return wire.Action{}, fault.New("invalid_request")
	}
	var result wire.Action
	err := r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		result, err = r.row(ctx, store, owner, id, true)
		return err
	})
	if err != nil {
		return wire.Action{}, err
	}
	return result, nil
}

func (r *RoutedAttachmentActions) AcknowledgeAttachmentAction(ctx context.Context, owner string, receipt wire.ActionReceipt) error {
	if !receipt.Valid() {
		return fault.New("invalid_request")
	}
	return r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		if _, err := r.row(ctx, store, owner, receipt.ID, true); err != nil {
			return err
		}
		return store.AcknowledgeAttachmentAction(ctx, receipt)
	})
}

// The caller obtains this exact cancellation from Media before opening SQL.
// Closing access and recording a journal intent require no new user session.
func (r *RoutedAttachmentActions) CloseCancelledUpload(ctx context.Context, input wire.Action) (wire.Action, error) {
	if !input.Valid() || input.Kind != "CANCEL_UPLOAD" || input.ManifestID != "" || input.NextGeneration != 0 {
		return wire.Action{}, fault.New("invalid_request")
	}
	if input.Fence.RecoveryEpoch != r.reads.router.Catalog().Epoch() {
		return wire.Action{}, fault.New("state_conflict")
	}
	owner := input.Fence.OwnerID
	var result wire.Action
	err := r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		if err := checkOwnerRow(ctx, tx, "app.attachment_slots", input.Fence.AssetID, owner); err != nil {
			return err
		}
		if err := requireOwnedMemoryGraph(ctx, store.Pool, owner, input.Fence.MemoryID); err != nil {
			return err
		}
		var err error
		result, err = store.CloseCancelledUpload(ctx, input, r.keys)
		if err != nil {
			return err
		}
		saved, err := r.row(ctx, store, owner, result.ID, false)
		if err != nil {
			return err
		}
		// A saga may have already created an equivalent cancellation with its
		// own ID/reason. Return only that exact persisted instruction.
		if saved != result || result.Fence != input.Fence || result.Kind != "CANCEL_UPLOAD" {
			return fault.New("state_conflict")
		}
		return nil
	})
	if err != nil {
		return wire.Action{}, err
	}
	return result, nil
}

type ownerAttachmentActions struct {
	repository *RoutedAttachmentActions
	owner      string
}

func (r *RoutedAttachmentActions) ForOwner(owner string) (attachment.Actions, error) {
	if !canonicalID(owner) {
		return nil, fault.New("invalid_request")
	}
	return &ownerAttachmentActions{repository: r, owner: owner}, nil
}

func (r *ownerAttachmentActions) AttachmentAction(ctx context.Context, id string) (wire.Action, error) {
	return r.repository.AttachmentAction(ctx, r.owner, id)
}

func (r *ownerAttachmentActions) AcknowledgeAttachmentAction(ctx context.Context, receipt wire.ActionReceipt) error {
	return r.repository.AcknowledgeAttachmentAction(ctx, r.owner, receipt)
}

var _ attachment.Actions = (*ownerAttachmentActions)(nil)
