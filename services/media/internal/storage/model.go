// Package storage defines physical lifetime commands. Pins have no expiry that
// can authorize deletion: the owning workflow must explicitly release them.
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"

	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

type Pin struct {
	ID            string   `json:"id"`
	Caller        string   `json:"caller"`
	OwnerID       string   `json:"owner_id"`
	RecoveryEpoch string   `json:"recovery_epoch"`
	BlobIDs       []string `json:"blob_ids"`
}

func (p Pin) Canonical(epoch string) (Pin, []byte, error) {
	if !upload.ValidID(p.ID) || !upload.ValidID(p.OwnerID) || p.RecoveryEpoch != epoch ||
		(p.Caller != "archives" && p.Caller != "operator") || len(p.BlobIDs) < 1 || len(p.BlobIDs) > 1000 {
		return p, nil, fault.New("invalid_request")
	}
	p.BlobIDs = slices.Clone(p.BlobIDs)
	slices.Sort(p.BlobIDs)
	for i, id := range p.BlobIDs {
		if !upload.ValidID(id) || (i > 0 && p.BlobIDs[i-1] == id) {
			return p, nil, fault.New("invalid_request")
		}
	}
	raw, _ := json.Marshal(p)
	hash := sha256.Sum256(raw)
	return p, hash[:], nil
}

type DeleteClaim struct {
	BlobID, OwnerID, Key, Token, Epoch string
	Bytes                              int64
}

// Every S3 deletion path checks retained-copy integrity when the permanent claim
// originates from economy. Whole-asset/account deletion has its own authority.
type DeletionSafety interface {
	CheckDeletion(context.Context, DeleteClaim) error
}
