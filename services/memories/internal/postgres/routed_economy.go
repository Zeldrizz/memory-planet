package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedEconomy separates logical approval from Media's physical deletion.
// Every background record is selected by its explicit storage owner.
type RoutedEconomy struct {
	reads     *RoutedReads
	directory access.Directory
}

func NewRoutedEconomy(router *shards.Router, directory access.Directory) (*RoutedEconomy, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if directory == nil {
		return nil, errors.New("fresh Identity directory required")
	}
	return &RoutedEconomy{reads: reads, directory: directory}, nil
}

func (r *RoutedEconomy) validAdmission(owner, id string, a wire.Admission) bool {
	return a.ID == id && canonicalID(a.ID) && a.Fence.OwnerID == owner &&
		attachment.ValidateFence(a.Fence) == nil && a.Fence.RecoveryEpoch == r.reads.router.Catalog().Epoch() &&
		canonicalID(a.ManifestID) && a.Version > 0 &&
		(a.Cancel && a.VariantID == "" || !a.Cancel && canonicalID(a.VariantID))
}

func validEconomyReceipt(receipt wire.Receipt) bool {
	hash, err := hex.DecodeString(receipt.AdmissionHash)
	return canonicalID(receipt.ID) && err == nil && len(hash) == 32 &&
		strings.ToLower(receipt.AdmissionHash) == receipt.AdmissionHash &&
		(receipt.ErrorCode == "" || receipt.ErrorCode == "state_conflict" || receipt.ErrorCode == "resource_not_found")
}

func (r *RoutedEconomy) admission(ctx context.Context, store *Store, owner, id string) (wire.Admission, error) {
	var result wire.Admission
	var raw []byte
	var hash, asset string
	if err := store.Pool.QueryRow(ctx, `SELECT admission,admission_hash,asset_id::text FROM app.economy_commands
        WHERE id=$1 AND owner_id=$2`, id, owner).Scan(&raw, &hash, &asset); err != nil {
		return result, err
	}
	if decodeOwnerJSON(raw, &result) != nil || !r.validAdmission(owner, id, result) || result.Fence.AssetID != asset {
		return wire.Admission{}, fault.New("dependency_unavailable")
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return wire.Admission{}, err
	}
	if privacy.HexHash(encoded) != hash {
		return wire.Admission{}, fault.New("dependency_unavailable")
	}
	return result, nil
}

func (r *RoutedEconomy) EconomyCommand(ctx context.Context, owner, id string) (wire.Admission, error) {
	if !canonicalID(id) {
		return wire.Admission{}, fault.New("invalid_request")
	}
	var result wire.Admission
	err := r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		result, err = r.admission(ctx, store, owner, id)
		return err
	})
	if err != nil {
		return wire.Admission{}, err
	}
	return result, nil
}

func (r *RoutedEconomy) AcknowledgeEconomyCommand(ctx context.Context, owner string, receipt wire.Receipt) error {
	if !validEconomyReceipt(receipt) {
		return fault.New("invalid_request")
	}
	return r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		if _, err := r.admission(ctx, store, owner, receipt.ID); err != nil {
			return err
		}
		return store.AcknowledgeEconomyCommand(ctx, receipt)
	})
}

func (r *RoutedEconomy) EconomyCommandReceipt(ctx context.Context, owner, id string) (wire.Receipt, error) {
	if !canonicalID(id) {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	var result wire.Receipt
	err := r.reads.ownedSQL(ctx, owner, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		a, err := r.admission(ctx, store, owner, id)
		if err != nil {
			return err
		}
		result, err = store.EconomyCommandReceipt(ctx, owner, id)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(a)
		if err != nil {
			return err
		}
		if !validEconomyReceipt(result) || result.ID != id || result.AdmissionHash != privacy.HexHash(raw) {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil {
		return wire.Receipt{}, err
	}
	return result, nil
}

// Identity is read before SQL. The exact persisted admission is then rechecked
// under the same owner/memory/slot locks as reprocessing and privacy deletion.
func (r *RoutedEconomy) ApproveEconomy(ctx context.Context, application wire.Application) (wire.Approval, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	a := application.Admission
	if application.State != "APPLYING" || a.Cancel || !r.validAdmission(a.Fence.OwnerID, a.ID, a) {
		return wire.Approval{}, fault.New("invalid_request")
	}
	status, err := freshOwnerStatus(ctx, r.directory, a.Fence.OwnerID)
	if err != nil {
		return wire.Approval{}, err
	}
	if status.State == "ACTIVE" && !status.Provisioned {
		return wire.Approval{}, fault.New("dependency_unavailable")
	}
	var result wire.Approval
	err = r.reads.ownedSQL(ctx, a.Fence.OwnerID, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		stored, err := r.admission(ctx, store, a.Fence.OwnerID, a.ID)
		if err != nil {
			return err
		}
		if stored != a {
			return fault.New("state_conflict")
		}
		if err = requireOwnedMemoryGraph(ctx, store.Pool, a.Fence.OwnerID, a.Fence.MemoryID); err != nil {
			return err
		}
		result, err = store.ApproveEconomy(ctx, application, status)
		return err
	})
	if err != nil {
		return wire.Approval{}, err
	}
	return result, nil
}

type ownerEconomy struct {
	repository *RoutedEconomy
	owner      string
}

// ForOwner binds the entire coordinator port without retaining a SQL root.
func (r *RoutedEconomy) ForOwner(owner string) (economy.Repository, error) {
	if !canonicalID(owner) {
		return nil, fault.New("invalid_request")
	}
	return &ownerEconomy{repository: r, owner: owner}, nil
}

func (r *ownerEconomy) EconomyCommand(ctx context.Context, id string) (wire.Admission, error) {
	return r.repository.EconomyCommand(ctx, r.owner, id)
}

func (r *ownerEconomy) AcknowledgeEconomyCommand(ctx context.Context, receipt wire.Receipt) error {
	return r.repository.AcknowledgeEconomyCommand(ctx, r.owner, receipt)
}

func (r *ownerEconomy) EconomyCommandReceipt(ctx context.Context, owner, id string) (wire.Receipt, error) {
	if owner != r.owner {
		return wire.Receipt{}, fault.New("resource_not_found")
	}
	return r.repository.EconomyCommandReceipt(ctx, r.owner, id)
}

var _ economy.Repository = (*ownerEconomy)(nil)
