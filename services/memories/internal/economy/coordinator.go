package economy

import (
	"context"
	"encoding/json"
	"errors"

	wire "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

// ErrReceiptRecoveryRequired marks a historical logical result whose original
// Media receipt is missing. Recovery must read it; submitting the command again
// could create a physical effect that never existed.
var ErrReceiptRecoveryRequired = errors.New("original economy receipt required")

type Repository interface {
	EconomyCommand(context.Context, string) (wire.Admission, error)
	AcknowledgeEconomyCommand(context.Context, wire.Receipt) error
	EconomyCommandReceipt(context.Context, string, string) (wire.Receipt, error)
}
type Coordinator struct {
	Repository Repository
	Media      servicehttp.RPC
}

func (c Coordinator) Once(ctx context.Context, id string) error {
	admission, err := c.Repository.EconomyCommand(ctx, id)
	if err != nil {
		return err
	}
	if _, err = c.Repository.EconomyCommandReceipt(ctx, admission.Fence.OwnerID, id); err == nil {
		return nil
	}
	method, path := "PUT", "/internal/v1/economy-commands/"
	if errors.Is(err, ErrReceiptRecoveryRequired) {
		method, path = "GET", "/internal/v1/economy-command-receipts/"
	} else if fault.Code(err) != "resource_not_found" {
		return err
	}
	var receipt wire.Receipt
	if err = c.Media.Call(ctx, method, path+id+"?owner_id="+admission.Fence.OwnerID, "", nil, &receipt); err != nil {
		return err
	}
	raw, _ := json.Marshal(admission)
	if receipt.ID != id || receipt.AdmissionHash != privacy.HexHash(raw) {
		return fault.New("state_conflict")
	}
	return c.Repository.AcknowledgeEconomyCommand(ctx, receipt)
}
