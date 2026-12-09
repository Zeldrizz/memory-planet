package economy

import (
	"context"
	"encoding/json"

	wire "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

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
	if fault.Code(err) != "resource_not_found" {
		return err
	}
	var receipt wire.Receipt
	if err = c.Media.Call(ctx, "PUT", "/internal/v1/economy-commands/"+id+"?owner_id="+admission.Fence.OwnerID, "", nil, &receipt); err != nil {
		return err
	}
	raw, _ := json.Marshal(admission)
	if receipt.ID != id || receipt.AdmissionHash != privacy.HexHash(raw) {
		return fault.New("state_conflict")
	}
	return c.Repository.AcknowledgeEconomyCommand(ctx, receipt)
}
