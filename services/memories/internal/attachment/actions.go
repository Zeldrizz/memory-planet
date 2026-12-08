package attachment

import (
	"context"
	"encoding/json"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Actions interface {
	AttachmentAction(context.Context, string) (wire.Action, error)
	AcknowledgeAttachmentAction(context.Context, wire.ActionReceipt) error
}

type ActionMedia interface {
	Apply(context.Context, wire.Action) (wire.ActionReceipt, error)
}

type ActionCoordinator struct {
	Repository Actions
	Media      ActionMedia
}

// Once closes its SQL read before contacting Media. A response for another
// valid action cannot acknowledge this job or release its privacy operation.
func (c ActionCoordinator) Once(ctx context.Context, id string) error {
	action, err := c.Repository.AttachmentAction(ctx, id)
	if err != nil {
		return err
	}
	if action.ID != id || !action.Valid() {
		return fault.New("dependency_unavailable")
	}
	receipt, err := c.Media.Apply(ctx, action)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(action)
	if err != nil {
		return err
	}
	if !receipt.Valid() || receipt.ID != action.ID || receipt.ActionHash != privacy.HexHash(raw) {
		return fault.New("state_conflict")
	}
	return c.Repository.AcknowledgeAttachmentAction(ctx, receipt)
}

type HTTPActions struct{ RPC servicehttp.RPC }

func (h HTTPActions) Apply(ctx context.Context, action wire.Action) (wire.ActionReceipt, error) {
	var result wire.ActionReceipt
	err := h.RPC.Call(ctx, http.MethodPut, "/internal/v1/attachment-actions/"+action.ID, "", action, &result)
	return result, err
}
