package worker

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/servicehttp"
)

func attachmentActionHandler(store *postgres.Store, client servicehttp.RPC) jobs.Handler {
	return func(ctx context.Context, job jobs.Job) error {
		action, err := store.AttachmentAction(ctx, job.AggregateID)
		if err != nil {
			return err
		}
		var receipt wire.ActionReceipt
		if err = client.Call(
			ctx,
			http.MethodPut,
			"/internal/v1/attachment-actions/"+action.ID,
			"",
			action,
			&receipt,
		); err != nil {
			return err
		}
		return store.AcknowledgeAttachmentAction(ctx, receipt)
	}
}
