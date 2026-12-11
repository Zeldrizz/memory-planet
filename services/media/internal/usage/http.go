package usage

import (
	"context"

	wire "memoryplanet/contracts/storage"
	"memoryplanet/platform/servicehttp"
)

type HTTPLifecycle struct{ RPC servicehttp.RPC }

func (h HTTPLifecycle) TrashPage(
	ctx context.Context,
	owner string,
	q wire.TrashQuery,
) (wire.TrashPage, error) {
	var out wire.TrashPage
	err := h.RPC.Call(ctx, "POST", "/internal/v1/storage-owners/"+owner+"/trash", "", q, &out)
	return out, err
}
