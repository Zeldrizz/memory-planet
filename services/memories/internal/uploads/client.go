package uploads

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/servicehttp"
)

type HTTPMedia struct{ RPC servicehttp.RPC }

func (c HTTPMedia) Prepare(ctx context.Context, in wire.Preparation) (wire.Prepared, error) {
	var out wire.Prepared
	err := c.RPC.Call(ctx, http.MethodPut, "/internal/v1/uploads/"+in.Fence.UploadID, "", in, &out)
	return out, err
}

func (c HTTPMedia) Upload(ctx context.Context, id, owner string) (wire.Public, error) {
	var out wire.Public
	err := c.RPC.Call(
		ctx,
		http.MethodPost,
		"/internal/v1/prepared-uploads/"+id,
		"",
		map[string]string{"owner_id": owner},
		&out,
	)
	return out, err
}
