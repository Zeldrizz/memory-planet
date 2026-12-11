package projector

import (
	"context"
	"net/url"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/servicehttp"
)

type HTTPSource struct{ RPC servicehttp.RPC }

func (h HTTPSource) Owners(ctx context.Context, after string) (wire.OwnersPage, error) {
	var out wire.OwnersPage
	err := h.RPC.Call(
		ctx,
		"GET",
		"/internal/v1/projection-owners?after="+url.QueryEscape(after),
		"",
		nil,
		&out,
	)
	return out, err
}

func (h HTTPSource) Snapshot(
	ctx context.Context,
	owner string,
	q wire.SnapshotQuery,
) (wire.SnapshotPage, error) {
	var out wire.SnapshotPage
	err := h.RPC.Call(ctx, "POST", "/internal/v1/projection-owners/"+owner+"/snapshot", "", q, &out)
	return out, err
}

func (h HTTPSource) Delta(ctx context.Context, owner string, q wire.DeltaQuery) (wire.DeltaPage, error) {
	var out wire.DeltaPage
	err := h.RPC.Call(ctx, "POST", "/internal/v1/projection-owners/"+owner+"/delta", "", q, &out)
	return out, err
}
