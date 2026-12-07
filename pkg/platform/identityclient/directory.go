package identityclient

import (
	"context"
	"net/http"
	"net/url"

	wire "memoryplanet/contracts/identity"
)

func (c *Client) Profiles(ctx context.Context, ids []string) (wire.ProfileBatch, error) {
	var result wire.ProfileBatch
	err := c.RPC.Call(
		ctx,
		http.MethodPost,
		"/internal/v1/profiles:batch",
		"",
		wire.IDsRequest{IDs: ids},
		&result,
	)
	return result, err
}
func (c *Client) LookupHandle(ctx context.Context, handle string) (wire.ProfileCard, error) {
	var result wire.ProfileCard
	err := c.RPC.Call(
		ctx,
		http.MethodGet,
		"/internal/v1/profiles/by-handle/"+url.PathEscape(handle),
		"",
		nil,
		&result,
	)
	return result, err
}
