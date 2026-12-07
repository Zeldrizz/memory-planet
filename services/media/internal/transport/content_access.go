package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

type Contents interface {
	Content(context.Context, wire.Permission) (processing.Content, error)
}
type ContentAccess interface {
	AuthorizeContent(context.Context, string, string, string) (wire.Permission, error)
}

func (m MemoryAccess) AuthorizeContent(
	ctx context.Context,
	token, asset, variant string,
) (wire.Permission, error) {
	var out wire.Permission
	err := m.RPC.Call(ctx, "POST", "/internal/v1/access/media:authorize", "Bearer "+token,
		map[string]string{"asset_id": asset, "variant_id": variant}, &out)
	return out, err
}
func (s Server) authorizeContent(ctx context.Context, r *http.Request) (processing.Content, error) {
	var out processing.Content
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return out, fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(ctx, token, r.TLS, "media:user-command")
	if err != nil {
		return out, err
	}
	asset, variant := r.PathValue("id"), r.PathValue("variant_id")
	if !upload.ValidID(asset) || variant != "" && !upload.ValidID(variant) {
		return out, fault.New("invalid_request")
	}
	child, err := s.Authority.Exchange(ctx, token, "memories", "memory:media-access")
	if err != nil {
		return out, err
	}
	proof, err := s.ContentAccess.AuthorizeContent(ctx, child, asset, variant)
	if err != nil {
		return out, err
	}
	if proof.Fence.AssetID != asset || proof.Owner != (proof.Fence.OwnerID == claims.Subject) ||
		(variant == "" && (!proof.Owner || proof.Variant != nil)) ||
		(variant != "" && (proof.Variant == nil || proof.Variant.ID != variant)) {
		return out, fault.New("dependency_unavailable")
	}
	owner, err := s.Authority.Status(ctx, proof.Fence.OwnerID)
	if err != nil {
		return out, err
	}
	if owner.ID != proof.Fence.OwnerID || owner.State != "ACTIVE" || !owner.Provisioned ||
		owner.Generation != proof.Fence.OwnerGeneration {
		return out, fault.New("resource_not_found")
	}
	return s.Contents.Content(ctx, proof)
}
