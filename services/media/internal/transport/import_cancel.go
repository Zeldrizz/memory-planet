package transport

import (
	"context"
	"net/http"
	"strings"

	archive "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type ImportCancellation interface {
	Renew(context.Context, string, string, string) error
	Cancel(context.Context, string, string, string) (archive.Workflow, error)
}
type ArchiveCommands struct{ RPC servicehttp.RPC }

func (c ArchiveCommands) Cancel(ctx context.Context, token, id, key string) (archive.Workflow, error) {
	var out archive.Workflow
	err := c.RPC.Call(ctx, "POST", "/internal/v1/import-uploads/"+id+"/cancel", "Bearer "+token,
		map[string]string{"idempotency_key": key}, &out)
	return out, err
}

func (s Server) cancelImportUpload(
	w http.ResponseWriter,
	r *http.Request,
	status identity.AccountStatus,
	proof uploads.Access,
) error {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	child, err := s.Authority.Exchange(r.Context(), token, "archives", "archive:upload-command")
	if err != nil {
		return err
	}
	closed, err := s.ImportCancellation.Cancel(
		r.Context(),
		child,
		proof.Fence.UploadID,
		r.Header.Get("Idempotency-Key"),
	)
	if err != nil {
		return err
	}
	if closed.ID != proof.Archive.ID || closed.OwnerID != status.ID ||
		closed.Generation < proof.Archive.Generation {
		return fault.New("state_conflict")
	}
	proof.Archive = &closed
	proof.Mutable = false
	out, err := s.Transfers.ReadUpload(r.Context(), status, proof)
	if err != nil {
		return err
	}
	w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/uploads/"+out.ID, proof.Fence.OwnerID))
	return servicehttp.JSON(w, 202, out)
}

func (c ArchiveCommands) Renew(ctx context.Context, token, id, key string) error {
	return c.RPC.Call(
		ctx,
		"POST",
		"/internal/v1/import-uploads/"+id+"/renew",
		"Bearer "+token,
		map[string]string{"idempotency_key": key},
		nil,
	)
}
func (s Server) renewImportUpload(r *http.Request, proof uploads.Access) error {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	child, err := s.Authority.Exchange(r.Context(), token, "archives", "archive:upload-command")
	if err != nil {
		return err
	}
	return s.ImportCancellation.Renew(
		r.Context(),
		child,
		proof.Fence.UploadID,
		r.Header.Get("Idempotency-Key"),
	)
}
