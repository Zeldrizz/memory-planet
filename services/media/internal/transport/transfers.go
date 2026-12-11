package transport

import (
	"context"
	"crypto/tls"
	"net/http"
	"strings"

	archive "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Authority interface {
	Authorize(context.Context, string, *tls.ConnectionState, string) (delegation.Claims, error)
	Exchange(context.Context, string, string, string) (string, error)
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Transfers interface {
	RenewUpload(context.Context, identity.AccountStatus, wire.Access, string) (processing.Upload, error)
	ReadUpload(context.Context, identity.AccountStatus, wire.Access) (processing.Upload, error)
	DeclareParts(context.Context, identity.AccountStatus, wire.Access, []blob.Part) (processing.Upload, error)
	CompleteUpload(
		context.Context,
		identity.AccountStatus,
		wire.Access,
		processing.Completion,
	) (processing.Upload, error)
}
type ImportRoutes interface {
	ImportWorkflow(context.Context, string, string) (*archive.Workflow, error)
}
type TransferAccess interface {
	Access(context.Context, string, string, string, bool) (wire.Access, error)
}
type MemoryAccess struct{ RPC servicehttp.RPC }

func (m MemoryAccess) Access(ctx context.Context, token, id, owner string, write bool) (wire.Access, error) {
	if !upload.ValidID(id) || !upload.ValidID(owner) {
		return wire.Access{}, fault.New("invalid_request")
	}
	var out wire.Access
	err := m.RPC.Call(ctx, "POST", "/internal/v1/uploads/"+id+"/access?owner_id="+owner, "Bearer "+token,
		map[string]bool{"write": write}, &out)
	if err != nil {
		return wire.Access{}, err
	}
	if out.Fence.OwnerID != owner || out.Fence.UploadID != id {
		return wire.Access{}, fault.New("dependency_unavailable")
	}
	return out, nil
}

func (s Server) transferAuthorization(
	r *http.Request,
	write bool,
) (identity.AccountStatus, wire.Access, error) {
	var status identity.AccountStatus
	var proof wire.Access
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return status, proof, fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:user-command")
	if err != nil {
		return status, proof, err
	}
	id := r.PathValue("id")
	if !upload.ValidID(id) {
		return status, proof, fault.New("invalid_request")
	}
	ownerID, err := requestOwner(r, claims.Subject)
	if err != nil {
		return status, proof, err
	}
	status, err = s.Authority.Status(r.Context(), claims.Subject)
	if err != nil {
		return status, proof, err
	}
	if !upload.Active(status, claims.Subject) {
		return status, proof, fault.New("authentication_required")
	}
	if s.ImportRoutes != nil && ownerID == claims.Subject {
		workflow, err := s.ImportRoutes.ImportWorkflow(r.Context(), claims.Subject, id)
		// A co-owned memory upload is not in this actor's import namespace.
		// Only Memories may authorize it; an import lookup miss grants nothing.
		if err != nil && fault.Code(err) != "resource_not_found" {
			return status, proof, err
		}
		if workflow != nil {
			proof, err = s.ImportSources.Access(r.Context(), *workflow, id, claims.Subject, write)
			return status, proof, err
		}
	}
	child, err := s.Authority.Exchange(r.Context(), token, "memories", "memory:upload-command")
	if err != nil {
		return status, proof, err
	}
	proof, err = s.TransferAccess.Access(r.Context(), child, id, ownerID, write)
	if err != nil {
		return status, proof, err
	}
	if proof.Fence.UploadID != id || proof.Fence.OwnerID != ownerID || (write && !proof.Mutable) {
		return status, proof, fault.New("operation_not_allowed")
	}
	// Memories has authorized the authenticated actor for this exact upload.
	// Storage accounting and lifecycle fences always belong to the album owner.
	if proof.Fence.OwnerID != claims.Subject {
		status, err = s.Authority.Status(r.Context(), proof.Fence.OwnerID)
		if err != nil {
			return status, proof, err
		}
		if !upload.Active(status, proof.Fence.OwnerID) {
			return status, proof, fault.New("operation_not_allowed")
		}
	}
	return status, proof, nil
}
func (s Server) transferRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(fn), "web-bff"))
	}
	const base = "/internal/v1/public/api/v1/uploads/{id}"
	route("GET "+base, func(w http.ResponseWriter, r *http.Request) error {
		status, proof, err := s.transferAuthorization(r, false)
		if err != nil {
			return err
		}
		out, err := s.Transfers.ReadUpload(r.Context(), status, proof)
		if err != nil {
			return err
		}
		if out.State == "UPLOADING" {
			parts, err := s.Blobs.ListParts(r.Context(), out.Key, out.StorageID)
			if err != nil {
				return err
			}
			actual := map[int32]blob.Part{}
			for _, part := range parts {
				actual[part.Number] = part
			}
			for i, part := range out.Parts {
				if found, ok := actual[part.Number]; ok && found.Bytes == part.Bytes {
					out.Parts[i].ETag = found.ETag
				}
			}
		}
		return servicehttp.JSON(w, 200, out)
	})
	route("POST "+base+"/part-urls", func(w http.ResponseWriter, r *http.Request) error {
		status, proof, err := s.transferAuthorization(r, true)
		if err != nil {
			return err
		}
		var input struct {
			Parts []blob.Part `json:"parts"`
		}
		if err = decode(w, r, &input); err != nil {
			return err
		}
		out, err := s.Transfers.DeclareParts(r.Context(), status, proof, input.Parts)
		if err != nil {
			return err
		}
		parts := []blob.SignedPart{}
		for _, part := range input.Parts {
			signed, err := s.Blobs.PresignPart(r.Context(), out.Key, out.StorageID, part, out.ExpiresAt)
			if err != nil {
				return err
			}
			parts = append(parts, signed)
		}
		return servicehttp.JSON(w, 200, map[string]any{"parts": parts})
	})
	route("POST "+base+"/renew", func(w http.ResponseWriter, r *http.Request) error {
		status, proof, err := s.transferAuthorization(r, true)
		if err != nil {
			return err
		}
		out, err := s.Transfers.RenewUpload(r.Context(), status, proof, r.Header.Get("Idempotency-Key"))
		if err != nil {
			return err
		}
		if proof.Archive != nil {
			if err = s.renewImportUpload(r, proof); err != nil {
				return err
			}
		}
		w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/uploads/"+out.ID, proof.Fence.OwnerID))
		return servicehttp.JSON(w, 200, out)
	})
	route("POST "+base+"/complete", func(w http.ResponseWriter, r *http.Request) error {
		status, proof, err := s.transferAuthorization(r, true)
		if err != nil {
			return err
		}
		key := r.Header.Get("Idempotency-Key")
		if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
			return fault.New("precondition_required")
		}
		var input processing.Completion
		if err = decode(w, r, &input); err != nil {
			return err
		}
		input.IdempotencyKey = key
		out, err := s.Transfers.CompleteUpload(r.Context(), status, proof, input)
		if err != nil {
			return err
		}
		w.Header().Set("Location", servicehttp.OwnedResourceURL("/api/v1/uploads/"+out.ID, proof.Fence.OwnerID))
		return servicehttp.JSON(w, 202, out)
	})
}
