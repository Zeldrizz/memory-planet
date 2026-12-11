package importer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
)

func (s Service) applyFile(
	ctx context.Context,
	j workflow.Lease,
	itemKey string,
	file format.File,
	dir string,
) error {
	// Delivery transfers ownership to the user's library. A later partial
	// retry must not resend, rename or recreate that file after user edits.
	delivered, err := s.Application.ImportFileDelivered(ctx, j, itemKey, file.Key)
	if err != nil || delivered {
		return err
	}
	request := wire.ImportFileRequest{
		ImportFileRef: wire.ImportFileRef{Workflow: j.Workflow, ItemKey: itemKey, FileKey: file.Key},
		File:          fileInput(file),
		DisplayName:   file.DisplayName,
		Caption:       file.Caption,
	}
	var preparation uploads.Preparation
	path := "/internal/v1/imports/" + j.ID + "/items/" + itemKey + "/files/" + file.Key
	if err := s.Memories.Call(ctx, "PUT", path, "", request, &preparation); err != nil {
		return err
	}
	if err := s.Application.ImportFileMapped(ctx, j, itemKey, file.Key, preparation); err != nil {
		return err
	}
	if err := s.streamFile(ctx, j, itemKey, file, dir, preparation); err != nil {
		return err
	}
	return s.Application.ImportFileStored(
		ctx,
		j,
		itemKey,
		file.Key,
		preparation.Fence.UploadID,
		preparation.Fence.AssetID,
	)
}

func (s Service) streamFile(
	ctx context.Context,
	j workflow.Lease,
	itemKey string,
	file format.File,
	dir string,
	preparation uploads.Preparation,
) error {
	// A sandbox-validated UUID, never a ZIP path, selects the extracted input.
	if !workflow.ValidID(file.Key) || !workflow.ValidID(j.Token) || !workflow.ValidID(j.OwnerID) ||
		!workflow.ValidID(preparation.Fence.UploadID) ||
		preparation.Fence.OwnerID != j.OwnerID {
		return fault.New("invalid_archive")
	}
	source, err := os.Open(filepath.Join(dir, "files", file.Key))
	if err != nil {
		return err
	}
	defer source.Close()
	endpoint := s.Media.Endpoint + "/internal/v1/archive-storage/" + j.ID + "/files/" + preparation.Fence.UploadID + "/content?generation=" + strconv.FormatInt(
		j.Generation,
		10,
	) + "&owner_id=" + j.OwnerID
	request, err := http.NewRequestWithContext(ctx, "PUT", endpoint, source)
	if err != nil {
		return err
	}
	request.ContentLength = file.Bytes
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	request.Header.Set(
		"X-Import-Attempt",
		uuid.NewSHA1(uuid.MustParse(j.Token), []byte(itemKey+":"+file.Key)).String(),
	)
	response, err := s.Stream.Do(request)
	if err != nil {
		return fault.Wrap("dependency_unavailable", err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return fault.New("dependency_unavailable")
	}
	if response.StatusCode != http.StatusOK {
		// A missing/uncertain physical PUT must be retried with a new lease,
		// never recorded as a missing logical memory from an S3 response.
		return fault.New("dependency_unavailable")
	}
	var receipt struct {
		UploadID string `json:"upload_id"`
		AssetID  string `json:"asset_id"`
		Stored   bool   `json:"stored"`
	}
	if json.Unmarshal(raw, &receipt) != nil || !receipt.Stored ||
		receipt.UploadID != preparation.Fence.UploadID ||
		receipt.AssetID != preparation.Fence.AssetID {
		return fault.New("dependency_unavailable")
	}
	return nil
}
