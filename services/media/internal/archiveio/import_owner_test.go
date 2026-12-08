package archiveio

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	archives "memoryplanet/contracts/archives"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

type importPreparationFunc func(context.Context, string, string) (uploads.Preparation, error)

func (f importPreparationFunc) Preparation(ctx context.Context, id, owner string) (uploads.Preparation, error) {
	return f(ctx, id, owner)
}

func TestImportFileCannotChangeOwnerInWorkflowReference(t *testing.T) {
	owner, id, workflow := uuid.NewString(), uuid.NewString(), uuid.NewString()
	service := FileService{Memories: importPreparationFunc(func(_ context.Context, gotID, gotOwner string) (uploads.Preparation, error) {
		if gotID != id || gotOwner != owner {
			t.Error("known owner or upload was changed before proof lookup")
		}
		var proof uploads.Preparation
		proof.Fence.OwnerID = owner
		proof.Fence.UploadID = id
		proof.Import = &archives.ImportFileRef{Workflow: archives.Workflow{ID: workflow, OwnerID: uuid.NewString(), Kind: "IMPORT", Generation: 1}}
		return proof, nil
	})}
	// Other dependencies are deliberately absent: a mismatched reference must
	// stop before Archives admission, SQL allocation or reading input bytes.
	out, err := service.Write(t.Context(), owner, workflow, id, uuid.NewString(), 1, 1, strings.NewReader("x"))
	if fault.Code(err) != "state_conflict" || out.Stored || out.AssetID != "" {
		t.Fatal(out, err)
	}
}
