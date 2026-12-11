package restorearchives

import (
	"crypto/sha256"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/uploads"
)

func TestImportFileReceiptAcrossShardCut(t *testing.T) {
	originalEpoch, servingEpoch := uuid.NewString(), uuid.NewString()
	q := archives.ImportFileRequest{
		ImportFileRef: archives.ImportFileRef{
			Workflow: archives.Workflow{
				ID: uuid.NewString(), OwnerID: uuid.NewString(), Kind: "IMPORT",
				Generation: 1, OwnerGeneration: 1, RecoveryEpoch: originalEpoch,
			},
			ItemKey: uuid.NewString(), FileKey: uuid.NewString(),
		},
		Caption: "Source caption",
	}
	raw, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	original := uploads.Preparation{
		Fence: attachments.Fence{
			AssetID: uuid.NewString(), UploadID: uuid.NewString(), MemoryID: uuid.NewString(), OwnerID: q.OwnerID,
			AssetGeneration: 1, MemoryGeneration: 1, OwnerGeneration: 1, RecoveryEpoch: originalEpoch,
		},
		Import:      &q.ImportFileRef,
		RequestHash: digest[:],
	}
	serving, err := uploads.RebindPreparation(original, originalEpoch, servingEpoch)
	if err != nil {
		t.Fatal(err)
	}
	// The recovery catalogue carries the serving workflow and the immutable
	// delivered receipt. Regional recovery must work from both.
	later := q
	later.RecoveryEpoch = servingEpoch
	if !ImportFileRequestMatches(later, serving, originalEpoch) ||
		!ImportFilePreparationMatches(&original, serving, originalEpoch) {
		t.Fatal("planned cut lost the original file admission")
	}
	if ImportFileRequestMatches(later, serving, servingEpoch) ||
		ImportFilePreparationMatches(&original, serving, servingEpoch) {
		t.Fatal("historical admission accepted without its original epoch")
	}
	later.Caption = "Changed source caption"
	if ImportFileRequestMatches(later, serving, originalEpoch) {
		t.Fatal("original epoch authorized a different source request")
	}
	changed := original
	changed.Fence.MemoryGeneration++
	if ImportFilePreparationMatches(&changed, serving, originalEpoch) {
		t.Fatal("a different memory generation matched the canonical receipt")
	}
}
