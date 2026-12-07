package archiveio

import (
	"context"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

type BudgetRepository interface {
	ResumeImport(context.Context, wire.Workflow, identity.AccountStatus) error
	ReserveImportItem(
		context.Context,
		wire.ImportBudgetRequest,
		identity.AccountStatus,
	) (wire.ImportBudgetReceipt, error)
}
type BudgetService struct {
	Imports    ImportService
	Repository BudgetRepository
}

func ValidateBudget(q wire.ImportBudgetRequest) (int64, error) {
	if q.Kind != "IMPORT" || !upload.ValidID(q.ItemKey) || len(q.Files) > 1000 {
		return 0, fault.New("invalid_request")
	}
	seen := map[string]bool{}
	var total int64
	for _, file := range q.Files {
		input := FileInput(file)
		if !upload.ValidID(file.Key) || seen[file.Key] || !upload.ValidHash(file.SHA256) {
			return 0, fault.New("invalid_request")
		}
		seen[file.Key] = true
		if err := upload.Validate(&input, MaxBytes); err != nil {
			return 0, err
		}
		if input != FileInput(file) {
			return 0, fault.New("invalid_request")
		}
		total += upload.Reservation(input)
	}
	return total, nil
}
func FileInput(file wire.ImportFileInput) uploads.Input {
	return uploads.Input{Filename: file.Filename, Bytes: file.Bytes, MIME: file.MIME, SHA256: file.SHA256}
}

func (s BudgetService) Reserve(
	ctx context.Context,
	q wire.ImportBudgetRequest,
) (wire.ImportBudgetReceipt, error) {
	if _, err := ValidateBudget(q); err != nil {
		return wire.ImportBudgetReceipt{}, err
	}
	status, err := s.Imports.admit(ctx, q.Workflow, "apply")
	if err != nil {
		return wire.ImportBudgetReceipt{}, err
	}
	return s.Repository.ReserveImportItem(ctx, q, status)
}

func (s BudgetService) Resume(ctx context.Context, w wire.Workflow) error {
	status, err := s.Imports.admit(ctx, w, "apply")
	if err != nil {
		return err
	}
	return s.Repository.ResumeImport(ctx, w, status)
}
