package imports

import (
	"context"
	"unicode/utf8"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	contract "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
)

type FileRepository interface {
	ImportFile(context.Context, wire.ImportFileRequest, identity.AccountStatus) (contract.Preparation, error)
}

func FileInput(q wire.ImportFileRequest) (contract.Input, error) {
	input := contract.Input{
		Filename: q.File.Filename,
		Bytes:    q.File.Bytes,
		MIME:     q.File.MIME,
		SHA256:   q.File.SHA256,
	}
	if !validID(q.ItemKey) || !validID(q.FileKey) || q.FileKey != q.File.Key ||
		!utf8.ValidString(q.DisplayName) ||
		!utf8.ValidString(q.Caption) ||
		utf8.RuneCountInString(q.DisplayName) > 255 ||
		utf8.RuneCountInString(q.Caption) > 2000 ||
		!uploads.ValidHash(input.SHA256) {
		return input, fault.New("invalid_request")
	}
	normalized := input
	if err := uploads.Validate(&normalized, contract.MaxBytes); err != nil {
		return input, err
	}
	if normalized != input {
		return input, fault.New("invalid_request")
	}
	return input, nil
}
func (s Service) File(ctx context.Context, q wire.ImportFileRequest) (contract.Preparation, error) {
	if _, err := FileInput(q); err != nil {
		return contract.Preparation{}, err
	}
	status, err := s.admit(ctx, q.Workflow, false)
	if err != nil {
		return contract.Preparation{}, err
	}
	return s.Files.ImportFile(ctx, q, status)
}
