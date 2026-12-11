package application

import (
	"context"
	"net/http"
	"net/url"

	"github.com/google/uuid"

	"memoryplanet/journey-prober/internal/publicapi"
)

// RevokedFixture identifies an existing shared record whose reader lost access
// before recovery. It stays separate from the record changed by the S5 probe.
type RevokedFixture struct {
	Version   int    `json:"version"`
	OwnerID   string `json:"owner_id"`
	ReaderID  string `json:"reader_id"`
	MemoryID  string `json:"memory_id"`
	AssetID   string `json:"asset_id"`
	VariantID string `json:"variant_id"`
}

func LoadRevokedFixture(path string) (RevokedFixture, error) {
	var f RevokedFixture
	if readJSON(path, 16<<10, false, &f) != nil {
		return f, ErrConfig
	}
	return f, nil
}

func (f RevokedFixture) validate(config Config, fixture Fixture) error {
	if f.Version != 1 || f.OwnerID != config.Owner.UserID || f.ReaderID != config.Reader.UserID ||
		f.OwnerID != fixture.Baseline.OwnerID || f.ReaderID != fixture.Mutations.ReaderID ||
		f.MemoryID == fixture.Mutations.AccessRecord.ID {
		return ErrConfig
	}
	seen := make(map[uuid.UUID]bool, 5)
	for _, id := range []string{f.OwnerID, f.ReaderID, f.MemoryID, f.AssetID, f.VariantID} {
		value, err := uuid.Parse(id)
		if err != nil || value == uuid.Nil || value.String() != id || seen[value] {
			return ErrConfig
		}
		seen[value] = true
	}
	for _, record := range fixture.Baseline.Records {
		if record.ID == f.MemoryID {
			return ErrConfig
		}
	}
	return nil
}

type restoredAsset struct {
	ID       string `json:"id"`
	Variants []struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	} `json:"variants"`
}

func checkRestoredRevocation(ctx context.Context, owner, reader *publicapi.Client, f RevokedFixture) error {
	if err := owner.Authenticate(ctx); err != nil {
		return err
	}
	if err := reader.Authenticate(ctx); err != nil {
		return err
	}
	query := "?" + url.Values{"owner_id": {f.OwnerID}}.Encode()
	memoryPath := "/api/v1/memories/" + f.MemoryID + query
	contentPath := "/api/v1/media/" + f.AssetID + "/variants/" + f.VariantID + "/content" + query
	var memory struct {
		ID      string          `json:"id"`
		OwnerID string          `json:"owner_id"`
		State   string          `json:"state"`
		Media   []restoredAsset `json:"media"`
	}
	if _, err := owner.JSON(ctx, http.MethodGet, memoryPath, nil, &memory, publicapi.Call{}); err != nil {
		return err
	}
	if memory.ID != f.MemoryID || memory.OwnerID != f.OwnerID || memory.State != "PUBLISHED" {
		return ErrVerification
	}
	found := false
	for _, asset := range memory.Media {
		if asset.ID != f.AssetID {
			continue
		}
		for _, variant := range asset.Variants {
			found = found || variant.ID == f.VariantID && variant.Role == "DISPLAY"
		}
	}
	if !found {
		return ErrVerification
	}
	if file, err := owner.JSON(ctx, http.MethodHead, contentPath, nil, nil, publicapi.Call{}); err != nil {
		return err
	} else if file.ETag == "" {
		return ErrVerification
	}
	denied := publicapi.Call{Want: []int{http.StatusNotFound}}
	if _, err := reader.JSON(ctx, http.MethodGet, memoryPath, nil, nil, denied); err != nil {
		return err
	}
	file, err := reader.JSON(ctx, http.MethodHead, contentPath, nil, nil, denied)
	if err != nil {
		return err
	}
	if file.ETag != "" {
		return ErrVerification
	}
	return nil
}
