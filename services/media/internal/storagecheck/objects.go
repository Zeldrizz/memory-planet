package storagecheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/postgres"
)

type ObjectReader interface {
	Read(context.Context, string, string) (io.ReadCloser, blob.Info, error)
	Head(context.Context, string) (blob.Info, error)
	ListParts(context.Context, string, string) ([]blob.Part, error)
}

func checkObjects(ctx context.Context, tx pgx.Tx, store ObjectReader, buffer []byte, result *Result) error {
	return postgres.VisitStagedStorageObjects(ctx, tx, func(id, key, health string, size *int64, digest *string) error {
		if health != "HEALTHY" || size == nil || *size < 0 || *size == math.MaxInt64 || digest == nil || len(*digest) != 64 {
			return fmt.Errorf("blob %s has no usable integrity metadata", id)
		}
		if err := verifyObject(ctx, store, key, *size, *digest, buffer); err != nil {
			return fmt.Errorf("blob %s: %w", id, err)
		}
		if uint64(*size) > math.MaxUint64-result.Bytes {
			return errors.New("verified byte count overflow")
		}
		result.Objects++
		result.Bytes += uint64(*size)
		return nil
	})
}

func verifyObject(ctx context.Context, store ObjectReader, key string, size int64, digest string, buffer []byte) error {
	body, info, err := store.Read(ctx, key, "")
	if err != nil {
		return errors.New("object unavailable")
	}
	defer body.Close()
	if info.Bytes != size {
		return errors.New("object size mismatch")
	}
	sum := sha256.New()
	n, err := io.CopyBuffer(sum, io.LimitReader(body, size+1), buffer)
	if err != nil || n != size {
		return errors.New("could not read the recorded object size")
	}
	if hex.EncodeToString(sum.Sum(nil)) != digest {
		return errors.New("object SHA-256 mismatch")
	}
	return nil
}
