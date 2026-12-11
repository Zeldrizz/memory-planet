package storagecheck

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

type Target struct {
	Catalogue *shards.Catalog
	Directory string
}

type Result struct {
	Attachments    uint64  `json:"attachments"`
	PendingUploads uint64  `json:"pending_uploads,omitempty"`
	Processing     uint64  `json:"processing,omitempty"`
	Archives       *uint64 `json:"archives,omitempty"`
	Objects        uint64  `json:"objects"`
	Bytes          uint64  `json:"bytes"`
}

type shardPair struct {
	memories, media string
}

// Verify compares the staged references before reading object bytes. It
// requires one offline cut, with publishers, workers and storage writers stopped.
func Verify(ctx context.Context, memories, media Target, store ObjectReader) (Result, error) {
	if memories.Catalogue == nil || media.Catalogue == nil || memories.Catalogue.Service() != "memories" ||
		media.Catalogue.Service() != "media" || memories.Catalogue.Epoch() != media.Catalogue.Epoch() || store == nil {
		return Result{}, errors.New("closed Memories and Media catalogues in the same epoch and an object reader are required")
	}

	if err := checkPlacement(ctx, memories, "attachment_slots"); err != nil {
		return Result{}, err
	}
	if err := checkPlacement(ctx, media, "physical_assets", "blob_objects"); err != nil {
		return Result{}, err
	}

	pairs, buckets := pairBuckets(memories.Catalogue, media.Catalogue)
	var result Result
	for _, pair := range pairs {
		err := memories.read(ctx, pair.memories, func(logical pgx.Tx, _ []int32) error {
			return media.read(ctx, pair.media, func(physical pgx.Tx, _ []int32) error {
				epoch := media.Catalogue.Epoch()
				if err := comparePending(ctx, logical, physical, buckets[pair], epoch, store, &result); err != nil {
					return err
				}
				return compareAttachments(ctx, logical, physical, buckets[pair], epoch, store, &result)
			})
		})
		if err != nil {
			return Result{}, err
		}
	}
	buffer := make([]byte, 64<<10)
	for _, endpoint := range media.Catalogue.Endpoints() {
		if err := media.read(ctx, endpoint.ID, func(tx pgx.Tx, _ []int32) error {
			return checkObjects(ctx, tx, store, buffer, &result)
		}); err != nil {
			return Result{}, err
		}
	}
	return result, nil
}

func (t Target) read(ctx context.Context, shard string, visit func(pgx.Tx, []int32) error) error {
	return shardstage.ReadClosedPrimary(ctx, t.Catalogue, t.Directory, shard, visit)
}

func checkPlacement(ctx context.Context, target Target, tables ...string) error {
	for _, endpoint := range target.Catalogue.Endpoints() {
		err := target.read(ctx, endpoint.ID, func(tx pgx.Tx, buckets []int32) error {
			for _, table := range tables {
				var misplaced bool
				err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM "+pgx.Identifier{"app", table}.Sanitize()+
					" WHERE NOT (runtime.owner_bucket(owner_id)=ANY($1::int[])))", buckets).Scan(&misplaced)
				if err != nil {
					return fmt.Errorf("cannot verify %s placement on %s", table, endpoint.ID)
				}
				if misplaced {
					return fmt.Errorf("%s has rows outside the assigned buckets on %s", table, endpoint.ID)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func pairBuckets(memories, media *shards.Catalog) ([]shardPair, map[shardPair][]int32) {
	var pairs []shardPair
	buckets := make(map[shardPair][]int32)
	for i := range shards.BucketCount {
		left, _ := memories.Bucket(i)
		right, _ := media.Bucket(i)
		pair := shardPair{left.ShardID, right.ShardID}
		if buckets[pair] == nil {
			pairs = append(pairs, pair)
		}
		buckets[pair] = append(buckets[pair], int32(i))
	}
	slices.SortFunc(pairs, func(a, b shardPair) int {
		if n := strings.Compare(a.memories, b.memories); n != 0 {
			return n
		}
		return strings.Compare(a.media, b.media)
	})
	return pairs, buckets
}
