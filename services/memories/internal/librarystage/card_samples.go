package librarystage

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// CardSample names an operator-selected memory and a known reader on the frozen
// snapshot. Expect is hidden, read or edit.
type CardSample struct {
	OwnerID  string `json:"owner_id"`
	MemoryID string `json:"memory_id"`
	ViewerID string `json:"viewer_id"`
	Expect   string `json:"expect"`
}

// CardMismatch describes a failed verification without disclosing any card data.
type CardMismatch struct {
	index  int
	reason string
}

func (e *CardMismatch) Error() string {
	return fmt.Sprintf("memory card sample %d: %s", e.index, e.reason)
}

func checkCardSamples(ctx context.Context, source pgx.Tx, primaries map[string]pgx.Tx, catalog *shards.Catalog, samples []CardSample) error {
	for i, sample := range samples {
		if !sample.valid() {
			return &CardMismatch{index: i + 1, reason: "invalid sample"}
		}
		route, err := catalog.Owner(sample.OwnerID)
		if err != nil {
			return &CardMismatch{index: i + 1, reason: "owner placement unavailable"}
		}
		var inputsExist bool
		err = source.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.memories WHERE id=$1 AND owner_id=$2)
			AND (SELECT count(*) FROM app.subjects WHERE id IN ($2,$3) AND state='ACTIVE' AND provisioned AND NOT tombstoned)
			= CASE WHEN $2=$3 THEN 1 ELSE 2 END`, sample.MemoryID, sample.OwnerID, sample.ViewerID).Scan(&inputsExist)
		if err != nil || !inputsExist {
			return &CardMismatch{index: i + 1, reason: "source card or active participants unavailable"}
		}
		before, visible, err := sampleCard(ctx, source, sample)
		if err != nil {
			return &CardMismatch{index: i + 1, reason: "source card read failed"}
		}
		if actual := permission(before, visible); sample.Expect != actual {
			return &CardMismatch{index: i + 1, reason: fmt.Sprintf("expected %s access, source returned %s", sample.Expect, actual)}
		}
		after, visibleAfter, err := sampleCard(ctx, primaries[route.ShardID], sample)
		if err != nil {
			return &CardMismatch{index: i + 1, reason: "target card read failed"}
		}
		if visible != visibleAfter || (visible && !reflect.DeepEqual(before, after)) {
			return &CardMismatch{index: i + 1, reason: "target card or permissions differ from source"}
		}
	}
	return nil
}

func (s CardSample) valid() bool {
	for _, id := range []string{s.OwnerID, s.MemoryID, s.ViewerID} {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil || parsed.String() != id {
			return false
		}
	}
	return s.Expect == "hidden" || s.Expect == "read" || s.Expect == "edit"
}

func sampleCard(ctx context.Context, tx pgx.Tx, sample CardSample) (memory.Record, bool, error) {
	if _, err := tx.Exec(ctx, `SELECT set_config('app.readable_owners',jsonb_build_array($1::uuid,$2::uuid)::text,true)`, sample.OwnerID, sample.ViewerID); err != nil {
		return memory.Record{}, false, err
	}
	card, err := (&postgres.Store{Pool: tx}).Memory(ctx, sample.ViewerID, sample.MemoryID)
	if fault.Code(err) == "resource_not_found" {
		return memory.Record{}, false, nil
	}
	if err == nil && card.OwnerID != sample.OwnerID {
		return memory.Record{}, false, errors.New("unexpected storage owner")
	}
	return card, err == nil, err
}

func permission(card memory.Record, visible bool) string {
	if !visible {
		return "hidden"
	}
	if card.CanEdit {
		return "edit"
	}
	return "read"
}
