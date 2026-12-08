package shards

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestOwnerBatchRejectsUnsafeInputBeforeConnections(t *testing.T) {
	catalog, err := NewCatalog(Spec{Format: 1, MapVersion: 1, Service: "identity", RecoveryEpoch: "4adb570e-7367-4ea6-96d2-8b5a2e3a328d",
		Shards:     []Endpoint{{ID: "first", DSNFile: "first.dsn"}, {ID: "second", DSNFile: "second.dsn"}},
		Placements: []Placement{{First: 0, Last: 2047, ShardID: "first", Generation: 1}, {First: 2048, Last: 4095, ShardID: "second", Generation: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	// There are deliberately no pools. Every case must fail during validation.
	router := &Router{catalog: catalog}
	first := "00000000-0000-0000-0000-000000000001"
	second := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	for _, owners := range [][]string{nil, {"not-a-uuid"}, {first, second}, make([]string, 201)} {
		err := router.WithOwners(context.Background(), owners, func(context.Context, pgx.Tx) error { t.Fatal("unsafe batch reached callback"); return nil })
		if !errors.Is(err, ErrRouteUnavailable) {
			t.Fatal("unsafe batch accepted", err)
		}
	}
	if err := router.WithOwners(context.Background(), []string{first}, nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatal("nil callback accepted", err)
	}
}
