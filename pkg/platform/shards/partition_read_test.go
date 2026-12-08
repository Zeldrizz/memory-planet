package shards

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5"
	"testing"
)

func TestPartitionReadRejectsUnknownPrimaryAndNilCallbackBeforeSQL(t *testing.T) {
	router := &Router{}
	called := false
	callback := func(context.Context, pgx.Tx, []int32) error { called = true; return nil }
	if err := router.WithPartitionRead(context.Background(), "missing", callback); !errors.Is(err, ErrRouteUnavailable) || called {
		t.Fatal("unknown partition reached SQL", err)
	}
	if err := router.WithPartitionRead(context.Background(), "missing", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatal("nil callback accepted", err)
	}
}
