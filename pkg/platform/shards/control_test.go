package shards

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestControlPlacementIsExplicitAndBoundToTheWholeCatalogue(t *testing.T) {
	s := testSpec()
	s.ControlShard = "discovery-00"
	original, err := NewCatalog(s)
	if err != nil || original.ControlShard() != s.ControlShard {
		t.Fatal(err)
	}
	digest := original.ControlCommitment()
	if digest != original.controlCommitment() {
		t.Fatal("cached control commitment differs from canonical encoding")
	}
	if allocations := testing.AllocsPerRun(100, func() { _ = original.ControlCommitment() }); allocations != 0 {
		t.Fatal("control request recalculates the catalogue commitment", allocations)
	}
	reordered := testSpec()
	reordered.ControlShard = s.ControlShard
	reordered.Shards[0], reordered.Shards[1] = reordered.Shards[1], reordered.Shards[0]
	reordered.Shards[0].DSNFile = "rotated-01.dsn"
	reordered.Placements[0], reordered.Placements[1] = reordered.Placements[1], reordered.Placements[0]
	equivalent, err := NewCatalog(reordered)
	if err != nil || equivalent.ControlCommitment() != digest {
		t.Fatal("credential or ordering change altered authority", err)
	}
	for _, change := range []func(*Spec){
		func(s *Spec) { s.ControlShard = "discovery-01" },
		func(s *Spec) { s.MapVersion++ },
		func(s *Spec) { s.Placements[0].Generation++ },
		func(s *Spec) { s.Service = "media" },
		func(s *Spec) { s.RecoveryEpoch = "00000000-0000-0000-0000-000000000001" },
	} {
		altered := testSpec()
		altered.ControlShard = s.ControlShard
		change(&altered)
		c, err := NewCatalog(altered)
		if err != nil || c.ControlCommitment() == digest {
			t.Fatal("authority change lost from commitment", err)
		}
	}
	s.ControlShard = "unknown"
	if _, err := NewCatalog(s); err == nil {
		t.Fatal("unknown control primary accepted")
	}
	s = testSpec()
	c, err := NewCatalog(s)
	if err != nil {
		t.Fatal(err)
	}
	router := &Router{catalog: c}
	entered := false
	if err := router.WithControl(t.Context(), func(context.Context, pgx.Tx) error { entered = true; return nil }); err != ErrRouteUnavailable || entered {
		t.Fatal("control defaulted to a live primary", entered, err)
	}
}
