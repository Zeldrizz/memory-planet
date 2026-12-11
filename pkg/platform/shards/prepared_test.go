package shards

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestPreparedParticipantScope(t *testing.T) {
	spec := testSpec()
	catalog, err := NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	r := &Router{catalog: catalog}
	command := "8923cc5f-3db7-411f-bdfc-e8f65667f55c"
	first := "00000000-0000-0000-0000-000000000001"
	other := "123e4567-e89b-12d3-a456-426614174000"
	digest := sha256.Sum256([]byte("fixed domain command"))
	p, err := r.Participant(command, []string{first, other}, digest)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(p.binding[:]); got != "4ff676b4d9c28407c8efc3e1ba783cbcbaecd34a74f1d029ae63a59c4b5664ef" {
		t.Fatal("v1 participant commitment changed", got)
	}
	same, err := r.Participant(command, []string{other, first, first}, digest)
	if err != nil || same.TransactionID() != p.TransactionID() || same.binding != p.binding {
		t.Fatal("participant depends on input order or duplicate owners", err)
	}
	if len(p.TransactionID()) >= 200 || strings.ContainsAny(p.TransactionID(), "'\"; \\()\n\r") {
		t.Fatal("unsafe or oversized PostgreSQL GID")
	}
	for _, tc := range []struct {
		name   string
		change func(*Spec)
	}{
		{"epoch", func(s *Spec) { s.RecoveryEpoch = command }},
		{"generation", func(s *Spec) { s.Placements[0].Generation++ }},
		{"physical primary", func(s *Spec) { s.Shards[0].ID = "new-primary"; s.Placements[0].ShardID = "new-primary" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := testSpec()
			tc.change(&changed)
			c, err := NewCatalog(changed)
			if err != nil {
				t.Fatal(err)
			}
			part, err := (&Router{catalog: c}).Participant(command, []string{first, other}, digest)
			if err != nil || part.TransactionID() == p.TransactionID() {
				t.Fatal("placement not bound", err)
			}
		})
	}
	for _, owners := range [][]string{{first}, {other}} {
		part, err := r.Participant(command, owners, digest)
		if err != nil || part.TransactionID() == p.TransactionID() {
			t.Fatal("owner set not bound", err)
		}
	}
	changed, err := r.Participant(command, []string{first, other}, sha256.Sum256([]byte("different command")))
	if err != nil || changed.TransactionID() == p.TransactionID() {
		t.Fatal("body not bound", err)
	}
}

func TestPreparedParticipantRejectsInvalidInput(t *testing.T) {
	catalog, _ := NewCatalog(testSpec())
	r := &Router{catalog: catalog}
	command := "8923cc5f-3db7-411f-bdfc-e8f65667f55c"
	owner := "00000000-0000-0000-0000-000000000001"
	for _, c := range []string{"", "');COMMIT;--", strings.ToUpper(command), "00000000-0000-0000-0000-000000000000"} {
		if _, err := r.Participant(c, []string{owner}, [32]byte{}); !errors.Is(err, ErrRouteUnavailable) {
			t.Fatal("invalid command accepted")
		}
	}
	for _, owners := range [][]string{nil, {"bad-uuid"}, {owner, "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"}, make([]string, 201)} {
		if _, err := r.Participant(command, owners, [32]byte{}); !errors.Is(err, ErrRouteUnavailable) {
			t.Fatal("unsafe owner scope accepted")
		}
	}
	ctx := context.Background()
	callback := func(context.Context, pgx.Tx) error { t.Fatal("invalid participant reached SQL"); return nil }
	if _, err := r.Prepare(ctx, Participant{}, callback); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatal(err)
	}
	if _, err := r.Prepare(ctx, Participant{}, nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatal(err)
	}
	if _, err := r.InspectPrepared(ctx, Participant{}); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatal(err)
	}
	if _, err := r.FinishPrepared(ctx, Participant{}, CommitPrepared); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatal(err)
	}
	if _, err := r.FinishPrepared(ctx, Participant{}, PreparedDecision("anything")); !errors.Is(err, ErrPreparedConflict) {
		t.Fatal(err)
	}
}
