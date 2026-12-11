//go:build integration

package postgres_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestRequestSubjectBatchPreservesAuthority(t *testing.T) {
	store := fixtureStore(t)
	dir := directory{statuses: map[string]wire.AccountStatus{}}
	actor := seed(t, store, dir)
	base := access.Snapshot{Actor: actor, CheckedAt: time.Now(), Statuses: []wire.AccountStatus{dir.statuses[actor]}}
	for range 451 {
		id := uuid.NewString()
		base.Statuses = append(base.Statuses, wire.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 2, AuthVersion: 1, Provisioned: true})
		base.Profiles = append(base.Profiles, wire.ProfileCard{ID: id, Handle: "batch_" + id[:8], DisplayName: "Fresh profile", Avatar: "planet-sage", Version: 2})
	}
	apply := func(snapshot access.Snapshot) error {
		snapshot.CheckedAt = time.Now()
		return store.WithRequest(t.Context(), snapshot, func(*postgres.Store) error { return nil })
	}
	withoutProfiles := base
	withoutProfiles.Profiles = nil
	if err := apply(withoutProfiles); err != nil {
		t.Fatal("status-only refresh failed", err)
	}
	if err := apply(base); err != nil {
		t.Fatal(err)
	}
	// Verify every subject/profile, not just the first RPC-sized chunk.
	for _, profile := range base.Profiles {
		var correct bool
		if err := store.Pool.QueryRow(t.Context(), `SELECT state='ACTIVE' AND generation=1 AND version=2 AND provisioned
            AND display_name='Fresh profile' AND profile_version=2 FROM app.subjects WHERE id=$1`, profile.ID).Scan(&correct); err != nil || !correct {
			t.Fatal("participant dropped from SQL batch", profile.ID, correct, err)
		}
	}
	sameVersion := base
	sameVersion.Statuses = slices.Clone(base.Statuses)
	sameVersion.Statuses[3].Provisioned = false
	if err := apply(sameVersion); err != nil {
		t.Fatal(err)
	}
	var provisioned bool
	if err := store.Pool.QueryRow(t.Context(), `SELECT provisioned FROM app.subjects WHERE id=$1`, base.Statuses[3].ID).Scan(&provisioned); err != nil || !provisioned {
		t.Fatal("same-version unprovisioned fact downgraded the row", provisioned, err)
	}
	fresh := base
	fresh.Statuses, fresh.Profiles = slices.Clone(base.Statuses), slices.Clone(base.Profiles)
	for i := 1; i < len(fresh.Statuses); i++ {
		fresh.Statuses[i].Version = 3
		fresh.Statuses[i].Provisioned = false
	}
	fresh.Statuses[1].State = "DELETED"
	fresh.Statuses[2].Generation = 2
	for i := range fresh.Profiles {
		fresh.Profiles[i].Version = 3
		fresh.Profiles[i].DisplayName = "New profile"
	}
	if err := apply(fresh); err != nil {
		t.Fatal(err)
	}
	// A delayed ACTIVE fact and stale profile must not resurrect or rewind rows.
	if err := apply(base); err != nil {
		t.Fatal(err)
	}
	var safe bool
	if err := store.Pool.QueryRow(t.Context(), `SELECT tombstoned AND state='DELETED' AND version=3 AND NOT provisioned
        AND handle IS NULL AND display_name='Deleted account' FROM app.subjects WHERE id=$1`, base.Statuses[1].ID).Scan(&safe); err != nil || !safe {
		t.Fatal("tombstone rewound by batch", safe, err)
	}
	if err := store.Pool.QueryRow(t.Context(), `SELECT generation=2 AND version=3 AND NOT provisioned
        AND display_name='New profile' AND profile_version=3 FROM app.subjects WHERE id=$1`, base.Statuses[2].ID).Scan(&safe); err != nil || !safe {
		t.Fatal("newer generation or profile rewound", safe, err)
	}
	for _, field := range []string{"status", "profile"} {
		t.Run("duplicate_"+field, func(t *testing.T) {
			bad := base
			if field == "status" {
				bad.Statuses = append(slices.Clone(base.Statuses), base.Statuses[0])
			} else {
				bad.Profiles = append(slices.Clone(base.Profiles), base.Profiles[0])
			}
			if err := apply(bad); fault.Code(err) != "dependency_unavailable" {
				t.Fatal("ambiguous authority accepted", err)
			}
		})
	}
}
