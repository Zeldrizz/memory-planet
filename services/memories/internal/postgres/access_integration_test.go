//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	projection "memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

type directory struct{ statuses map[string]wire.AccountStatus }

func (d directory) Statuses(_ context.Context, ids []string) (wire.StatusBatch, error) {
	out := wire.StatusBatch{}
	for _, id := range ids {
		if status, ok := d.statuses[id]; ok {
			if status.State == "ACTIVE" && status.Provisioned {
				status.Handle = "u_" + id[:8]
				status.DisplayName = "Synthetic owner"
				status.Avatar = "planet-sage"
			}
			out.Items = append(out.Items, status)
		}
	}
	return out, nil
}
func (d directory) Profiles(_ context.Context, ids []string) (wire.ProfileBatch, error) {
	out := wire.ProfileBatch{}
	for _, id := range ids {
		status := d.statuses[id]
		if status.State == "ACTIVE" {
			out.Items = append(
				out.Items,
				wire.ProfileCard{
					ID:          id,
					Handle:      "u_" + id[:8],
					DisplayName: "Synthetic owner",
					Avatar:      "planet-sage",
					Version:     status.Version,
				},
			)
		}
	}
	return out, nil
}
func fixtureStore(t *testing.T) *postgres.Store {
	t.Helper()
	cfg := testkit.OwnedDatabase(t, "memories")
	ctx := context.Background()
	if err := migrations.Apply(ctx, cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(ctx, cfg.RuntimeDSN, "memories-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &postgres.Store{Pool: pool, Epoch: cfg.RecoveryEpoch}
}
func seed(t *testing.T, store *postgres.Store, dir directory) string {
	t.Helper()
	owner := uuid.NewString()
	status := wire.AccountStatus{
		ID:          owner,
		State:       "ACTIVE",
		Generation:  1,
		Version:     1,
		AuthVersion: 1,
		Provisioned: true,
	}
	dir.statuses[owner] = status
	command := wire.ProvisionCommand{
		OwnerID:       owner,
		WorkflowID:    uuid.NewString(),
		Generation:    1,
		RecoveryEpoch: store.Epoch,
	}
	for range 2 {
		if err := store.Provision(context.Background(), command, status); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := store.Pool.QueryRow(context.Background(), `SELECT count(*) FROM app.access_categories WHERE owner_id=$1`, owner).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("provisioning duplicate", err)
	}
	var name, normalized string
	if err := store.Pool.QueryRow(
		context.Background(),
		`SELECT name,normalized_name FROM app.access_categories WHERE owner_id=$1 AND is_private_system`,
		owner,
	).
		Scan(&name, &normalized); err != nil || name != "Личное" || normalized != "private" {
		t.Fatal("new account changed the baseline private-category contract", err)
	}
	return owner
}

func scoped(
	t *testing.T,
	store *postgres.Store,
	dir directory,
	actor string,
	fn func(*postgres.Store) error,
) error {
	t.Helper()
	snapshot, err := (access.Service{Directory: dir, Relations: store}).Prepare(
		context.Background(),
		actor,
		nil,
	)
	if err != nil {
		return err
	}
	return store.WithRequest(context.Background(), snapshot, fn)
}
func command(actor, scope string) memory.Command {
	hash := sha256.Sum256([]byte(scope))
	return memory.Command{Actor: actor, Scope: scope, Key: uuid.NewString(), Hash: hash[:]}
}

func TestOwnedACLUsesCurrentIdentityBeforeAggregation(t *testing.T) {
	store := fixtureStore(t)
	ctx := context.Background()
	dir := directory{statuses: map[string]wire.AccountStatus{}}
	owner, viewer := seed(t, store, dir), seed(t, store, dir)
	category, group := uuid.NewString(), uuid.NewString()
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at) VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, []any{owner, viewer}},
		{`INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) VALUES($1,$2,'Friends','friends')`, []any{group, owner}},
		{`INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) VALUES($1,$2,$3)`, []any{owner, group, viewer}},
		{`INSERT INTO app.access_categories(id,owner_id,name,normalized_name) VALUES($1,$2,'Shared','shared')`, []any{category, owner}},
		{`INSERT INTO app.category_group_grants(owner_id,category_id,group_id) VALUES($1,$2,$3)`, []any{owner, category, group}},
	} {
		if _, err := store.Pool.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	create := command(owner, "POST /api/v1/memories")
	var id string
	for attempt := range 2 {
		if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
			result, err := request.CreateMemory(
				ctx,
				create,
				memory.Input{Title: "Shared point", CategoryID: category,
					Location: &memory.Location{Lon: 37.62, Lat: 55.75, Source: "MANUAL"}},
			)
			if err == nil && result.Replayed != (attempt > 0) {
				t.Fatalf("replay marker: attempt=%d replayed=%v", attempt, result.Replayed)
			}
			if id != "" && id != result.ID {
				t.Fatal("create retry duplicated memory")
			}
			id = result.ID
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Pool.Exec(
		ctx,
		`UPDATE app.memories SET state='PUBLISHED' WHERE id=$1`,
		id,
	); err != nil {
		t.Fatal(err)
	}

	// A correct candidate segment may contain private points. They must be
	// excluded by the authoritative ACL before any count or centroid is built.
	if _, err := store.Pool.Exec(
		ctx,
		`INSERT INTO app.memories(owner_id,access_category_id,state,title,approved_location,location_source)
 SELECT $1,id,'PUBLISHED','Hidden point',ST_SetSRID(ST_MakePoint(37.6201,55.7501),4326),'MANUAL'
 FROM app.access_categories WHERE owner_id=$1 AND is_private_system`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	segment, err := store.ProjectionSnapshot(
		ctx,
		dir.statuses[owner],
		projection.SnapshotQuery{RecoveryEpoch: store.Epoch},
	)
	if err != nil || len(segment.Items) != 2 {
		t.Fatal("candidate source", segment, err)
	}
	candidates := projection.Candidates{Revision: segment.Revision, Complete: true, IDs: []string{}}
	for _, point := range segment.Items {
		candidates.IDs = append(candidates.IDs, point.ID)
	}
	visible := func(want int) {
		t.Helper()
		if err := scoped(t, store, dir, viewer, func(request *postgres.Store) error {
			var count int
			err := request.Pool.QueryRow(ctx, `SELECT count(*) FROM app.memories m WHERE app.can_view_memory($1,m)`, viewer).
				Scan(&count)
			if err == nil && count != want {
				t.Fatalf("ACL aggregate count=%d want=%d", count, want)
			}

			if err != nil {
				return err
			}
			items, err := request.MapCandidates(
				ctx,
				viewer,
				memory.Filter{Owner: "friends", AuthorID: owner},
				memory.Bounds{West: -180, East: 180, South: -90, North: 90},
				-0.18,
				keyring(),
				&candidates,
			)
			total := 0
			for _, item := range items {
				total += item.Count
				if item.Count == 1 && item.ID != id {
					t.Fatal("private ID influenced map")
				}
			}
			if total != want {
				t.Fatalf("candidate ACL count=%d want=%d", total, want)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	visible(1)
	status := dir.statuses[owner]
	status.Blocked = true
	status.Version++
	dir.statuses[owner] = status
	visible(1) // Administrative login blocking preserves existing sharing.
	if err := scoped(
		t,
		store,
		dir,
		owner,
		func(*postgres.Store) error { return nil },
	); fault.Code(
		err,
	) != "authentication_required" {
		t.Fatal("blocked actor accepted", err)
	}
	status.State = "DELETING"
	status.Generation++
	status.Version++
	dir.statuses[owner] = status
	visible(0) // No event delivery is required to deny reads/counts.
	status.State = "ACTIVE"
	status.Blocked = false
	status.Generation = 1
	status.Version = 1
	dir.statuses[owner] = status
	visible(0) // A delayed status response cannot clear a terminal local fence.
	if err := store.Provision(
		ctx,
		wire.ProvisionCommand{
			OwnerID:       owner,
			WorkflowID:    uuid.NewString(),
			Generation:    1,
			RecoveryEpoch: store.Epoch,
		},
		status,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("late provision resurrected owner", err)
	}
	var unscoped int
	if err := store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.memories m WHERE app.can_view_memory($1,m)`, viewer).
		Scan(&unscoped); err != nil ||
		unscoped != 0 {
		t.Fatal("scope leaked to pooled connection", err)
	}
}

func TestRequestRollbackIncludesCommandIdempotencyAndOutbox(t *testing.T) {
	store := fixtureStore(t)
	dir := directory{statuses: map[string]wire.AccountStatus{}}
	owner := seed(t, store, dir)
	abort := errors.New("abort after command")
	err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
		if _, err := request.CreateMemory(
			context.Background(),
			command(owner, "POST /api/v1/memories"),
			memory.Input{Title: "Must roll back"},
		); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	for _, table := range []string{"app.memories", "app.idempotency_records", "app.audit_events", "runtime.outbox"} {
		var count int
		if err := store.Pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).
			Scan(&count); err != nil ||
			count != 0 {
			t.Fatalf("rollback %s: count=%d error=%v", table, count, err)
		}
	}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now().Add(-time.Minute)}
	if err := store.WithRequest(
		context.Background(),
		snapshot,
		func(*postgres.Store) error { t.Fatal("expired scope executed"); return nil },
	); fault.Code(
		err,
	) != "dependency_unavailable" {
		t.Fatal(err)
	}
}
