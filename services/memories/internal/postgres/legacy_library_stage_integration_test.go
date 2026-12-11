//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"memoryplanet/memories/internal/librarystage"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestStageLegacyLibraryPreservesAuthorshipAndAccess(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	catalog, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 1, Service: "memories", RecoveryEpoch: fixture.Epoch,
		Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	targets := make(map[string]*pgx.Conn)
	for i, endpoint := range catalog.Endpoints() {
		dsn, db := newLibraryStageDatabase(t, ctx, fixture.Nodes[i])
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, endpoint.DSNFile), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
		targets[endpoint.ID] = db
	}
	sourceDSN, source := newLibraryStageDatabase(t, ctx, fixture.Nodes[0])
	owners := make(map[string]string)
	for i := 1; i <= 32 && len(owners) < 2; i++ {
		id := fmt.Sprintf("10000000-0000-0000-0000-%012d", i)
		route, err := catalog.Owner(id)
		if err != nil {
			t.Fatal(err)
		}
		owners[route.ShardID] = id
	}
	owner, author := owners["shard-a"], owners["shard-b"]
	if owner == "" || author == "" {
		t.Fatal("fixture requires separate storage owner and author primaries")
	}
	entry := seedLegacyLibrary(t, ctx, source, owner, author)
	set := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "runtime sessions and CONNECT closed") {
		t.Fatal("staging accepted a target with runtime access", err)
	}
	for _, target := range targets {
		var name string
		if err := target.QueryRow(ctx, "SELECT current_database()").Scan(&name); err != nil {
			t.Fatal(err)
		}
		stageExec(t, ctx, target, "REVOKE CONNECT ON DATABASE "+pgx.Identifier{name}.Sanitize()+" FROM mp_memories_runtime")
	}
	for range 2 {
		counts, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory)
		if err != nil {
			t.Fatal(err)
		}
		if counts["memories"] != 1 || counts["subjects"] != 4 || counts["friendships"] != 2 ||
			counts["collection_members"] != 1 || counts["attachment_slots"] != 1 || counts["memory_tags"] != 1 || counts["resource_owners"] != 3 {
			t.Fatal("incomplete or duplicated library staging", counts)
		}
	}
	for kind, id := range map[string]string{"memory": entry.memory, "collection": entry.album, "asset": entry.attachment} {
		route, err := catalog.Owner(id)
		if err != nil {
			t.Fatal(err)
		}
		var storedOwner string
		err = targets[route.ShardID].QueryRow(ctx, `SELECT owner_id::text FROM app.resource_owners
			WHERE kind=$1 AND resource_id=$2`, kind, id).Scan(&storedOwner)
		if err != nil || storedOwner != owner {
			t.Fatal("historical resource location lost", kind, err)
		}
	}
	read, err := targets["shard-a"].BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	// As on the regular read path, only subjects confirmed by Identity enter
	// the read scope. An absent scope deliberately denies even the editor.
	stageExec(t, ctx, read, `SELECT set_config('app.readable_owners',jsonb_build_array($1::uuid,$2::uuid)::text,true)`, owner, author)
	var owned bool
	err = read.QueryRow(ctx, `SELECT
		m.owner_id=$2 AND m.created_by=$3 AND m.body_markdown='' AND m.state='PUBLISHED'
		AND ST_X(m.approved_location)=69.24 AND ST_Y(m.approved_location)=41.31
		AND a.id=$4 AND a.owner_id=$2 AND a.state='READY'
		AND cm.collection_id=$5 AND cm.position=10
		AND EXISTS(SELECT FROM app.collection_members c WHERE c.collection_id=$5 AND c.user_id=$3 AND c.role='editor')
		AND app.can_view_memory($3,m) AND app.can_edit_memory($3,m) AND NOT app.can_view_memory($6,m)
		AND EXISTS(SELECT FROM app.audit_events history WHERE history.memory_id=m.id AND history.actor_id=$3)
		AND EXISTS(SELECT FROM app.friendships f WHERE f.user_low_id=least($2::uuid,$3::uuid)
			AND f.user_high_id=greatest($2::uuid,$3::uuid) AND f.state='ACCEPTED')
		FROM app.memories m JOIN app.attachment_slots a ON a.memory_id=m.id
		JOIN app.collection_memories cm ON cm.memory_id=m.id WHERE m.id=$1`,
		entry.memory, owner, author, entry.attachment, entry.album, uuid.NewString()).Scan(&owned)
	if err != nil || !owned {
		t.Fatal("staged content, author, access, or attachment changed", err)
	}
	if err := read.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var mirrored bool
	err = targets["shard-b"].QueryRow(ctx, `SELECT
		EXISTS(SELECT FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid)
			AND user_high_id=greatest($1::uuid,$2::uuid) AND state='ACCEPTED')
		AND NOT EXISTS(SELECT FROM app.memories)`, owner, author).Scan(&mirrored)
	if err != nil || !mirrored {
		t.Fatal("relationship mirror missing or memory exists on the author's shard", err)
	}
	stageExec(t, ctx, targets["shard-a"], `UPDATE app.collection_members SET role='viewer' WHERE collection_id=$1 AND user_id=$2`, entry.album, author)
	if _, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "changed historical collection_members") {
		t.Fatal("retry accepted a changed album grant", err)
	}

	if _, err := recovery.Change(ctx, source, set, false); err != nil {
		t.Fatal(err)
	}
	foreign := uuid.NewString()
	stageExec(t, ctx, source, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Foreign fixture')`, foreign, author)
	stageExec(t, ctx, source, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position)
		VALUES($1,$2,$3,20)`, owner, foreign, entry.memory)
	newSet := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	if _, err := recovery.Change(ctx, source, newSet, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, newSet.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "cross-owner album links") {
		t.Fatal("staging accepted an unresolved album ownership conflict", err)
	}
}

type legacyLibraryFixture struct{ memory, album, attachment string }

func seedLegacyLibrary(t *testing.T, ctx context.Context, db *pgx.Conn, owner, author string) legacyLibraryFixture {
	t.Helper()
	entry := legacyLibraryFixture{memory: uuid.NewString(), album: uuid.NewString(), attachment: uuid.NewString()}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	category, tag := uuid.NewString(), uuid.NewString()
	stageExec(t, ctx, tx, `INSERT INTO app.subjects(id,display_name,state,generation,version,provisioned)
		VALUES($1,'Storage owner','ACTIVE',1,1,true),($2,'Original author','ACTIVE',1,1,true)`, owner, author)
	stageExec(t, ctx, tx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
		VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$2,'ACCEPTED',now())`, owner, author)
	stageExec(t, ctx, tx, `INSERT INTO app.access_categories(id,owner_id,name,normalized_name,is_private_system)
		VALUES($1,$2,'Private','private',true)`, category, owner)
	stageExec(t, ctx, tx, `INSERT INTO app.memories(id,owner_id,created_by,access_category_id,state,approved_location,location_source)
		VALUES($1,$2,$3,$4,'PUBLISHED',ST_SetSRID(ST_Point(69.24,41.31),4326),'MANUAL')`, entry.memory, owner, author, category)
	stageExec(t, ctx, tx, `INSERT INTO app.attachment_slots(id,owner_id,memory_id,state,kind,display_name,
		position,memory_generation,owner_generation,physical_revision)
		VALUES($1,$2,$3,'READY','IMAGE','Fixture',1,1,1,1)`, entry.attachment, owner, entry.memory)
	stageExec(t, ctx, tx, `INSERT INTO app.collections(id,owner_id,title,collaborative) VALUES($1,$2,'Shared fixture',true)`, entry.album, owner)
	stageExec(t, ctx, tx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, entry.album, author)
	stageExec(t, ctx, tx, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position)
		VALUES($1,$2,$3,10)`, owner, entry.album, entry.memory)
	stageExec(t, ctx, tx, `INSERT INTO app.tags(id,owner_id,name,normalized_name) VALUES($1,$2,'Fixture','fixture')`, tag, owner)
	stageExec(t, ctx, tx, `INSERT INTO app.memory_tags(owner_id,memory_id,tag_id) VALUES($1,$2,$3)`, owner, entry.memory, tag)
	stageExec(t, ctx, tx, `INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,memory_id)
		VALUES($1,$2,'memory.created','memory',$3,$3)`, owner, author, entry.memory)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return entry
}

func newLibraryStageDatabase(t *testing.T, ctx context.Context, node testkit.SQLShardNode) (string, *pgx.Conn) {
	t.Helper()
	admin, err := pgx.Connect(ctx, node.AdminDSN)
	if err != nil {
		t.Fatal("isolated PostgreSQL admin unavailable")
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	name := "library_stage_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{name}.Sanitize()
	stageExec(t, ctx, admin, "CREATE DATABASE "+quoted+" OWNER mp_memories_owner")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+quoted); err != nil {
			t.Error("could not clean up library staging fixture")
		}
	})
	stageExec(t, ctx, admin, "REVOKE CONNECT ON DATABASE "+quoted+" FROM PUBLIC")
	stageExec(t, ctx, admin, "GRANT CONNECT ON DATABASE "+quoted+" TO mp_memories_migration,mp_memories_runtime")
	address, err := url.Parse(node.AdminDSN)
	if err != nil {
		t.Fatal("invalid fixture endpoint")
	}
	address.Path = "/" + name
	setup, err := pgx.Connect(ctx, address.String())
	if err != nil {
		t.Fatal("isolated library database unavailable")
	}
	defer setup.Close(ctx)
	stageExec(t, ctx, setup, `CREATE EXTENSION postgis;
		CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
		CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
		GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime`)

	address, err = url.Parse(node.MigrationDSN)
	if err != nil {
		t.Fatal("invalid fixture migration endpoint")
	}
	address.Path = "/" + name
	dsn := address.String()
	if err := migrations.Apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	db, err := shards.OpenMigration(ctx, dsn, "memories")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	stageExec(t, ctx, db, "SET ROLE mp_memories_owner")
	return dsn, db
}

type libraryStageExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func stageExec(t *testing.T, ctx context.Context, db libraryStageExecutor, stmt string, args ...any) {
	t.Helper()
	if _, err := db.Exec(ctx, stmt, args...); err != nil {
		t.Fatal(err)
	}
}
