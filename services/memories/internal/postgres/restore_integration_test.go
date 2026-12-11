//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreRestrictiveVocabularyAndLifecycle(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "memories")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "memories")
	owner, peer, private, shared, group, memory, asset := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	album := uuid.NewString()
	err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		for _, id := range []string{owner, peer} {
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.subjects(id,state,generation,version) VALUES($1,'ACTIVE',1,1)`,
				id,
			); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,collaborative) VALUES($1,$2,'Album',true,true)`, album, owner); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, album, peer); err != nil {
			return err
		}
		statements := []struct {
			q string
			a []any
		}{
			{
				`INSERT INTO app.access_categories(id,owner_id,name,normalized_name,is_private_system) VALUES($1,$3,'Private','private',true),($2,$3,'Shared','shared',false)`,
				[]any{private, shared, owner},
			},
			{
				`INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) VALUES($1,$2,'Friends','friends')`,
				[]any{group, owner},
			},
			{
				`INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) VALUES($1,$2,$3)`,
				[]any{owner, group, peer},
			},
			{
				`INSERT INTO app.category_group_grants(owner_id,category_id,group_id) VALUES($1,$2,$3)`,
				[]any{owner, shared, group},
			},
			{
				`INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at) VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`,
				[]any{owner, peer},
			},
			{
				`INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source)
     VALUES($1,$2,$3,'PUBLISHED','Synthetic',ST_SetSRID(ST_Point(37,55),4326),'MANUAL')`,
				[]any{memory, owner, shared},
			},
			{
				`INSERT INTO app.attachment_slots(id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation)
     VALUES($1,$2,$3,'READY','IMAGE','test',0,1,1)`,
				[]any{asset, owner, memory},
			},
		}
		for _, s := range statements {
			if _, err := tx.Exec(ctx, s.q, s.a...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		action  string
		targets any
		check   string
		args    []any
	}{
		{
			"COLLECTION_PRIVATE",
			map[string]string{"collection_id": album},
			`SELECT NOT share_with_friends AND NOT collaborative AND access_category_id IS NULL AND NOT EXISTS(SELECT 1 FROM app.collection_members WHERE collection_id=$1) FROM app.collections WHERE id=$1`,
			[]any{album},
		},
		{
			"MEMORY_TRASH",
			map[string]string{"memory_id": memory},
			`SELECT state='TRASHED' AND access_category_id=$2 FROM app.memories WHERE id=$1`,
			[]any{memory, private},
		},
		{
			"MEMORY_PRIVATE",
			map[string]any{"memory_id": memory, "clear_location": true},
			`SELECT state='TRASHED' AND approved_location IS NULL FROM app.memories WHERE id=$1`,
			[]any{memory},
		},
		{
			"CATEGORY_PRIVATE",
			map[string]string{"category_id": shared},
			`SELECT NOT EXISTS(SELECT 1 FROM app.category_group_grants WHERE category_id=$1)`,
			[]any{shared},
		},
		{
			"CATEGORY_DELETE",
			map[string]string{"id": shared},
			`SELECT access_category_id=$2 FROM app.memories WHERE id=$1`,
			[]any{memory, private},
		},
		{
			"MEMBERSHIP_REMOVE",
			map[string]string{"group_id": group, "member_id": peer},
			`SELECT NOT EXISTS(SELECT 1 FROM app.audience_group_members WHERE group_id=$1)`,
			[]any{group},
		},
		{
			"GROUP_DELETE",
			map[string]string{"id": group},
			`SELECT NOT EXISTS(SELECT 1 FROM app.audience_groups WHERE id=$1)`,
			[]any{group},
		},
		{
			"PERSON_UNFRIEND",
			map[string]string{"peer_id": peer},
			`SELECT NOT EXISTS(SELECT 1 FROM app.friendships)`,
			nil,
		},
		{
			"PERSON_BLOCK",
			map[string]string{"peer_id": peer},
			`SELECT EXISTS(SELECT 1 FROM app.user_blocks WHERE blocker_id=$1 AND blocked_id=$2)`,
			[]any{owner, peer},
		},
		{
			"MEDIA_PURGE",
			map[string]string{"asset_id": asset},
			`SELECT terminal AND state='PURGING' FROM app.attachment_slots WHERE id=$1`,
			[]any{asset},
		},
		{
			"MEMORY_PURGE",
			map[string]string{"memory_id": memory},
			`SELECT m.state='PURGING' AND EXISTS (
			  SELECT 1 FROM app.privacy_intents p
			  JOIN app.privacy_replays r ON r.event_id=p.id AND r.envelope_digest=p.envelope_hash
			  WHERE p.owner_id=m.owner_id AND p.action='MEMORY_PURGE' AND p.targets->>'memory_id'=m.id::text
			    AND p.state='DURABLE' AND p.journal_reference=encode(sha256(p.envelope),'hex')
			) FROM app.memories m WHERE m.id=$1`,
			[]any{memory},
		},
		{
			"MEMORY_TRASH",
			map[string]string{"memory_id": memory},
			`SELECT state='PURGING' FROM app.memories WHERE id=$1`,
			[]any{memory},
		},
		{
			"ACCOUNT_DELETE",
			map[string]string{"owner_id": owner},
			`SELECT tombstoned FROM app.subjects WHERE id=$1`,
			[]any{owner},
		},
	}
	var events []privacysink.Verified
	for _, c := range cases {
		e := testkit.PrivacyEvent(t, owner, "memories", c.action, c.targets)
		events = append(events, e)
		manifest := testkit.PrivacyManifest(t, events...)
		if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
			t.Fatal(c.action, err)
		}
		for range 2 {
			if err := recovery.ReplayEvent(ctx, conn, target, e, postgres.ReplayRestriction); err != nil {
				t.Fatal(c.action, err)
			}
		}
		if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
			t.Fatal(c.action, err)
		}
		var ok bool
		if err := conn.QueryRow(ctx, c.check, c.args...).Scan(&ok); err != nil || !ok {
			t.Fatal(c.action, ok, err)
		}
	}
}
