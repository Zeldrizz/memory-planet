//go:build integration

package postgres_test

import (
	"strings"
	"testing"

	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
)

// Many owners intentionally share one physical primary. SQL batching must not
// become a cap on the total authorized owner set.
func seedAdditionalReadOwners(t *testing.T, f memoryReadFixture, count int) (access.Snapshot, []string) {
	t.Helper()
	snapshot := f.fresh()
	extra := make([]string, count)
	for i := range extra {
		extra[i] = readOwner(t, f.catalog, "shard-a")
		snapshot.Statuses = append(snapshot.Statuses, identity.AccountStatus{ID: extra[i], State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
		snapshot.Profiles = append(snapshot.Profiles, identity.ProfileCard{ID: extra[i], Handle: "map_" + extra[i][:8], DisplayName: "Additional reader", Avatar: "planet-sage", Version: 1})
	}
	statements := []string{
		`INSERT INTO app.subjects(id,state,generation,version,provisioned) SELECT unnest($1::uuid[]),'ACTIVE',1,1,true`,
		`INSERT INTO app.access_categories(id,owner_id,name,normalized_name) SELECT gen_random_uuid(),id,'Map category','map category' FROM unnest($1::uuid[]) AS id`,
		`INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at) SELECT least(id,$2::uuid),greatest(id,$2::uuid),$2,'ACCEPTED',now() FROM unnest($1::uuid[]) AS id`,
		`INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) SELECT gen_random_uuid(),id,'Map readers','map readers' FROM unnest($1::uuid[]) AS id`,
		`INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) SELECT owner_id,id,$2 FROM app.audience_groups WHERE owner_id=ANY($1::uuid[])`,
		`INSERT INTO app.category_group_grants(owner_id,category_id,group_id) SELECT c.owner_id,c.id,g.id FROM app.access_categories c JOIN app.audience_groups g USING(owner_id) WHERE c.owner_id=ANY($1::uuid[])`,
		`INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source,created_by)
    SELECT gen_random_uuid(),owner_id,id,'PUBLISHED','Additional point',ST_SetSRID(ST_Point(69.25,41.31),4326),'MANUAL',owner_id FROM app.access_categories WHERE owner_id=ANY($1::uuid[])`,
	}
	for _, statement := range statements {
		args := []any{extra}
		if strings.Contains(statement, "$2") {
			args = append(args, f.actor)
		}
		if _, err := f.admins[0].Exec(t.Context(), statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	return snapshot, extra
}
