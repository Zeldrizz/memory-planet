//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func relationID(t *testing.T, db *pgx.Conn, actor, scope, key string) string {
	t.Helper()
	var id string
	if err := db.QueryRow(t.Context(), `SELECT id::text FROM app.relationship_commands WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3`, actor, scope, security.Hash(key)).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}
func readyRelation(t *testing.T, db *pgx.Conn, id string) {
	t.Helper()
	if _, err := db.Exec(t.Context(), `UPDATE app.relationship_commands SET available_at=clock_timestamp()-interval '1 second',lease_token=NULL,lease_until=NULL WHERE id=$1 AND state='ACCEPTED'`, id); err != nil {
		t.Fatal(err)
	}
}
func relationFault(t *testing.T, db *pgx.Conn, kind string, enable bool) {
	t.Helper()
	statement := `DROP TRIGGER fixture_relation_fault ON app.relationship_commands;DROP FUNCTION app.fixture_relation_fault()`
	table := "app.relationship_commands"
	condition := "NEW.state='SUCCEEDED'"
	if kind == "decision" {
		table = "app.relationship_attempts"
		condition = "NEW.decision='COMMIT'"
		statement = `DROP TRIGGER fixture_relation_fault ON app.relationship_attempts;DROP FUNCTION app.fixture_relation_fault()`
	}
	if enable {
		statement = `CREATE FUNCTION app.fixture_relation_fault() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF ` + condition + ` THEN RAISE EXCEPTION 'fixture coordinator unavailable' USING ERRCODE='40001';END IF;RETURN NEW;END;$$;CREATE TRIGGER fixture_relation_fault BEFORE UPDATE ON ` + table + ` FOR EACH ROW EXECUTE FUNCTION app.fixture_relation_fault()`
	}
	if _, err := db.Exec(t.Context(), statement); err != nil {
		t.Fatal(err)
	}
}

type unavailableRelationAuthority struct{ calls atomic.Int32 }

func (d *unavailableRelationAuthority) Statuses(context.Context, []string) (identity.StatusBatch, error) {
	d.calls.Add(1)
	return identity.StatusBatch{}, fault.New("dependency_unavailable")
}

func TestRoutedRelations(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_relations")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := commandAuthority(f)
	newRelations := func(t *testing.T) *postgres.RoutedRelations {
		t.Helper()
		r, err := postgres.NewRoutedRelations(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := newRelations(t)
	ctx := t.Context()
	clearPair := func(t *testing.T, peer string) {
		t.Helper()
		for _, db := range f.admins {
			if _, err := db.Exec(ctx, `DELETE FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, f.actor, peer); err != nil {
				t.Fatal(err)
			}
		}
	}
	pair := func(t *testing.T, index int, peer, id, state string, version int64) {
		t.Helper()
		var got, actual string
		var v int64
		if err := f.admins[index].QueryRow(ctx, `SELECT id::text,state,version FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, f.actor, peer).Scan(&got, &actual, &v); err != nil || got != id || actual != state || v != version {
			t.Fatal("pair copy", index, got, actual, v, err)
		}
	}
	absent := func(t *testing.T, index int, peer string) {
		t.Helper()
		var exists bool
		if err := f.admins[index].QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid))`, f.actor, peer).Scan(&exists); err != nil || exists {
			t.Fatal("unexpected relationship", index, exists, err)
		}
	}
	clearPair(t, f.b)
	t.Run("request, accept and stable command binding on two primaries", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		out, err := r.FriendRequest(ctx, f.fresh(), c, f.b)
		if err != nil || out.Status != 201 {
			t.Fatal(out, err)
		}
		for i := range f.admins {
			pair(t, i, f.b, out.ID, "PENDING", 1)
		}
		replay, err := r.FriendRequest(ctx, f.fresh(), c, f.b)
		if err != nil || replay.ID != out.ID || replay.Status != 201 || !replay.Replayed {
			t.Fatal("request replay", replay, err)
		}
		if _, err := r.FriendRequest(ctx, f.fresh(), c, f.a); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("key redirected to another peer", err)
		}
		bad := ownerMutation(f.actor, "POST /api/v1/friend-requests/"+out.ID+"/accept")
		if _, err := r.RequestAction(ctx, f.fresh(), bad, out.ID, 1, true); fault.Code(err) != "operation_not_allowed" {
			t.Fatal("requester accepted own request", err)
		}
		version := ownerMutation(f.b, "POST /api/v1/friend-requests/"+out.ID+"/accept")
		if _, err := r.RequestAction(ctx, actorSnapshot(f, f.b), version, out.ID, 2, true); fault.Code(err) != "version_conflict" {
			t.Fatal("wrong version accepted", err)
		}
		accept := ownerMutation(f.b, "POST /api/v1/friend-requests/"+out.ID+"/accept")
		accepted, err := r.RequestAction(ctx, actorSnapshot(f, f.b), accept, out.ID, 1, true)
		if err != nil || accepted.ID != out.ID || accepted.Status != 200 {
			t.Fatal(accepted, err)
		}
		for i := range f.admins {
			pair(t, i, f.b, out.ID, "ACCEPTED", 2)
		}
		var createdA, createdB, acceptedA, acceptedB time.Time
		if err := f.admins[0].QueryRow(ctx, `SELECT created_at,accepted_at FROM app.friendships WHERE id=$1`, out.ID).Scan(&createdA, &acceptedA); err != nil {
			t.Fatal(err)
		}
		if err := f.admins[1].QueryRow(ctx, `SELECT created_at,accepted_at FROM app.friendships WHERE id=$1`, out.ID).Scan(&createdB, &acceptedB); err != nil {
			t.Fatal(err)
		}
		if !createdA.Equal(createdB) || !acceptedA.Equal(acceptedB) {
			t.Fatal("mirrored relationship timestamps differ", createdA, createdB, acceptedA, acceptedB)
		}
		if _, err := r.RequestAction(ctx, actorSnapshot(f, f.b), version, out.ID, 2, true); fault.Code(err) != "version_conflict" {
			t.Fatal("negative receipt changed after resource update", err)
		}
	})
	t.Run("same primary uses one participant and cancellation replays after deletion", func(t *testing.T) {
		clearPair(t, f.a)
		c := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		out, err := r.FriendRequest(ctx, f.fresh(), c, f.a)
		if err != nil {
			t.Fatal(err)
		}
		pair(t, 0, f.a, out.ID, "PENDING", 1)
		absent(t, 1, f.a)
		id := relationID(t, f.admins[0], c.Actor, c.Scope, c.Key)
		for i, db := range f.admins {
			var n int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM runtime.prepared_receipts WHERE command_id IN(SELECT id FROM app.relationship_attempts WHERE command_id=$1)`, id).Scan(&n); err != nil || (i == 0 && n != 1) || (i == 1 && n != 0) {
				t.Fatal("same primary participant count", i, n, err)
			}
		}
		cancel := ownerMutation(f.actor, "DELETE /api/v1/friend-requests/"+out.ID)
		deleted, err := r.RequestAction(ctx, f.fresh(), cancel, out.ID, 1, false)
		if err != nil || deleted.Status != 204 {
			t.Fatal(deleted, err)
		}
		again, err := r.RequestAction(ctx, f.fresh(), cancel, out.ID, 1, false)
		if err != nil || again.ID != out.ID || again.Status != 204 || !again.Replayed {
			t.Fatal("deleted request lost replay", again, err)
		}
	})
	t.Run("block revokes both owners, keeps foreign copies untouched and journals once", func(t *testing.T) {
		group := uuid.NewString()
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) VALUES($1,$2,'Peer readers','peer readers')`, group, f.actor); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) VALUES($1,$2,$3)`, f.actor, group, f.b); err != nil {
			t.Fatal(err)
		}
		c := ownerMutation(f.actor, "PUT /api/v1/me/blocks/"+f.b)
		out, err := r.RestrictPerson(ctx, f.fresh(), c, f.b, "block")
		if err != nil || out.Status != 202 || out.OperationID == "" {
			t.Fatal(out, err)
		}
		for i, db := range f.admins {
			var blocked bool
			if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.user_blocks WHERE blocker_id=$1 AND blocked_id=$2)`, f.actor, f.b).Scan(&blocked); err != nil || !blocked {
				t.Fatal("block copy", i, err)
			}
			absent(t, i, f.b)
		}
		var local, foreign, peerMembers, privacy int
		if err := f.admins[0].QueryRow(ctx, `SELECT (SELECT count(*) FROM app.audience_group_members WHERE owner_id=$1 AND member_user_id=$2),(SELECT count(*) FROM app.audience_group_members WHERE owner_id=$2 AND member_user_id=$1),(SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1 AND action='PERSON_BLOCK')`, f.actor, f.b).Scan(&local, &foreign, &privacy); err != nil || local != 0 || foreign != 1 || privacy != 1 {
			t.Fatal("owner scoped revocation", local, foreign, privacy, err)
		}
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.audience_group_members WHERE owner_id=$1 AND member_user_id=$2`, f.b, f.actor).Scan(&peerMembers); err != nil || peerMembers != 0 {
			t.Fatal("peer group access remained", peerMembers, err)
		}
		op, err := f.reads.PrivacyOperation(ctx, f.fresh(), out.OperationID)
		if err != nil || op["privacy_state"] != "APPLIED_PENDING_JOURNAL" {
			t.Fatal("privacy operation", op, err)
		}
		again, err := r.RestrictPerson(ctx, f.fresh(), c, f.b, "block")
		if err != nil || again.OperationID != out.OperationID || !again.Replayed {
			t.Fatal("block replay", again, err)
		}
		un := ownerMutation(f.actor, "DELETE /api/v1/me/blocks/"+f.b)
		if out, err := r.RestrictPerson(ctx, f.fresh(), un, f.b, "unblock"); err != nil || out.Status != 204 {
			t.Fatal(out, err)
		}
		for i, db := range f.admins {
			var blocked bool
			if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.user_blocks WHERE blocker_id=$1 AND blocked_id=$2)`, f.actor, f.b).Scan(&blocked); err != nil || blocked {
				t.Fatal("unblock copy", i, err)
			}
			absent(t, i, f.b)
		}
	})

	t.Run("unfriend removes access without creating a block", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		created, err := r.FriendRequest(ctx, f.fresh(), c, f.b)
		if err != nil {
			t.Fatal(err)
		}
		accept := ownerMutation(f.b, "POST /api/v1/friend-requests/"+created.ID+"/accept")
		if _, err := r.RequestAction(ctx, actorSnapshot(f, f.b), accept, created.ID, 1, true); err != nil {
			t.Fatal(err)
		}
		c = ownerMutation(f.actor, "DELETE /api/v1/friends/"+f.b)
		out, err := r.RestrictPerson(ctx, f.fresh(), c, f.b, "unfriend")
		if err != nil || out.Status != 202 || out.OperationID == "" {
			t.Fatal(out, err)
		}
		for i, db := range f.admins {
			absent(t, i, f.b)
			var blocked bool
			if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.user_blocks WHERE blocker_id=$1 AND blocked_id=$2)`, f.actor, f.b).Scan(&blocked); err != nil || blocked {
				t.Fatal("unfriend created a block", i, err)
			}
		}
	})
	t.Run("predecision failure aborts all attempts before a retry", func(t *testing.T) {
		relationFault(t, f.admins[0], "decision", true)
		c := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		if _, err := r.FriendRequest(ctx, f.fresh(), c, f.b); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("decision failure", err)
		}
		id := relationID(t, f.admins[0], c.Actor, c.Scope, c.Key)
		for i := range f.admins {
			absent(t, i, f.b)
		}
		relationFault(t, f.admins[0], "decision", false)
		readyRelation(t, f.admins[0], id)
		restarted := newRelations(t)
		if _, err := restarted.Execute(ctx, c.Actor, id); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("recovered undecided attempt was committed", err)
		}
		for _, db := range f.admins {
			var n int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()`).Scan(&n); err != nil || n != 0 {
				t.Fatal("abort left prepared locks", n, err)
			}
		}
		readyRelation(t, f.admins[0], id)
		result, err := restarted.FriendRequest(ctx, f.fresh(), c, f.b)
		if err != nil || result.Status != 201 || !result.Replayed {
			t.Fatal("same public key could not retry", result, err)
		}
		var attempts int
		if err := f.admins[0].QueryRow(ctx, `SELECT count(*) FROM app.relationship_attempts WHERE command_id=$1`, id).Scan(&attempts); err != nil || attempts != 2 {
			t.Fatal("attempt identity not renewed", attempts, err)
		}
		cancel := ownerMutation(f.actor, "DELETE /api/v1/friend-requests/"+result.ID)
		if _, err := restarted.RequestAction(ctx, f.fresh(), cancel, result.ID, 1, false); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("postcommit result failure recovers without fresh authorization", func(t *testing.T) {
		relationFault(t, f.admins[0], "result", true)
		c := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		if _, err := r.FriendRequest(ctx, f.fresh(), c, f.b); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		id := relationID(t, f.admins[0], c.Actor, c.Scope, c.Key)
		var resource string
		if err := f.admins[0].QueryRow(ctx, `SELECT resource_id::text FROM app.relationship_commands WHERE id=$1`, id).Scan(&resource); err != nil {
			t.Fatal(err)
		}
		for i := range f.admins {
			pair(t, i, f.b, resource, "PENDING", 1)
		}
		relationFault(t, f.admins[0], "result", false)
		readyRelation(t, f.admins[0], id)
		unavailable := &unavailableRelationAuthority{}
		recovered, err := postgres.NewRoutedRelations(router, access.Service{Directory: unavailable}, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		workCtx, stop := context.WithTimeout(ctx, 35*time.Second)
		done := make(chan error, 1)
		go func() { done <- recovered.Run(workCtx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
		defer func() {
			stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()
		for {
			var state string
			if err := f.admins[0].QueryRow(workCtx, `SELECT state FROM app.relationship_commands WHERE id=$1`, id).Scan(&state); err != nil {
				t.Fatal(err)
			}
			if state == "SUCCEEDED" {
				break
			}
			select {
			case <-workCtx.Done():
				t.Fatal("worker did not finish committed command")
			case <-time.After(20 * time.Millisecond):
			}
		}
		if unavailable.calls.Load() != 0 {
			t.Fatal("committed effect depended on a new authorization decision")
		}
		replay, err := r.FriendRequest(ctx, f.fresh(), c, f.b)
		if err != nil || replay.ID != resource || !replay.Replayed {
			t.Fatalf("recovered result=%+v error=%v admission_busy=%t route_unavailable=%t", replay, err, errors.Is(err, shards.ErrBusy), errors.Is(err, shards.ErrRouteUnavailable))
		}
	})

	t.Run("partial commit never reports privacy before the peer is committed", func(t *testing.T) {
		var resource string
		if err := f.admins[0].QueryRow(ctx, `SELECT id::text FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, f.actor, f.b).Scan(&resource); err != nil {
			t.Fatal(err)
		}
		accept := ownerMutation(f.b, "POST /api/v1/friend-requests/"+resource+"/accept")
		stopWatching := watchSlowRelation(t, f)
		_, acceptErr := r.RequestAction(ctx, actorSnapshot(f, f.b), accept, resource, 1, true)
		stopWatching()
		if acceptErr != nil {
			for cause := acceptErr; cause != nil; cause = errors.Unwrap(cause) {
				var databaseError *pgconn.PgError
				if errors.As(cause, &databaseError) {
					t.Logf("relation SQLSTATE=%s", databaseError.Code)
				}
				t.Logf("relation cause type=%T deadline=%t", cause, errors.Is(cause, context.DeadlineExceeded))
			}
			t.Fatal(acceptErr)
		}
		blocker, err := pgx.Connect(ctx, f.source.Nodes[0].AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close(context.Background())
		if _, err := blocker.Exec(ctx, `SELECT pg_advisory_lock(987654321)`); err != nil {
			t.Fatal(err)
		}
		defer blocker.Exec(context.Background(), `SELECT pg_advisory_unlock(987654321)`)
		if _, err := f.admins[0].Exec(ctx, `CREATE FUNCTION app.fixture_commit_gate() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW.decision='COMMIT' THEN PERFORM pg_advisory_xact_lock(987654321);END IF;RETURN NEW;END;$$;
            CREATE TRIGGER fixture_commit_gate BEFORE UPDATE ON app.relationship_attempts FOR EACH ROW EXECUTE FUNCTION app.fixture_commit_gate()`); err != nil {
			t.Fatal(err)
		}
		defer f.admins[0].Exec(context.Background(), `DROP TRIGGER fixture_commit_gate ON app.relationship_attempts;DROP FUNCTION app.fixture_commit_gate()`)
		var privacyBefore int
		if err := f.admins[0].QueryRow(ctx, `SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1 AND action='PERSON_BLOCK'`, f.actor).Scan(&privacyBefore); err != nil {
			t.Fatal(err)
		}
		c := ownerMutation(f.actor, "PUT /api/v1/me/blocks/"+f.b)
		done := make(chan error, 1)
		go func() { _, err := r.RestrictPerson(ctx, f.fresh(), c, f.b, "block"); done <- err }()
		waitCtx, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer stop()
		for {
			var waiting bool
			if err := f.admins[0].QueryRow(waitCtx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename='mp_memories_runtime' AND wait_event_type='Lock' AND query LIKE '%relationship_attempts a SET decision%')`).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting {
				break
			}
			select {
			case <-waitCtx.Done():
				t.Fatal("coordinator did not reach decision gate")
			case <-time.After(5 * time.Millisecond):
			}
		}
		if _, err := f.admins[1].Exec(ctx, `ALTER ROLE mp_memories_runtime NOLOGIN`); err != nil {
			t.Fatal(err)
		}
		defer f.admins[1].Exec(context.Background(), `ALTER ROLE mp_memories_runtime LOGIN`)
		if _, err := f.admins[1].Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND usename='mp_memories_runtime'`); err != nil {
			t.Fatal(err)
		}
		if _, err := blocker.Exec(ctx, `SELECT pg_advisory_unlock(987654321)`); err != nil {
			t.Fatal(err)
		}
		if err := <-done; fault.Code(err) != "dependency_unavailable" {
			t.Fatal("partial commit returned success", err)
		}
		id := relationID(t, f.admins[0], c.Actor, c.Scope, c.Key)
		var decision string
		var privacyAfter, prepared int
		if err := f.admins[0].QueryRow(ctx, `SELECT a.decision,(SELECT count(*) FROM app.privacy_intents WHERE owner_id=c.actor_id AND action='PERSON_BLOCK') FROM app.relationship_commands c JOIN app.relationship_attempts a ON a.id=c.attempt_id WHERE c.id=$1`, id).Scan(&decision, &privacyAfter); err != nil || decision != "COMMIT" || privacyAfter != privacyBefore {
			t.Fatal("premature privacy confirmation", decision, privacyBefore, privacyAfter, err)
		}
		absent(t, 0, f.b)
		pair(t, 1, f.b, resource, "ACCEPTED", 2)
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()`).Scan(&prepared); err != nil || prepared != 1 {
			t.Fatal("second participant was lost", prepared, err)
		}
		if _, err := f.admins[1].Exec(ctx, `ALTER ROLE mp_memories_runtime LOGIN`); err != nil {
			t.Fatal(err)
		}
		readyRelation(t, f.admins[0], id)
		unavailable := &unavailableRelationAuthority{}
		recovered, err := postgres.NewRoutedRelations(router, access.Service{Directory: unavailable}, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		out, err := recovered.Execute(ctx, c.Actor, id)
		if err != nil || out.Status != 202 || out.OperationID == "" {
			t.Fatal("partial commit recovery", out, err)
		}
		if unavailable.calls.Load() != 0 {
			t.Fatal("partial COMMIT was reauthorized")
		}
		absent(t, 1, f.b)
		var count int
		if err := f.admins[0].QueryRow(ctx, `SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1 AND action='PERSON_BLOCK'`, f.actor).Scan(&count); err != nil || count != privacyBefore+1 {
			t.Fatal("privacy intent not created exactly once", count, err)
		}
		again, err := r.RestrictPerson(ctx, f.fresh(), c, f.b, "block")
		if err != nil || again.OperationID != out.OperationID || !again.Replayed {
			t.Fatal("partial commit lost replay", again, err)
		}
	})
	t.Run("runtime cannot rewrite bindings or terminal decisions", func(t *testing.T) {
		db, err := pgx.Connect(ctx, f.source.Nodes[0].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(ctx)
		for _, query := range []string{`DELETE FROM app.relationship_commands`, `UPDATE app.relationship_commands SET binding_hash=decode(repeat('00',32),'hex')`, `DELETE FROM app.relationship_attempts`, `UPDATE app.relationship_attempts SET decision='COMMIT' WHERE decision='ABORT'`} {
			if _, err := db.Exec(ctx, query); err == nil {
				t.Fatal("runtime could alter retained authority", query)
			}
		}
	})
	t.Run("terminal_replay_requires_its_read_guard_but_no_new_execution_claim", func(t *testing.T) {
		clearPair(t, f.a)
		c := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		created, err := r.FriendRequest(ctx, f.fresh(), c, f.a)
		if err != nil || created.Status != 201 {
			t.Fatal(created, err)
		}
		proxy := testkit.CutCommitACK(t, f.source.Nodes[0].RuntimeDSN, "FROM app.relationship_commands")
		source := f.source
		source.Nodes = append([]testkit.SQLShardNode(nil), f.source.Nodes...)
		source.Nodes[0].RuntimeDSN = proxy.DSN
		_, cutRouter := memoryReadRouterWithLimit(t, source, 1, 1)
		cut, err := postgres.NewRoutedRelations(cutRouter, access.Service{Directory: directory}, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		if result, err := cut.FriendRequest(ctx, f.fresh(), c, f.a); fault.Code(err) != "dependency_unavailable" || result.ID != "" {
			t.Fatal("unconfirmed terminal read escaped failed COMMIT", result, err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("terminal read COMMIT response was not cut")
		}
		// The request's batch read still pins all actor buckets through its
		// SECURITY DEFINER guard. Remove only the runtime's direct claim capability:
		// a terminal replay has no execution work that needs another owner root.
		revoke := `REVOKE EXECUTE ON FUNCTION runtime.require_bucket(integer,text,text,bigint,uuid) FROM mp_memories_runtime`
		grant := `GRANT EXECUTE ON FUNCTION runtime.require_bucket(integer,text,text,bigint,uuid) TO mp_memories_runtime`
		if _, err := f.admins[0].Exec(ctx, revoke); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := f.admins[0].Exec(context.Background(), grant); err != nil {
				t.Error(err)
			}
		}()
		replay, err := r.FriendRequest(ctx, f.fresh(), c, f.a)
		if err != nil || replay.ID != created.ID || !replay.Replayed {
			var pg *pgconn.PgError
			code := ""
			if errors.As(err, &pg) {
				code = pg.Code
			}
			t.Fatalf("terminal replay required execution again: result=%+v error=%v sqlstate=%s", replay, err, code)
		}
		changed := c
		changed.Hash = append([]byte(nil), c.Hash...)
		changed.Hash[0] ^= 1
		if _, err := r.FriendRequest(ctx, f.fresh(), changed, f.a); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("terminal replay ignored input binding", err)
		}
		bucket, _ := shards.OwnerBucket(f.actor)
		if _, err := f.admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		defer f.admins[0].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, bucket)
		if result, err := r.FriendRequest(ctx, f.fresh(), c, f.a); fault.Code(err) != "dependency_unavailable" || result.ID != "" {
			t.Fatal("terminal read bypassed current owner fence", result, err)
		}
	})
	// This peer is reserved for the following physical-A-paused phase. It has no
	// data or SQL route dependency on A; only B's owner revision is provisioned.
	peer := readOwner(t, f.catalog, "shard-b")
	for _, db := range f.admins {
		if _, err := db.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,provisioned,handle,display_name,avatar) VALUES($1,'ACTIVE',1,1,true,'healthy_peer','Healthy peer','planet-sage')`, peer); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.owner_revisions(owner_id) VALUES($1)`, peer); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(ctx, `CREATE TABLE app.relationship_fixture(peer uuid PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.relationship_fixture VALUES($1)`, peer); err != nil {
		t.Fatal(err)
	}
	for _, db := range f.admins {
		var n int
		if err := db.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()`).Scan(&n); err != nil || n != 0 {
			t.Fatal("prepared transactions remain", n, err)
		}
	}
}

func TestRelationsWithUnrelatedPausedPrimary(t *testing.T) {
	source := testkit.SQLShards(t, "mp_memories_relations")
	_, router := memoryReadRouterWithLimit(t, source, 1, 1)
	db, err := pgx.Connect(t.Context(), source.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	actor := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	var peer string
	if err := db.QueryRow(t.Context(), `SELECT peer::text FROM app.relationship_fixture`).Scan(&peer); err != nil {
		t.Fatal(err)
	}
	snapshot := access.Snapshot{Actor: actor, CheckedAt: time.Now()}
	directory := &commandDirectory{statuses: map[string]identity.AccountStatus{}}
	for _, id := range []string{actor, peer} {
		status := identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + id[:8], DisplayName: "Healthy owner", Avatar: "planet-sage"}
		directory.statuses[id] = status
		snapshot.Statuses = append(snapshot.Statuses, status)
		snapshot.Profiles = append(snapshot.Profiles, identity.ProfileCard{ID: id, Version: 1, Handle: status.Handle, DisplayName: status.DisplayName, Avatar: status.Avatar})
	}
	r, err := postgres.NewRoutedRelations(router, access.Service{Directory: directory}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	started := time.Now()
	c := ownerMutation(actor, "POST /api/v1/friend-requests")
	out, err := r.FriendRequest(ctx, snapshot, c, peer)
	if err != nil || out.Status != 201 {
		t.Fatal(out, err)
	}
	accepted := snapshot
	accepted.Actor = peer
	accepted.CheckedAt = time.Now()
	c = ownerMutation(peer, "POST /api/v1/friend-requests/"+out.ID+"/accept")
	if out, err := r.RequestAction(ctx, accepted, c, out.ID, 1, true); err != nil || out.Status != 200 {
		t.Fatal(out, err)
	}
	snapshot.CheckedAt = time.Now()
	c = ownerMutation(actor, "PUT /api/v1/me/blocks/"+peer)
	if out, err := r.RestrictPerson(ctx, snapshot, c, peer, "block"); err != nil || out.Status != 202 || out.OperationID == "" {
		t.Fatal(out, err)
	}
	t.Logf("Healthy B request, accept and block with A physically paused: %s", time.Since(started))
}

// Report lock metadata only if the ordinary accept exceeds two seconds. The
// diagnostic never prints SQL text, DSNs, command payloads or credentials.
func watchSlowRelation(t *testing.T, f memoryReadFixture) func() {
	t.Helper()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-stop:
			return
		case <-timer.C:
		}
		for index, node := range f.source.Nodes {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			db, err := pgx.Connect(ctx, node.AdminDSN)
			if err == nil {
				var state string
				err = db.QueryRow(ctx, `SELECT jsonb_build_object(
                    'prepared',(SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()),
                    'waits',(SELECT coalesce(jsonb_agg(jsonb_build_object('type',wait_event_type,'event',wait_event,
                        'blockers',pg_blocking_pids(pid),'operation',split_part(query,' ',1))), '[]')
                        FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND state='active'),
                    'commands',(SELECT coalesce(jsonb_agg(jsonb_build_object('state',state,'attempt',attempt_id IS NOT NULL)), '[]')
                        FROM app.relationship_commands WHERE state='ACCEPTED'))::text`).Scan(&state)
				if err == nil {
					t.Logf("slow relation primary=%d %s", index, state)
				}
				_ = db.Close(context.Background())
			}
			if err != nil {
				t.Logf("relation diagnostic primary=%d unavailable type=%T", index, err)
			}
			cancel()
		}
	}()
	return func() { close(stop); <-done }
}
