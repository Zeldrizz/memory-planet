//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/testkit"
)

type commandDirectory struct {
	mu       sync.Mutex
	statuses map[string]identity.AccountStatus
}

func (d *commandDirectory) Statuses(_ context.Context, ids []string) (identity.StatusBatch, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := identity.StatusBatch{}
	for _, id := range ids {
		status, ok := d.statuses[id]
		if !ok {
			return out, fault.New("dependency_unavailable")
		}
		out.Items = append(out.Items, status)
	}
	return out, nil
}
func commandAuthority(f memoryReadFixture) *commandDirectory {
	d := &commandDirectory{statuses: map[string]identity.AccountStatus{}}
	for _, status := range f.snapshot.Statuses {
		for _, profile := range f.snapshot.Profiles {
			if profile.ID == status.ID {
				status.Handle, status.DisplayName, status.Avatar = profile.Handle, profile.DisplayName, profile.Avatar
			}
		}
		d.statuses[status.ID] = status
	}
	return d
}
func ownerMutation(actor, scope string) memory.Command {
	return memory.Command{Actor: actor, Scope: scope, Key: uuid.NewString(), Hash: security.Hash("fixture request")}
}
func actorSnapshot(f memoryReadFixture, actor string) access.Snapshot {
	out := f.fresh()
	out.Actor = actor
	return out
}
func createInput(title string) memory.Input {
	return memory.Input{Title: title, Body: "Private body for durable workflow", Location: &memory.Location{Lon: 69.25, Lat: 41.31, Source: "MANUAL"}}
}

func ownerWorkflowID(t *testing.T, db *pgx.Conn, c memory.Command) string {
	t.Helper()
	var id string
	if err := db.QueryRow(t.Context(), `SELECT id::text FROM app.owner_commands WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3`, c.Actor, c.Scope, security.Hash(c.Key)).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}
func rejectOwnerAck(t *testing.T, db *pgx.Conn, enable bool) {
	t.Helper()
	statement := `DROP TRIGGER fixture_reject_ack ON app.owner_commands;DROP FUNCTION app.fixture_reject_ack()`
	if enable {
		statement = `CREATE FUNCTION app.fixture_reject_ack() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
        IF NEW.state IN ('SUCCEEDED','FAILED') THEN RAISE EXCEPTION 'fixture acknowledgement unavailable' USING ERRCODE='40001';END IF;RETURN NEW;END;$$;
        CREATE TRIGGER fixture_reject_ack BEFORE UPDATE ON app.owner_commands FOR EACH ROW EXECUTE FUNCTION app.fixture_reject_ack()`
	}
	if _, err := db.Exec(t.Context(), statement); err != nil {
		t.Fatal(err)
	}
}
func rejectOwnerReceipt(t *testing.T, db *pgx.Conn, enable bool) {
	t.Helper()
	statement := `DROP TRIGGER fixture_reject_receipt ON app.owner_command_receipts;DROP FUNCTION app.fixture_reject_receipt()`
	if enable {
		statement = `CREATE FUNCTION app.fixture_reject_receipt() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
        RAISE EXCEPTION 'fixture target commit unavailable' USING ERRCODE='40001';END;$$;
        CREATE TRIGGER fixture_reject_receipt BEFORE INSERT ON app.owner_command_receipts FOR EACH ROW EXECUTE FUNCTION app.fixture_reject_receipt()`
	}
	if _, err := db.Exec(t.Context(), statement); err != nil {
		t.Fatal(err)
	}
}

func prepareCommandOwners(t *testing.T, f memoryReadFixture) {
	t.Helper()
	ctx := t.Context()
	for index, db := range f.admins {
		for _, owner := range []string{f.actor, f.a, f.b, f.hidden} {
			route, _ := f.catalog.Owner(owner)
			if route.ShardID == f.source.Nodes[index].ID {
				if _, err := db.Exec(ctx, `INSERT INTO app.owner_revisions(owner_id) VALUES($1)`, owner); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.Exec(ctx, `INSERT INTO app.access_categories(owner_id,name,normalized_name,is_private_system) VALUES($1,'Private','private',true)`, owner); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestRoutedMemoryCommands(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_commands")
	authority := commandAuthority(f)
	source := access.Service{Directory: authority, Relations: f.reads}
	commands, err := postgres.NewRoutedCommands(f.router, source, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	prepareCommandOwners(t, f)
	album := uuid.NewString()
	if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,collaborative) VALUES($1,$2,'Joint album',true,true)`, album, f.b); err != nil {
		t.Fatal(err)
	}
	if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, album, f.actor); err != nil {
		t.Fatal(err)
	}
	shared := createInput("Cross-owner contribution")
	shared.CollectionIDs = []string{album}
	var contribution string
	t.Run("same_primary_creation_and_global_key_binding", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/memories")
		in := createInput("Own command")
		out, err := commands.CreateMemory(ctx, f.fresh(), f.actor, c, in)
		if err != nil || out.Status != 201 || out.Replayed {
			t.Fatal("first write", out, err)
		}
		replay, err := commands.CreateMemory(ctx, f.fresh(), f.actor, c, in)
		if err != nil || replay.ID != out.ID || replay.Status != 201 || !replay.Replayed {
			t.Fatal("stable HTTP outcome lost", replay, err)
		}
		if _, err = commands.CreateMemory(ctx, f.fresh(), f.b, c, in); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("same key moved to another owner", err)
		}
		changed := in
		changed.Title = "Changed without changing caller hash"
		if _, err = commands.CreateMemory(ctx, f.fresh(), f.actor, c, changed); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("payload not included in binding", err)
		}
	})
	t.Run("hundred_replays_and_concurrent_versions", func(t *testing.T) {
		const replays = 100
		input := shared
		input.Title = "Concurrent version fixture"
		create := ownerMutation(f.actor, "POST /api/v1/memories")
		created, err := commands.CreateMemory(ctx, f.fresh(), f.b, create, input)
		if err != nil || created.Status != 201 || created.ID == "" {
			t.Fatal("create did not return a committed record", created, err)
		}
		for i := range replays {
			reply, err := commands.CreateMemory(ctx, f.fresh(), f.b, create, input)
			if err != nil || !reply.Replayed || reply.ID != created.ID || reply.Status != created.Status {
				t.Fatalf("creation replay %d changed the result: %+v, %v", i+1, reply, err)
			}
		}
		var one bool
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*)=1 FROM app.memories WHERE owner_id=$1 AND title=$2`, f.b, input.Title).Scan(&one); err != nil || !one {
			t.Fatal("a replay created additional memories", err)
		}
		before, err := f.reads.Memory(ctx, f.fresh(), f.b, created.ID)
		if err != nil {
			t.Fatal(err)
		}

		type edit struct {
			title string
			err   error
		}
		start := make(chan struct{})
		edits := make(chan edit, 2)
		for _, actor := range []string{f.b, f.actor} {
			go func() {
				<-start
				title := "Edit from " + actor
				patch := memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}}
				command := ownerMutation(actor, "PATCH /api/v1/memories/"+created.ID)
				_, err := commands.PatchMemory(ctx, actorSnapshot(f, actor), f.b, command, created.ID, before.Version, patch)
				edits <- edit{title, err}
			}()
		}
		close(start)
		var winner string
		var conflicts int
		for range 2 {
			attempt := <-edits
			switch {
			case attempt.err == nil:
				winner = attempt.title
			case fault.Code(attempt.err) == "version_conflict":
				conflicts++
			default:
				t.Fatal("unexpected concurrent edit result", attempt.err)
			}
		}
		after, err := f.reads.Memory(ctx, f.fresh(), f.b, created.ID)
		if err != nil || conflicts != 1 || after.Version != before.Version+1 || after.Title != winner || winner == "" {
			t.Fatal("concurrent edit lost the winning version", after, winner, conflicts, err)
		}

		trash := ownerMutation(f.b, "DELETE /api/v1/memories/"+created.ID)
		remove := func() (memory.Mutation, error) {
			return commands.TransitionMemory(ctx, actorSnapshot(f, f.b), f.b, trash, created.ID, after.Version, "trash")
		}
		removed, err := remove()
		if err != nil || removed.Status != 202 || removed.OperationID == "" {
			t.Fatal("trash did not admit its durable operation", removed, err)
		}
		for i := range replays {
			reply, err := remove()
			if err != nil || !reply.Replayed || reply.OperationID != removed.OperationID || reply.Status != removed.Status {
				t.Fatalf("trash replay %d changed the receipt: %+v, %v", i+1, reply, err)
			}
		}
		err = f.admins[1].QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.audit_events WHERE entity_id=$1 AND action='memory.updated')=1
			AND (SELECT count(*) FROM app.privacy_intents WHERE owner_id=$2 AND targets->>'memory_id'=$1::text AND action='MEMORY_TRASH')=1
			AND (SELECT count(*) FROM app.jobs WHERE aggregate_id=$3 AND owner_id=$2 AND kind='PRIVACY_JOURNAL')=1`,
			created.ID, f.b, removed.OperationID).Scan(&one)
		if err != nil || !one {
			t.Fatal("a conflict or replay duplicated a durable effect", err)
		}
	})
	t.Run("collaborative_owner_and_patch_roundtrip", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/memories")
		out, err := commands.CreateMemory(ctx, f.fresh(), f.b, c, shared)
		if err != nil || out.Status != 201 {
			t.Fatal(out, err)
		}
		contribution = out.ID
		record, err := f.reads.Memory(ctx, f.fresh(), f.b, out.ID)
		if err != nil || record.OwnerID != f.b || record.CreatedBy == nil || *record.CreatedBy != f.actor || !record.CanEdit {
			t.Fatal("contributor attribution/ownership", record, err)
		}
		title := "Edited title"
		patch := memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}, Location: memory.Optional[memory.Location]{Set: true, Value: nil}}
		command := ownerMutation(f.actor, "PATCH /api/v1/memories/"+out.ID)
		result, err := commands.PatchMemory(ctx, f.fresh(), f.b, command, out.ID, record.Version, patch)
		if err != nil || result.Status != 202 || result.OperationID == "" {
			t.Fatal(result, err)
		}
		record, err = f.reads.Memory(ctx, f.fresh(), f.b, out.ID)
		if err != nil || record.Title != title || record.Location != nil || record.Body != shared.Body {
			t.Fatal("omitted/null/value PATCH distinction lost", record, err)
		}
		replay, err := commands.PatchMemory(ctx, f.fresh(), f.b, command, out.ID, 1, patch)
		if err != nil || replay.Status != 202 || replay.OperationID != result.OperationID || !replay.Replayed {
			t.Fatal("patch replay changed version outcome", replay, err)
		}
	})
	t.Run("publication_order_and_restrictive_transition", func(t *testing.T) {
		created, err := commands.CreateMemory(ctx, f.fresh(), f.actor, ownerMutation(f.actor, "POST /api/v1/memories"), createInput("Lifecycle command"))
		if err != nil {
			t.Fatal(err)
		}
		published, err := commands.TransitionMemory(ctx, f.fresh(), f.actor, ownerMutation(f.actor, "POST /api/v1/memories/"+created.ID+"/publish"), created.ID, 1, "publish")
		if err != nil || published.Status != 200 {
			t.Fatal(published, err)
		}
		ordered, err := commands.OrderMedia(ctx, f.fresh(), f.actor, ownerMutation(f.actor, "PUT /api/v1/memories/"+created.ID+"/media-order"), created.ID, 2, nil)
		if err != nil || ordered.Status != 200 {
			t.Fatal(ordered, err)
		}
		c := ownerMutation(f.actor, "DELETE /api/v1/memories/"+created.ID)
		trashed, err := commands.TransitionMemory(ctx, f.fresh(), f.actor, c, created.ID, 3, "trash")
		if err != nil || trashed.Status != 202 || trashed.OperationID == "" {
			t.Fatal(trashed, err)
		}
		replayed, err := commands.TransitionMemory(ctx, f.fresh(), f.actor, c, created.ID, 3, "trash")
		if err != nil || replayed.Status != 202 || replayed.OperationID != trashed.OperationID || !replayed.Replayed {
			t.Fatal(replayed, err)
		}
	})
	t.Run("trash_and_restore_do_not_reopen_album_access", func(t *testing.T) {
		created, err := commands.CreateMemory(ctx, f.fresh(), f.b, ownerMutation(f.actor, "POST /api/v1/memories"), shared)
		if err != nil {
			t.Fatal(err)
		}
		owner := actorSnapshot(f, f.b)
		post := "/api/v1/memories/" + created.ID
		if _, err := commands.TransitionMemory(ctx, owner, f.b, ownerMutation(f.b, "POST "+post+"/publish"), created.ID, 1, "publish"); err != nil {
			t.Fatal(err)
		}
		if record, err := f.reads.Memory(ctx, f.fresh(), f.b, created.ID); err != nil || !record.CanEdit {
			t.Fatal("album editor cannot open the initially shared record", err)
		}

		trashed, err := commands.TransitionMemory(ctx, owner, f.b, ownerMutation(f.b, "DELETE "+post), created.ID, 2, "trash")
		if err != nil || trashed.Status != 202 || trashed.OperationID == "" {
			t.Fatal(trashed, err)
		}
		if _, err := f.reads.Memory(ctx, f.fresh(), f.b, created.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("album editor retained access to trash", err)
		}
		record, err := f.reads.Memory(ctx, owner, f.b, created.ID)
		if err != nil || record.State != "TRASHED" || record.PurgeAfter == nil {
			t.Fatal("owner cannot open the trash record", err)
		}

		scope := "POST " + post + "/restore"
		if _, err := commands.TransitionMemory(ctx, f.fresh(), f.b, ownerMutation(f.actor, scope), created.ID, record.Version, "restore"); fault.Code(err) != "resource_not_found" {
			t.Fatal("album editor could restore the record", err)
		}
		var albumVersion int64
		if err := f.admins[1].QueryRow(ctx, `SELECT version FROM app.collections WHERE id=$1`, album).Scan(&albumVersion); err != nil {
			t.Fatal(err)
		}
		restore := ownerMutation(f.b, scope)
		restored, err := commands.TransitionMemory(ctx, owner, f.b, restore, created.ID, record.Version, "restore")
		if err != nil || restored.Status != 200 || restored.ID != created.ID {
			t.Fatal(restored, err)
		}
		replayed, err := commands.TransitionMemory(ctx, owner, f.b, restore, created.ID, record.Version, "restore")
		if err != nil || !replayed.Replayed || replayed.ID != restored.ID {
			t.Fatal("restore lost its original receipt", replayed, err)
		}
		restoredRecord, err := f.reads.Memory(ctx, owner, f.b, created.ID)
		if err != nil || restoredRecord.State != "PUBLISHED" || restoredRecord.Body != shared.Body ||
			restoredRecord.CreatedBy == nil || *restoredRecord.CreatedBy != f.actor || len(restoredRecord.CollectionIDs) != 0 {
			t.Fatal("restore changed contents, authorship, or kept an album grant", err)
		}
		if _, err := f.reads.Memory(ctx, f.fresh(), f.b, created.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("restore reopened access through the album", err)
		}
		var consistent bool
		err = f.admins[1].QueryRow(ctx, `SELECT c.version=$3+1 AND private.is_private_system
		    AND NOT EXISTS (SELECT 1 FROM app.collection_memories WHERE memory_id=m.id)
		    FROM app.memories AS m
		    JOIN app.access_categories AS private ON private.id=m.access_category_id
		    JOIN app.collections AS c ON c.id=$2 WHERE m.id=$1`, created.ID, album, albumVersion).Scan(&consistent)
		if err != nil || !consistent {
			t.Fatal("the album version or privacy policy did not change atomically", err)
		}

		expired := f.records[f.b][1]
		_, err = f.admins[1].Exec(ctx, `UPDATE app.memories SET state='TRASHED',
		    trashed_at=now()-interval '31 days',purge_after=now()-interval '1 day' WHERE id=$1`, expired)
		if err != nil {
			t.Fatal(err)
		}
		expiredScope := "POST /api/v1/memories/" + expired + "/restore"
		if _, err := commands.TransitionMemory(ctx, owner, f.b, ownerMutation(f.b, expiredScope), expired, 1, "restore"); fault.Code(err) != "state_conflict" {
			t.Fatal("restore was accepted after the deadline", err)
		}

		// Expiry also covers rows written before the worker was introduced.
		otherExpired := f.records[f.a][1]
		logical, err := postgres.NewRoutedAttachments(f.router)
		if err != nil {
			t.Fatal(err)
		}
		attached := readyMaterial(t, f, logical, f.a, otherExpired)
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.memories SET state='TRASHED',
		    trashed_at=now()-interval '31 days',purge_after=now()-interval '1 day' WHERE id=$1`, otherExpired); err != nil {
			t.Fatal(err)
		}
		future := f.records[f.b][2]
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.memories SET state='TRASHED',
		    trashed_at=now(),purge_after=now()+interval '30 days' WHERE id=$1`, future); err != nil {
			t.Fatal(err)
		}
		trash, err := postgres.NewRoutedTrash(f.router, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if found, err := trash.Expire(ctx); err != nil || !found {
				t.Fatal("an expired record was not processed", found, err)
			}
		}
		if found, err := trash.Expire(ctx); err != nil || found {
			t.Fatal("future or already processed entries were selected", found, err)
		}
		for _, fixture := range []struct {
			db *pgx.Conn
			id string
		}{{f.admins[0], otherExpired}, {f.admins[1], expired}} {
			var fenced bool
			err := fixture.db.QueryRow(ctx, `SELECT m.state='PURGING' AND m.lifecycle_generation=2
			    AND length(m.title)>0
			    AND (SELECT count(*) FROM app.privacy_intents AS p JOIN app.jobs AS job ON job.aggregate_id=p.id
			        WHERE p.owner_id=m.owner_id AND p.targets->>'memory_id'=m.id::text AND p.action='MEMORY_PURGE'
			        AND p.state='PENDING' AND job.kind='PRIVACY_JOURNAL')=1
			    AND (SELECT count(*) FROM app.audit_events WHERE entity_id=m.id
			        AND action='memory.purge' AND actor_id IS NULL)=1
			    FROM app.memories AS m WHERE m.id=$1`, fixture.id).Scan(&fenced)
			if err != nil || !fenced {
				t.Fatal("expiry must use the durable purge workflow exactly once", err)
			}
		}
		stillRecoverable, err := f.reads.Memory(ctx, owner, f.b, future)
		if err != nil || stillRecoverable.State != "TRASHED" {
			t.Fatal("expiry touched a record before its deadline", err)
		}

		checkFinalization := func(want bool) {
			t.Helper()
			if finished, err := trash.Finalize(ctx); err != nil || finished != want {
				t.Fatal("unexpected purge completion", finished, err)
			}
		}
		checkFinalization(false)
		var actionID string
		if err := f.admins[0].QueryRow(ctx, `
		    SELECT id::text FROM app.attachment_actions WHERE asset_id=$1 AND kind='DETACH'`,
			attached.Fence.AssetID).Scan(&actionID); err != nil {
			t.Fatal(err)
		}
		acknowledgeActionJournal(t, f.admins[0], actionID)
		checkFinalization(false)
		actions, err := postgres.NewRoutedAttachmentActions(f.router, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		action, err := actions.AttachmentAction(ctx, f.a, actionID)
		if err != nil {
			t.Fatal(err)
		}
		if err := actions.AcknowledgeAttachmentAction(ctx, f.a, actionReceipt(action, "ACCEPTED")); err != nil {
			t.Fatal(err)
		}
		checkFinalization(false)
		if err := actions.AcknowledgeAttachmentAction(ctx, f.a, actionReceipt(action, "COMPLETE")); err != nil {
			t.Fatal(err)
		}
		checkFinalization(true)
		checkFinalization(false)
		var erased bool
		err = f.admins[0].QueryRow(ctx, `SELECT m.state='PURGED' AND m.title='' AND m.body_markdown='' AND m.approved_location IS NULL
		    AND m.created_by IS NULL AND m.purged_at IS NOT NULL AND m.lifecycle_generation=3 AND m.purge_after IS NULL
		    AND a.state='PURGED' AND a.display_name='' AND a.caption='' AND a.descriptor='{}'::jsonb
		    AND (SELECT count(*) FROM app.audit_events WHERE entity_id=m.id AND action='memory.purged')=1
		    FROM app.memories m JOIN app.attachment_slots a ON a.memory_id=m.id WHERE m.id=$1`, otherExpired).Scan(&erased)
		if err != nil || !erased {
			t.Fatal("completed purge retained content or duplicated cleanup", err)
		}
	})
	t.Run("target_failure_rolls_back_all_effects", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/memories")
		in := shared
		in.Title = "Only after retry"
		rejectOwnerReceipt(t, f.admins[1], true)
		_, err := commands.CreateMemory(ctx, f.fresh(), f.b, c, in)
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal("fixture did not stop target commit", err)
		}
		var count int
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE title=$1`, in.Title).Scan(&count); err != nil || count != 0 {
			t.Fatal("effect escaped receipt rollback", count, err)
		}
		rejectOwnerReceipt(t, f.admins[1], false)
		if out, err := commands.CreateMemory(ctx, f.fresh(), f.b, c, in); err != nil || out.Status != 201 {
			t.Fatal(out, err)
		}
	})
	t.Run("lost_ack_recovery_uses_existing_receipt_after_revocation", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/memories")
		in := shared
		in.Title = "Committed before lost ACK"
		rejectOwnerAck(t, f.admins[0], true)
		if _, err := commands.CreateMemory(ctx, f.fresh(), f.b, c, in); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("ack fixture", err)
		}
		id := ownerWorkflowID(t, f.admins[0], c)
		var sealed []byte
		if err := f.admins[0].QueryRow(ctx, `SELECT payload_encrypted FROM app.owner_commands WHERE id=$1`, id).Scan(&sealed); err != nil || strings.Contains(string(sealed), in.Body) {
			t.Fatal("private payload was not encrypted", err)
		}
		var count int
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE title=$1`, in.Title).Scan(&count); err != nil || count != 1 {
			t.Fatal("missing committed effect", count, err)
		}
		rejectOwnerAck(t, f.admins[0], false)
		if _, err = f.admins[1].Exec(ctx, `WITH removed AS(DELETE FROM app.collection_members WHERE collection_id=$1) UPDATE app.collections SET collaborative=false,share_with_friends=false WHERE id=$1`, album); err != nil {
			t.Fatal(err)
		}
		restarted, err := postgres.NewRoutedCommands(f.router, source, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		if err = restarted.Execute(ctx, c.Actor, id); err != nil {
			t.Fatal("receipt recovery required obsolete permission", err)
		}
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE title=$1`, in.Title).Scan(&count); err != nil || count != 1 {
			t.Fatal("ACK retry duplicated effect", count, err)
		}
		var cleared bool
		if err = f.admins[0].QueryRow(ctx, `SELECT state='SUCCEEDED' AND payload_encrypted IS NULL AND payload_key_id IS NULL FROM app.owner_commands WHERE id=$1`, id).Scan(&cleared); err != nil || !cleared {
			t.Fatal("terminal private input retained", err)
		}
		if _, err = f.admins[1].Exec(ctx, `WITH added AS(INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')) UPDATE app.collections SET collaborative=true,share_with_friends=true WHERE id=$1`, album, f.actor); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("same_key_concurrent_callers", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/memories")
		in := shared
		in.Title = "Concurrent single contribution"
		var wait sync.WaitGroup
		results := make(chan memory.Mutation, 8)
		failures := make(chan error, 8)
		for range 8 {
			wait.Go(func() {
				for attempt := 0; attempt < 30; attempt++ {
					out, err := commands.CreateMemory(ctx, f.fresh(), f.b, c, in)
					if err == nil {
						results <- out
						return
					}
					if fault.Code(err) != "dependency_unavailable" {
						failures <- err
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
				failures <- errors.New("same-key callers did not converge")
			})
		}
		wait.Wait()
		close(results)
		close(failures)
		for err := range failures {
			t.Fatal(err)
		}
		id := ""
		for out := range results {
			if id != "" && out.ID != id || out.Status != 201 {
				t.Fatal("concurrent idempotency split", out)
			}
			id = out.ID
		}
		var count int
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE title=$1`, in.Title).Scan(&count); err != nil || count != 1 {
			t.Fatal("duplicate creation", count, err)
		}
	})
	t.Run("stable_negative_receipt_and_wrong_owner", func(t *testing.T) {
		c := ownerMutation(f.actor, "PATCH /api/v1/memories/"+contribution)
		title := "Wrong version"
		patch := memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}}
		if _, err := commands.PatchMemory(ctx, f.fresh(), f.b, c, contribution, 999, patch); fault.Code(err) != "version_conflict" {
			t.Fatal(err)
		}
		if _, err := commands.PatchMemory(ctx, f.fresh(), f.b, c, contribution, 999, patch); fault.Code(err) != "version_conflict" {
			t.Fatal("permanent failure was not stable", err)
		}
		another := ownerMutation(f.actor, "PATCH /api/v1/memories/"+contribution)
		if _, err := commands.PatchMemory(ctx, f.fresh(), f.a, another, contribution, 2, patch); fault.Code(err) != "resource_not_found" {
			t.Fatal("wrong owner touched foreign memory", err)
		}
	})
	t.Run("single_connection_pools_release_before_next_phase", func(t *testing.T) {
		_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
		bounded, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		trace := uuid.NewString()
		out, err := bounded.CreateMemory(correlation.With(ctx, trace), f.fresh(), f.b, ownerMutation(f.actor, "POST /api/v1/memories"), shared)
		if err != nil || out.Status != 201 {
			t.Fatal("coordinator retained a pool connection across phases", out, err)
		}
		var sameTrace bool
		if err = f.admins[1].QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.audit_events WHERE entity_id=$1 AND correlation_id=$2)`, out.ID, trace).Scan(&sameTrace); err != nil || !sameTrace {
			t.Fatal("original request correlation lost", err)
		}
	})
	t.Run("deleting_actor_cannot_replay_an_unapplied_write", func(t *testing.T) {
		c := ownerMutation(f.hidden, "POST /api/v1/memories")
		in := createInput("Never applied after actor deletion")
		rejectOwnerReceipt(t, f.admins[0], true)
		if _, err := commands.CreateMemory(ctx, actorSnapshot(f, f.hidden), f.hidden, c, in); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		rejectOwnerReceipt(t, f.admins[0], false)
		id := ownerWorkflowID(t, f.admins[0], c)
		authority.mu.Lock()
		status := authority.statuses[f.hidden]
		status.State, status.Version = "DELETING", 2
		authority.statuses[f.hidden] = status
		authority.mu.Unlock()
		if err := commands.Execute(ctx, c.Actor, id); err != nil {
			t.Fatal(err)
		}
		var safe bool
		if err = f.admins[0].QueryRow(ctx, `SELECT state='FAILED' AND outcome->>'code'='authentication_required'
		    AND payload_encrypted IS NULL AND NOT EXISTS(SELECT 1 FROM app.memories WHERE title=$2)
		    FROM app.owner_commands WHERE id=$1`, id, in.Title).Scan(&safe); err != nil || !safe {
			t.Fatal("late write survived actor deletion", err)
		}
	})
	t.Run("transient_release_failure_does_not_leave_a_failed_worker_lease", func(t *testing.T) {
		c := ownerMutation(f.b, "POST /api/v1/memories")
		input := createInput("Retry only the exact owner lease release")
		rejectOwnerAck(t, f.admins[1], true)
		if _, err := commands.CreateMemory(ctx, actorSnapshot(f, f.b), f.b, c, input); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("missing injected acknowledgement failure", err)
		}
		id := ownerWorkflowID(t, f.admins[1], c)
		if _, err := f.admins[1].Exec(ctx, `CREATE SEQUENCE public.fixture_owner_release_attempts;
            GRANT USAGE ON SEQUENCE public.fixture_owner_release_attempts TO mp_memories_runtime;
            CREATE FUNCTION app.fixture_owner_release_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                IF OLD.lease_token IS NOT NULL AND NEW.lease_token IS NULL AND NEW.state='ACCEPTED'
                    AND nextval('public.fixture_owner_release_attempts')=1 THEN
                    RAISE EXCEPTION 'fixture transient release failure' USING ERRCODE='40001';
                END IF;
                RETURN NEW;
            END; $$;
            CREATE TRIGGER fixture_owner_release_failure BEFORE UPDATE ON app.owner_commands
                FOR EACH ROW EXECUTE FUNCTION app.fixture_owner_release_failure()`); err != nil {
			t.Fatal(err)
		}
		work, err := commands.Once(ctx)
		if !work || fault.Code(err) != "dependency_unavailable" {
			t.Fatal("worker did not exercise the failed acknowledgement", work, err)
		}
		var released bool
		var attempts int
		if err := f.admins[1].QueryRow(ctx, `SELECT state='ACCEPTED' AND lease_token IS NULL AND lease_until IS NULL,
            (SELECT last_value FROM public.fixture_owner_release_attempts) FROM app.owner_commands WHERE id=$1`, id).Scan(&released, &attempts); err != nil || !released || attempts != 2 {
			t.Fatal("transient failure retained the worker's 15-second lease", released, attempts, err)
		}
		if _, err := f.admins[1].Exec(ctx, `DROP TRIGGER fixture_owner_release_failure ON app.owner_commands;
            DROP FUNCTION app.fixture_owner_release_failure();DROP SEQUENCE public.fixture_owner_release_attempts`); err != nil {
			t.Fatal(err)
		}
		rejectOwnerAck(t, f.admins[1], false)
		if err := commands.Execute(ctx, f.b, id); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE owner_id=$1 AND title=$2`, f.b, input.Title).Scan(&count); err != nil || count != 1 {
			t.Fatal("lease cleanup repeated a business effect", count, err)
		}
	})
	t.Run("lost_lease_commit_acknowledgement_preserves_worker_fences", func(t *testing.T) {
		for _, scenario := range []string{"release-own-token", "replacement-worker", "already-completed"} {
			t.Run(scenario, func(t *testing.T) {
				c := ownerMutation(f.b, "POST /api/v1/memories")
				input := createInput("Committed lease acknowledgement is lost " + scenario)
				rejectOwnerAck(t, f.admins[1], true)
				if _, err := commands.CreateMemory(ctx, actorSnapshot(f, f.b), f.b, c, input); fault.Code(err) != "dependency_unavailable" {
					t.Fatal(err)
				}
				id := ownerWorkflowID(t, f.admins[1], c)
				rejectOwnerAck(t, f.admins[1], false)
				proxy := testkit.CutCommitACK(t, f.source.Nodes[1].RuntimeDSN, "UPDATE app.owner_commands c SET lease_token=")
				replacement := uuid.NewString()
				var concurrentErr error
				proxy.AfterCommit = func() {
					if scenario == "replacement-worker" {
						_, concurrentErr = f.admins[1].Exec(ctx, `UPDATE app.owner_commands SET lease_token=$2,lease_until=clock_timestamp()+interval '60 seconds' WHERE id=$1`, id, replacement)
					}
					if scenario == "already-completed" {
						concurrentErr = commands.Execute(ctx, f.b, id)
					}
				}
				source := f.source
				source.Nodes = append([]testkit.SQLShardNode(nil), f.source.Nodes...)
				source.Nodes[1].RuntimeDSN = proxy.DSN
				_, router := memoryReadRouter(t, source, 1)
				viaProxy, err := postgres.NewRoutedCommands(router, access.Service{Directory: authority, Relations: f.reads}, memoryReadKeys())
				if err != nil {
					t.Fatal(err)
				}
				proxy.Arm()
				_, err = viaProxy.Once(ctx)
				if fault.Code(err) != "dependency_unavailable" {
					t.Errorf("closed connection misclassified: %s", fault.Code(err))
				}
				select {
				case <-proxy.Dropped:
				default:
					t.Fatal("PostgreSQL did not confirm the selected COMMIT before connection loss")
				}
				if concurrentErr != nil {
					t.Fatal("replacement worker could not commit", concurrentErr)
				}
				var state string
				var token *string
				var count int
				if err := f.admins[1].QueryRow(ctx, `SELECT c.state,c.lease_token::text,
                    (SELECT count(*) FROM app.memories WHERE owner_id=$1 AND title=$3)
                    FROM app.owner_commands c WHERE c.actor_id=$1 AND c.id=$2`, f.b, id, input.Title).Scan(&state, &token, &count); err != nil || count != 1 {
					t.Fatal("unknown claim outcome replayed work", count, err)
				}
				switch scenario {
				case "release-own-token":
					if state != "ACCEPTED" || token != nil {
						t.Fatal("own unknown lease remained held", state, token != nil)
					}
				case "replacement-worker":
					if state != "ACCEPTED" || token == nil || *token != replacement {
						t.Fatal("stale worker cleared a replacement lease", state)
					}
				case "already-completed":
					if state != "SUCCEEDED" || token != nil {
						t.Fatal("cleanup changed a terminal command", state)
					}
				}
				if err := commands.Execute(ctx, f.b, id); err != nil {
					t.Fatal(err)
				}
			})
		}
	})

	t.Run("immutable_receipts_and_bindings", func(t *testing.T) {
		for _, statement := range []string{`UPDATE app.owner_commands SET target_id=actor_id WHERE target_id<>actor_id`, `DELETE FROM app.owner_commands`, `UPDATE app.owner_command_receipts SET outcome='{}'::jsonb`, `DELETE FROM app.owner_command_receipts`} {
			db := f.admins[0]
			if strings.Contains(statement, "receipts") {
				db = f.admins[1]
			}
			if _, err := db.Exec(ctx, statement); err == nil {
				t.Fatal("immutable command metadata changed")
			}
		}
	})
	// Leave durable B-owned work for the physical-failure phase of the fixture.
	rejectOwnerReceipt(t, f.admins[1], true)
	c := ownerMutation(f.b, "POST /api/v1/memories")
	if _, err := commands.CreateMemory(ctx, actorSnapshot(f, f.b), f.b, c, createInput("Recovered with unrelated A down")); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("could not stage B command", err)
	}
	rejectOwnerReceipt(t, f.admins[1], false)
	t.Log("Real two-primary commands preserved global key/target binding, owner attribution, PATCH semantics, atomic effect/receipt, stable failures and lost-ACK recovery")
}

type noCommandRelations struct{}

func (noCommandRelations) RelatedSubjects(context.Context, string, string, int) ([]string, error) {
	return nil, errors.New("unrelated relationship walk is forbidden for an owned command")
}

func TestMemoryCommandsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_commands")
	_, router := memoryReadRouter(t, fixture, 1)
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	directory := &commandDirectory{statuses: map[string]identity.AccountStatus{owner: {ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + owner[:8], DisplayName: "Healthy B", Avatar: "planet-sage"}}}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 22*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- commands.Run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	started := time.Now()
	for {
		var succeeded bool
		if err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.owner_commands c
                JOIN app.memories m ON m.id=(c.outcome->'result'->>'id')::uuid
                WHERE c.actor_id=$1 AND c.state='SUCCEEDED' AND c.payload_encrypted IS NULL
                    AND m.title='Recovered with unrelated A down'
                    AND EXISTS(SELECT 1 FROM app.audit_events a WHERE a.entity_id=m.id AND a.correlation_id=c.correlation_id))`, owner).Scan(&succeeded); err != nil {
			t.Fatal(err)
		}
		if succeeded {
			break
		}
		select {
		case err := <-done:
			t.Fatal("recovery worker stopped", err)
		default:
		}
		if ctx.Err() != nil {
			t.Fatal("healthy owner queue depended on A", ctx.Err())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("Durable B-owned command recovered in %s with A physically paused and unrelated relationship lookup forbidden", time.Since(started))
}
