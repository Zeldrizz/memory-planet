//go:build integration

package postgres_test

import (
	"encoding/json"
	"strings"

	"github.com/google/uuid"
	"testing"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

// A real edit atomically stores its privacy intent with the changed memory.
// A backup taken after a later edit must retain that later authorized state.
func TestRestorePreservesLaterStateWhenOriginalRestrictionIsInBackup(t *testing.T) {
	for _, mode := range []string{"covered", "missing", "hash-conflict", "bytes-conflict"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			db := testkit.OwnedDatabase(t, "memories")
			if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
				t.Fatal(err)
			}
			pool, err := database.Open(ctx, db.RuntimeDSN, "restore-coverage-test", 4)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			store := &postgres.Store{Pool: pool, Epoch: db.RecoveryEpoch}
			dir := directory{statuses: map[string]identity.AccountStatus{}}
			owner, editor := seed(t, store, dir), seed(t, store, dir)
			album := uuid.NewString()
			if _, err := pool.Exec(ctx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
			    VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, editor); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'A shared album')`, album, owner); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, album, editor); err != nil {
				t.Fatal(err)
			}
			var id, unaffected, operation string
			if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
				for _, title := range []string{"A later approved location", "An unrelated memory"} {
					result, err := repo.CreateMemory(ctx, command(owner, "POST /api/v1/memories"), memory.Input{
						Title: title, CollectionIDs: []string{album},
						Location: &memory.Location{Lon: 37, Lat: 55, Source: "MANUAL"},
					})
					if err != nil {
						return err
					}
					if id == "" {
						id = result.ID
					} else {
						unaffected = result.ID
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
				result, err := repo.PatchMemory(ctx, command(owner, "PATCH /api/v1/memories/"+id), id, 1, memory.Patch{Location: albumPatch(memory.Location{Lon: 38, Lat: 56, Source: "MANUAL"})}, keyring())
				operation = result.OperationID
				return err
			}); err != nil || operation == "" {
				t.Fatal("actual edit did not create its intent", err)
			}
			// The later live command explicitly approves a published record. This state
			// is part of the backup; replaying the old intent must not erase it.
			if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
				_, err := repo.TransitionMemory(ctx, command(owner, "POST /api/v1/memories/"+id+"/publish"), id, 2, "publish", keyring())
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if err := scoped(t, store, dir, editor, func(repo *postgres.Store) error {
				_, err := repo.Memory(ctx, editor, id)
				return err
			}); err != nil {
				t.Fatal("fixture editor must be able to read the initially shared record", err)
			}
			var originalAlbumVersion int64
			if err := pool.QueryRow(ctx, `SELECT version FROM app.collections WHERE id=$1`, album).Scan(&originalAlbumVersion); err != nil {
				t.Fatal(err)
			}
			var raw []byte
			if err := pool.QueryRow(ctx, "SELECT envelope FROM app.privacy_intents WHERE id=$1", operation).Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var envelope privacy.Envelope
			if err := json.Unmarshal(raw, &envelope); err != nil {
				t.Fatal(err)
			}
			intent, err := privacysink.Decrypt(keyring(), envelope)
			if err != nil {
				t.Fatal(err)
			}
			event := privacysink.Verified{Intent: intent, SchemaVersion: envelope.SchemaVersion, RawEnvelope: raw, Receipt: privacy.Receipt{ID: intent.ID, Reference: privacy.HexHash(raw)}}
			manifest := testkit.PrivacyManifest(t, event)
			pool.Close()
			conn, target := testkit.ClosedRestore(t, db, "memories")
			if mode != "covered" {
				err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
					var err error
					switch mode {
					case "missing":
						_, err = tx.Exec(ctx, "DELETE FROM app.privacy_intents WHERE id=$1", operation)
					case "hash-conflict":
						_, err = tx.Exec(ctx, "UPDATE app.privacy_intents SET envelope_hash=$2 WHERE id=$1", operation, strings.Repeat("f", 64))
					case "bytes-conflict":
						_, err = tx.Exec(ctx, "UPDATE app.privacy_intents SET envelope=$2 WHERE id=$1", operation, append(append([]byte{}, raw...), ' '))
					}
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
				t.Fatal(err)
			}
			err = recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction)
			conflict := strings.HasSuffix(mode, "conflict")
			if conflict {
				if err == nil {
					t.Fatal("conflicting local intent accepted")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			want := `state='PUBLISHED' AND version=3 AND lifecycle_generation=1
        AND ST_X(approved_location)=38 AND ST_Y(approved_location)=56`
			if mode == "missing" {
				want = `state='DRAFT' AND version=4 AND lifecycle_generation=2 AND approved_location IS NULL`
			}
			var valid bool
			if err := conn.QueryRow(ctx, "SELECT "+want+" FROM app.memories WHERE id=$1", id).Scan(&valid); err != nil || !valid {
				t.Fatal("restore lost coverage or erased newer state", mode, valid, err)
			}
			if conflict {
				var count int
				if err := conn.QueryRow(ctx, "SELECT count(*) FROM app.privacy_replays WHERE event_id=$1", operation).Scan(&count); err != nil || count != 0 {
					t.Fatal("conflicting event left a replay receipt", count, err)
				}
				return
			}
			if err := recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction); err != nil {
				t.Fatal("an already replayed restriction must be idempotent", err)
			}
			if _, err := conn.Exec(ctx, `SELECT set_config('app.readable_owners',jsonb_build_array($1::uuid,$2::uuid)::text,false)`, owner, editor); err != nil {
				t.Fatal(err)
			}
			var editorCanRead, otherVisible, albumMember bool
			var version int64
			err = conn.QueryRow(ctx, `SELECT app.can_view_memory($1,m),app.can_view_memory($1,other),
			    EXISTS(SELECT 1 FROM app.collection_members WHERE collection_id=c.id AND user_id=$1),c.version
			    FROM app.memories AS m,app.memories AS other,app.collections AS c
			    WHERE m.id=$2 AND other.id=$3 AND c.id=$4`, editor, id, unaffected, album).
				Scan(&editorCanRead, &otherVisible, &albumMember, &version)
			wantEditorAccess, wantVersion := mode == "covered", originalAlbumVersion
			if mode == "missing" {
				wantVersion++
			}
			if err != nil || editorCanRead != wantEditorAccess || !otherVisible || !albumMember || version != wantVersion {
				t.Fatal("replay did not preserve the intended album grants", mode, editorCanRead, otherVisible, albumMember, version, err)
			}
			if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
				t.Fatal(err)
			}
		})
	}
}
