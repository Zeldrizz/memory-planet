//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/postgres"
	"memoryplanet/archives/internal/workflow"
	"memoryplanet/archives/migrations"
	wire "memoryplanet/contracts/archives"
	auditwire "memoryplanet/contracts/audit"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

const archiveHealthyOwner = "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"

func archiveCatalog(t *testing.T, sql testkit.SQLShardFixture) (*shards.Catalog, string) {
	t.Helper()
	spec := shards.Spec{
		Format: 1, Service: "archives", MapVersion: 1, RecoveryEpoch: sql.Epoch,
		Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1},
		},
	}
	directory := t.TempDir()
	for i, node := range sql.Nodes {
		if err := os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(node.RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	raw, _ := json.Marshal(spec)
	path := filepath.Join(directory, "catalog.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	catalog, _, err := shards.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return catalog, path
}

func archiveRouter(t *testing.T, sql testkit.SQLShardFixture) (*shards.Catalog, *shards.Router) {
	t.Helper()
	catalog, path := archiveCatalog(t, sql)
	options := shards.DefaultOptions()
	options.MaxConnsPerShard = 1
	router, err := shards.Open(t.Context(), catalog, filepath.Dir(path), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return catalog, router
}

func archiveOwner(t *testing.T, catalog *shards.Catalog, shard string) identity.AccountStatus {
	t.Helper()
	for range 10000 {
		id := uuid.NewString()
		route, err := catalog.Owner(id)
		if err == nil && route.ShardID == shard {
			return archiveStatus(id)
		}
	}
	t.Fatal("could not select archive owner")
	return identity.AccountStatus{}
}

func archiveStatus(id string) identity.AccountStatus {
	return identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, Provisioned: true}
}

func TestRoutedArchiveRepository(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_archives")
	catalog, router := archiveRouter(t, sql)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := make([]*pgx.Conn, len(sql.Nodes))
	for i, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		admins[i] = db
	}
	a, b := archiveOwner(t, catalog, "shard-a"), archiveOwner(t, catalog, "shard-b")
	other := archiveOwner(t, catalog, "shard-b")
	recordA, _ := begin(t, r, a)
	recordB, command := begin(t, r, b)
	begin(t, r, other)
	for i, db := range admins {
		var here, foreign int
		owner, absent := a.ID, b.ID
		if i == 1 {
			owner, absent = b.ID, a.ID
		}
		if err := db.QueryRow(ctx, `SELECT count(*) FILTER(WHERE owner_id=$1),
            count(*) FILTER(WHERE owner_id=$2) FROM app.workflows`, owner, absent).
			Scan(&here, &foreign); err != nil || here != 1 || foreign != 0 {
			t.Fatal("workflow did not stay on its authoritative primary", here, foreign, err)
		}
	}
	for _, owner := range []string{a.ID, other.ID} {
		ref := workflow.Reference{OwnerID: owner, ID: recordB.ID}
		if value, err := r.Workflow(ctx, ref); fault.Code(err) != "resource_not_found" || value.ID != "" {
			t.Fatal("foreign private workflow escaped routing", value, err)
		}
		if lease, err := r.Claim(ctx, ref); err != nil || lease != nil {
			t.Fatal("foreign workflow claimed", lease, err)
		}
	}
	if repeated, err := r.BeginExport(ctx, command, b); err != nil || repeated.Workflow != recordB.Workflow {
		t.Fatal("replay changed routed workflow", repeated, err)
	}

	t.Run("export_keeps_snapshot_publication_history_and_audit_on_owner", func(t *testing.T) {
		snapshot(t, r, recordB, 1)
		job := claim(t, r, b.ID, recordB.ID)
		page := wire.SnapshotPage{Items: []wire.SnapshotItem{{Ordinal: 1, MemoryID: uuid.NewString(), Item: json.RawMessage(`{"title":"private"}`)}}}
		if err := r.PageSaved(ctx, job, page, 256); err != nil {
			t.Fatal(err)
		}
		job = claim(t, r, b.ID, recordB.ID)
		if err := r.Admitted(ctx, job, wire.Reservation{Workflow: job.Workflow, Bytes: job.ReservationBytes, State: "ACTIVE"}); err != nil {
			t.Fatal(err)
		}
		job = claim(t, r, b.ID, recordB.ID)
		if alive, err := r.Heartbeat(ctx, job); err != nil || !alive {
			t.Fatal(alive, err)
		}
		// Occupy this process's sole owner connection past ordinary admission.
		// A heartbeat must wait inside its SQL budget, without replaying export.
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- router.WithOwner(ctx, b.ID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
		select {
		case <-entered:
		case err := <-done:
			t.Fatal("could not establish heartbeat admission pressure", err)
		case <-time.After(2 * time.Second):
			t.Fatal("heartbeat holder did not start")
		}
		timer := time.AfterFunc(80*time.Millisecond, func() { close(release) })
		alive, heartbeatErr := r.Heartbeat(ctx, job)
		// The holder owns only SQL and releases on the timer or parent context.
		// Wait before leaving the test; no transaction escapes its lifetime.
		heldErr := <-done
		timer.Stop()
		if heartbeatErr != nil || !alive || heldErr != nil {
			t.Fatal("transient admission cancelled a valid archive lease", alive, heartbeatErr, heldErr)
		}
		t.Run("heartbeat_sql_failure_is_not_replayed_as_admission", func(t *testing.T) {
			if _, err := admins[1].Exec(ctx, `CREATE SEQUENCE app.archive_lease_attempts;
                CREATE FUNCTION app.reject_archive_lease_commit() RETURNS trigger
                LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$BEGIN
                  PERFORM nextval('app.archive_lease_attempts');
                  RAISE EXCEPTION 'fixture rollback' USING ERRCODE='40001';END;$$;
                CREATE CONSTRAINT TRIGGER archive_lease_commit AFTER UPDATE ON app.workflows
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_archive_lease_commit()`); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := admins[1].Exec(ctx, `DROP TRIGGER archive_lease_commit ON app.workflows;
                    DROP FUNCTION app.reject_archive_lease_commit();DROP SEQUENCE app.archive_lease_attempts`); err != nil {
					t.Error(err)
				}
			}()
			alive, err := r.Heartbeat(ctx, job)
			if fault.Code(err) != "dependency_unavailable" || alive {
				t.Fatal("failed heartbeat COMMIT looked successful", alive, err)
			}
			var attempts int
			if err := admins[1].QueryRow(ctx, `SELECT last_value FROM app.archive_lease_attempts`).Scan(&attempts); err != nil || attempts != 1 {
				t.Fatal("heartbeat SQL was replayed as unstarted admission", attempts, err)
			}
		})
		if snapshot, err := r.BuildSnapshot(ctx, job); err != nil || snapshot.Workflow != job.Workflow || snapshot.Count != 1 {
			t.Fatal(snapshot, err)
		}
		if page, err := r.ExportPage(ctx, job, 0); err != nil || len(page.Items) != 1 {
			t.Fatal(page, err)
		}
		output := wire.Output{ID: uuid.NewString(), Bytes: 128, SHA256: strings.Repeat("a", 64), Ready: true}
		if err := r.Published(ctx, job, output, map[string]int64{"archive_bytes": 128}, b); err != nil {
			t.Fatal(err)
		}
		job = claim(t, r, b.ID, recordB.ID)
		media := wire.CloseReceipt{Workflow: job.Workflow, Complete: true}
		memories := media
		memories.Closed = true
		if err := r.Retained(ctx, job, media, memories); err != nil {
			t.Fatal(err)
		}
		binding, content, err := r.Download(ctx, b, recordB.ID)
		if err != nil || binding != recordB.Workflow || content != output {
			t.Fatal(binding, content, err)
		}
		cutoff := time.Now().UTC()
		window := auditwire.Window{Cutoff: cutoff, CreatedAt: cutoff, ID: "ffffffff-ffff-ffff-ffff-ffffffffffff"}
		if audit, err := r.AuditWindow(ctx, b.ID, window); err != nil || len(audit.Items) != 2 {
			t.Fatal("routed archive audit missing", audit, err)
		}
		if audit, err := r.AuditWindow(ctx, other.ID, window); err != nil || len(audit.Items) != 0 {
			t.Fatal("foreign audit escaped", audit, err)
		}
	})

	t.Run("import_runs_validation_and_item_application_on_owner", func(t *testing.T) {
		item := format.Item{Key: uuid.NewString(), Title: "imported", Files: []format.File{}}
		id := validatedImport(t, r, b, []format.Item{item})
		hash := sha256.Sum256([]byte("apply:" + id))
		c := workflow.Command{OwnerID: b.ID, Key: uuid.NewString(), Hash: hash[:]}
		if err := r.ApplyImport(ctx, c, b, id); err != nil {
			t.Fatal(err)
		}
		job := claim(t, r, b.ID, id)
		if page, err := r.ImportApplyPage(ctx, job, 0); err != nil || len(page) != 1 || page[0].Key != item.Key {
			t.Fatal(page, err)
		}
		receipt := wire.ImportMemoryReceipt{Workflow: job.Workflow, Key: item.Key, MemoryID: uuid.NewString(), MemoryGeneration: 1}
		if err := r.ImportMemoryMapped(ctx, job, item.Key, receipt); err != nil {
			t.Fatal(err)
		}
		if err := r.ImportItemFinished(ctx, job, item.Key, "", 1); err != nil {
			t.Fatal(err)
		}
		if err := r.ImportApplyFinished(ctx, job); err != nil {
			t.Fatal(err)
		}
		job = claim(t, r, b.ID, id)
		if err := r.ImportRetained(ctx, job, wire.CloseReceipt{Workflow: job.Workflow, Complete: true}); err != nil {
			t.Fatal(err)
		}
		value, err := r.Workflow(ctx, workflow.Reference{OwnerID: b.ID, ID: id})
		if err != nil || value.State != "COMPLETED" || value.Phase != "IMPORT_IDLE" {
			t.Fatal(value, err)
		}
	})

	t.Run("failed_outer_commit_discards_provisional_record", func(t *testing.T) {
		if _, err := admins[1].Exec(ctx, `CREATE FUNCTION app.reject_archive_commit() RETURNS trigger
            LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture rollback' USING ERRCODE='40001';END;$$;
            CREATE CONSTRAINT TRIGGER archive_commit AFTER INSERT ON app.request_receipts
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_archive_commit()`); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := admins[1].Exec(ctx, `DROP TRIGGER archive_commit ON app.request_receipts;DROP FUNCTION app.reject_archive_commit()`); err != nil {
				t.Error(err)
			}
		}()
		owner := archiveOwner(t, catalog, "shard-b")
		hash := sha256.Sum256([]byte("rollback"))
		value, err := r.BeginExport(ctx, workflow.Command{OwnerID: owner.ID, Key: uuid.NewString(), Hash: hash[:]}, owner)
		if fault.Code(err) != "dependency_unavailable" || value.ID != "" || value.OwnerID != "" {
			t.Fatal("uncommitted archive record escaped", value, err)
		}
	})

	for _, read := range []bool{false, true} {
		name, statement := "command", "INSERT INTO app.workflows"
		if read {
			name, statement = "private-read", "FROM app.workflows WHERE owner_id="
		}
		t.Run("lost_commit_ack_"+name, func(t *testing.T) {
			proxy := testkit.CutCommitACK(t, sql.Nodes[0].RuntimeDSN, statement)
			changed := sql
			changed.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
			changed.Nodes[0].RuntimeDSN = proxy.DSN
			_, throughProxy := archiveRouter(t, changed)
			candidate, err := postgres.NewRoutedRepository(throughProxy)
			if err != nil {
				t.Fatal(err)
			}
			proxy.Arm()
			if read {
				value, err := candidate.Workflow(ctx, recordA.Reference())
				if fault.Code(err) != "dependency_unavailable" || value.ID != "" {
					t.Fatal("private read escaped failed COMMIT acknowledgement", value, err)
				}
			} else {
				owner := archiveOwner(t, catalog, "shard-a")
				hash := sha256.Sum256([]byte("lost reply"))
				c := workflow.Command{OwnerID: owner.ID, Key: uuid.NewString(), Hash: hash[:]}
				value, err := candidate.BeginExport(ctx, c, owner)
				if fault.Code(err) != "dependency_unavailable" || value.ID != "" {
					t.Fatal("command escaped failed COMMIT acknowledgement", value, err)
				}
				first, err := r.BeginExport(ctx, c, owner)
				second, repeatErr := r.BeginExport(ctx, c, owner)
				if err != nil || repeatErr != nil || first.ID == "" || second.Workflow != first.Workflow {
					t.Fatal("actual committed command was not safely replayed", err, repeatErr)
				}
			}
			select {
			case <-proxy.Dropped:
			default:
				t.Fatal("real PostgreSQL COMMIT acknowledgement was not cut")
			}
		})
	}
	t.Run("lost_lead_commit_does_not_grant_an_owner_lease", func(t *testing.T) {
		// These are this case's own fixture rows. Make A's known leads wait so
		// that losing B's scan COMMIT cannot be hidden by another successful lead.
		if _, err := admins[0].Exec(ctx, `UPDATE app.workflows SET available_at=now()+interval '5 minutes'`); err != nil {
			t.Fatal(err)
		}
		var before int
		if err := admins[1].QueryRow(ctx, `SELECT coalesce(sum(attempts),0) FROM app.workflows`).Scan(&before); err != nil {
			t.Fatal(err)
		}
		proxy := testkit.CutCommitACK(t, sql.Nodes[1].RuntimeDSN, "FROM runtime.current_buckets('archives'")
		changed := sql
		changed.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
		changed.Nodes[1].RuntimeDSN = proxy.DSN
		_, throughProxy := archiveRouter(t, changed)
		candidate, err := postgres.NewRoutedRepository(throughProxy)
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		lease, err := candidate.ClaimNext(ctx)
		if fault.Code(err) != "dependency_unavailable" || lease != nil {
			t.Fatal("unconfirmed technical lead produced a lease", lease, err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("real lead COMMIT acknowledgement was not cut")
		}
		var after int
		if err := admins[1].QueryRow(ctx, `SELECT coalesce(sum(attempts),0) FROM app.workflows`).Scan(&after); err != nil || after != before {
			t.Fatal("owner work began after an unconfirmed technical scan", before, after, err)
		}
	})
	if route, err := catalog.Owner(archiveHealthyOwner); err != nil || route.ShardID != "shard-b" {
		t.Fatal("healthy owner does not select B")
	}
	begin(t, r, archiveStatus(archiveHealthyOwner))
	t.Log("Owner-local import/export SQL, private audit, deferred COMMIT rollback and real TCP acknowledgement loss verified on two primaries; actual Archives API/worker assembly remains a separate proof")
}

func TestArchivesWithUnavailablePrimary(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_archives")
	catalog, router := archiveRouter(t, sql)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var ref workflow.Reference
	if err := db.QueryRow(ctx, `SELECT owner_id::text,id::text FROM app.workflows WHERE owner_id=$1`, archiveHealthyOwner).
		Scan(&ref.OwnerID, &ref.ID); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if value, err := r.Workflow(ctx, ref); err != nil || value.Reference() != ref {
		t.Fatal("healthy owner read depends on unrelated primary", value, err)
	}
	job, err := r.ClaimNext(ctx)
	if err != nil || job == nil {
		t.Fatal("healthy archive queue depends on unrelated primary", job, err)
	}
	if route, err := catalog.Owner(job.OwnerID); err != nil || route.ShardID != "shard-b" {
		t.Fatal("background candidate left the healthy primary", job)
	}
	if _, err := db.Exec(ctx, `UPDATE app.workflows SET expires_at=now()-interval '1 second'
        WHERE owner_id=$1 AND id=$2`, ref.OwnerID, ref.ID); err != nil {
		t.Fatal(err)
	}
	// An incomplete round remains an error even when it applied healthy B's
	// negative fence. Its failure must not stop the independent work queue.
	if err := r.Expire(ctx); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("partial expiry hid the unavailable primary", err)
	}
	value, err := r.Workflow(ctx, ref)
	if err != nil || !value.Closed || value.Phase != "CLEANUP" || value.Generation != 2 {
		t.Fatal("healthy workflow expiry did not commit", value, err)
	}
	cleanup := claim(t, r, ref.OwnerID, ref.ID)
	receipt := wire.CloseReceipt{Workflow: cleanup.Workflow, Closed: true, Complete: true}
	if err := r.Closed(ctx, cleanup, receipt, receipt); err != nil {
		t.Fatal(err)
	}
	route, _ := catalog.Owner(ref.OwnerID)
	if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Error(err)
		}
	}()
	if value, err := r.Workflow(ctx, ref); fault.Code(err) != "dependency_unavailable" || value.ID != "" {
		t.Fatal("fenced workflow result escaped", value, err)
	}
	t.Log("Healthy Archives B read, claimed, expired and cleaned workflows with A physically paused in", time.Since(started))
}
