//go:build integration

package postgres_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestRoutedMediaArchiveCapacity(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_capacity")
	catalog, router := mediaRouterWithLimit(t, sql, 4)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := []*pgx.Conn{}
	dsns := map[string]string{}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		admins = append(admins, admin)
		dsns[node.ID] = node.MigrationDSN
	}
	raw := func(index int) *postgres.Store { return &postgres.Store{Pool: admins[index], Epoch: sql.Epoch} }
	legacy := mediaStatus(mediaOwner(t, catalog, "shard-b"))
	for index := range admins {
		if err := raw(index).Provision(ctx, provisionMediaFixture(legacy, sql.Epoch), legacy); err != nil {
			t.Fatal(err)
		}
	}
	firstOwner := mediaStatus(mediaOwner(t, catalog, "shard-a"))
	if err := raw(0).Provision(ctx, provisionMediaFixture(firstOwner, sql.Epoch), firstOwner); err != nil {
		t.Fatal(err)
	}
	firstRequest := archiveRequest(raw(0), firstOwner, 64)
	if _, err := raw(0).ReserveArchive(ctx, firstRequest, firstOwner); err != nil {
		t.Fatal(err)
	}
	q := archiveRequest(raw(1), legacy, 128)
	if _, err := raw(1).ReserveArchive(ctx, q, legacy); err != nil {
		t.Fatal(err)
	}
	wrongCopy := q
	wrongCopy.Bytes = 256
	if _, err := raw(0).ReserveArchive(ctx, wrongCopy, legacy); err != nil {
		t.Fatal(err)
	}
	absent := mediaStatus(mediaOwner(t, catalog, "shard-b"))
	closed := archiveRequest(raw(1), absent, 128).Workflow
	closed.Generation++
	if receipt, err := raw(1).CloseArchive(ctx, closed, absent); err != nil || !receipt.Complete {
		t.Fatal(receipt, err)
	}
	for _, node := range sql.Nodes {
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.InitializeArchiveCapacity(ctx, catalog, dsns, 191); fault.Code(err) != "archive_capacity_exceeded" {
		t.Fatal("over-capacity backfill activated", err)
	}
	var ready bool
	if err := admins[0].QueryRow(ctx, `SELECT ready FROM runtime.control_placement WHERE singleton`).Scan(&ready); err != nil || ready {
		t.Fatal("failed backfill published READY", ready, err)
	}
	var partial int
	if err := admins[0].QueryRow(ctx, `SELECT (SELECT count(*) FROM app.archive_global_capacity)+
        (SELECT count(*) FROM app.archive_global_reservations)+
        (SELECT count(*) FROM app.archive_capacity_reconciliation)`).Scan(&partial); err != nil || partial != 0 {
		t.Fatal("failed second-shard backfill left partial global state", partial, err)
	}
	for range 2 {
		if err := postgres.InitializeArchiveCapacity(ctx, catalog, dsns, 512); err != nil {
			t.Fatal(err)
		}
	}
	used := func(want int64) {
		t.Helper()
		var actual, sum int64
		if err := admins[0].QueryRow(ctx, `SELECT reserved_bytes,(SELECT coalesce(sum(charged_bytes),0) FROM app.archive_global_reservations)
            FROM app.archive_global_capacity WHERE singleton`).Scan(&actual, &sum); err != nil || actual != want || sum != want {
			t.Fatal("global byte conservation", actual, sum, want, err)
		}
	}
	used(192)
	if err := postgres.InitializeArchiveCapacity(ctx, catalog, dsns, 513); err == nil {
		t.Fatal("bootstrap silently accepted another capacity")
	}
	used(192)
	account := func(shard string) identity.AccountStatus {
		t.Helper()
		status := mediaStatus(mediaOwner(t, catalog, shard))
		if err := r.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
		return status
	}
	request := func(status identity.AccountStatus, size int64) wire.ReservationRequest {
		return archiveRequest(&postgres.Store{Epoch: sql.Epoch}, status, size)
	}
	closeArchive := func(q wire.ReservationRequest, status identity.AccountStatus) {
		t.Helper()
		w := q.Workflow
		w.Generation++
		for range 2 {
			if receipt, err := r.CloseArchive(ctx, w, status); err != nil || !receipt.Closed || !receipt.Complete {
				t.Fatal(receipt, err)
			}
		}
	}
	closeArchive(firstRequest, firstOwner)
	used(128)
	t.Run("different_owner_primaries_share_one_concurrent_limit", func(t *testing.T) {
		statuses := []identity.AccountStatus{account("shard-a"), account("shard-b")}
		requests := []wire.ReservationRequest{request(statuses[0], 300), request(statuses[1], 300)}
		results := make(chan int, 2)
		failures := make(chan error, 2)
		var workers sync.WaitGroup
		for index := range requests {
			workers.Go(func() {
				out, err := r.ReserveArchive(ctx, requests[index], statuses[index])
				if err == nil {
					if out.Bytes != 300 {
						failures <- fault.New("state_conflict")
					}
					results <- index
				} else {
					failures <- err
				}
			})
		}
		workers.Wait()
		close(results)
		close(failures)
		successes := []int{}
		for index := range results {
			successes = append(successes, index)
		}
		if len(successes) != 1 {
			t.Fatal("separate primaries multiplied the limit", successes)
		}
		for err := range failures {
			if fault.Code(err) != "archive_capacity_exceeded" {
				t.Fatal("wrong capacity refusal", err)
			}
		}
		used(428)
		for _, index := range successes {
			closeArchive(requests[index], statuses[index])
		}
		used(128)
	})
	closeArchive(q, legacy)
	used(0)
	if receipt, err := r.CloseArchive(ctx, closed, absent); err != nil || !receipt.Complete {
		t.Fatal(receipt, err)
	}
	t.Run("failed_owner_commit_keeps_a_recoverable_global_charge", func(t *testing.T) {
		status := account("shard-b")
		q := request(status, 128)
		if _, err := admins[1].Exec(ctx, `CREATE FUNCTION app.reject_archive_owner_ack() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture owner commit rejected' USING ERRCODE='40001';END;$$;
            CREATE CONSTRAINT TRIGGER archive_owner_ack AFTER INSERT ON app.archive_workflows DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_archive_owner_ack()`); err != nil {
			t.Fatal(err)
		}
		out, err := r.ReserveArchive(ctx, q, status)
		if fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		used(128)
		var count int
		if err := admins[1].QueryRow(ctx, `SELECT count(*) FROM app.archive_admission_receipts WHERE id=$1`, q.ID).Scan(&count); err != nil || count != 0 {
			t.Fatal("partial owner receipt escaped", count, err)
		}
		if _, err := admins[1].Exec(ctx, `DROP TRIGGER archive_owner_ack ON app.archive_workflows;DROP FUNCTION app.reject_archive_owner_ack()`); err != nil {
			t.Fatal(err)
		}
		restarted, err := postgres.NewRoutedRepository(router)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if out, err := restarted.ReserveArchive(ctx, q, status); err != nil || out.ID != q.ID {
				t.Fatal(out, err)
			}
		}
		used(128)
		altered := q
		altered.Bytes++
		if out, err := r.ReserveArchive(ctx, altered, status); fault.Code(err) != "idempotency_conflict" || out.ID != "" {
			t.Fatal("changed request reused permit", out, err)
		}
		for _, field := range []string{"owner", "kind", "owner_generation"} {
			changed := q
			current := status
			switch field {
			case "owner":
				changed.OwnerID = mediaOwner(t, catalog, "shard-a")
				current = mediaStatus(changed.OwnerID)
			case "kind":
				changed.Kind = "IMPORT"
			case "owner_generation":
				changed.OwnerGeneration++
				current.Generation++
			}
			if out, err := r.ReserveArchive(ctx, changed, current); fault.Code(err) != "idempotency_conflict" || out.ID != "" {
				t.Fatal("changed binding reused permit", field, out, err)
			}
		}
		closeArchive(q, status)
		used(0)
	})
	t.Run("failed_control_commit_never_creates_owner_data", func(t *testing.T) {
		status := account("shard-b")
		q := request(status, 128)
		if _, err := admins[0].Exec(ctx, `CREATE FUNCTION app.reject_archive_control_ack() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture control commit rejected' USING ERRCODE='40001';END;$$;
            CREATE CONSTRAINT TRIGGER archive_control_ack AFTER INSERT ON app.archive_global_reservations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_archive_control_ack()`); err != nil {
			t.Fatal(err)
		}
		out, err := r.ReserveArchive(ctx, q, status)
		if fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		used(0)
		var count int
		if err := admins[1].QueryRow(ctx, `SELECT count(*) FROM app.archive_workflows WHERE id=$1`, q.ID).Scan(&count); err != nil || count != 0 {
			t.Fatal("owner written before global commit", count, err)
		}
		if _, err := admins[0].Exec(ctx, `DROP TRIGGER archive_control_ack ON app.archive_global_reservations;DROP FUNCTION app.reject_archive_control_ack()`); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("rejected_release_commit_retries_the_exact_closed_owner_proof", func(t *testing.T) {
		status := account("shard-b")
		q := request(status, 128)
		if _, err := r.ReserveArchive(ctx, q, status); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[0].Exec(ctx, `CREATE FUNCTION app.reject_archive_release() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW.state='RELEASED' THEN RAISE EXCEPTION 'fixture release rejected' USING ERRCODE='40001';END IF;RETURN NEW;END;$$;
            CREATE CONSTRAINT TRIGGER archive_release AFTER UPDATE ON app.archive_global_reservations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_archive_release()`); err != nil {
			t.Fatal(err)
		}
		w := q.Workflow
		w.Generation++
		if out, err := r.CloseArchive(ctx, w, status); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		used(128)
		var released bool
		if err := admins[1].QueryRow(ctx, `SELECT released FROM app.archive_workflows WHERE id=$1`, q.ID).Scan(&released); err != nil || !released {
			t.Fatal("owner closure lost", released, err)
		}
		if _, err := admins[0].Exec(ctx, `DROP TRIGGER archive_release ON app.archive_global_reservations;DROP FUNCTION app.reject_archive_release()`); err != nil {
			t.Fatal(err)
		}
		closeArchive(q, status)
		used(0)
	})
	t.Run("missing_account_closure_prevents_late_provisioning_resurrection", func(t *testing.T) {
		status := mediaStatus(mediaOwner(t, catalog, "shard-b"))
		q := request(status, 128)
		if out, err := r.ReserveArchive(ctx, q, status); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal(out, err)
		}
		used(128)
		closeArchive(q, status)
		used(0)
		if err := r.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
		if out, err := r.ReserveArchive(ctx, q, status); fault.Code(err) != "state_conflict" || out.ID != "" {
			t.Fatal("closed global permit revived", out, err)
		}
		if _, err := raw(1).ReserveArchive(ctx, q, status); fault.Code(err) != "state_conflict" {
			t.Fatal("owner fence bypassed", err)
		}
	})
	t.Run("discarded_success_replays_one_committed_reservation", func(t *testing.T) {
		status := account("shard-b")
		q := request(status, 128)
		if _, err := r.ReserveArchive(ctx, q, status); err != nil {
			t.Fatal(err)
		}
		// Deliberately discard the response and restart the adapter; this is
		// caller uncertainty after success, not a simulated network ACK loss.
		restarted, err := postgres.NewRoutedRepository(router)
		if err != nil {
			t.Fatal(err)
		}
		if out, err := restarted.ReserveArchive(ctx, q, status); err != nil || out.ID != q.ID {
			t.Fatal(out, err)
		}
		used(128)
		closeArchive(q, status)
		used(0)
	})
	t.Run("orphan_release_requires_canonical_closure_not_expiry", func(t *testing.T) {
		status := mediaStatus(mediaOwner(t, catalog, "shard-b"))
		q := request(status, 128)
		if _, err := r.ReserveArchive(ctx, q, status); fault.Code(err) != "resource_not_found" {
			t.Fatal(err)
		}
		proof := wire.Proof{Workflow: q.Workflow, ExpiresAt: time.Now().Add(-time.Hour)}
		authority := capacityAuthority(func(context.Context, string, string) (wire.Proof, error) { return proof, nil })
		service := archiveio.Service{Repository: r, Authority: authority, Identity: capacityIdentity{status}, Epoch: sql.Epoch}
		reconciler := archiveio.CapacityReconciler{Repository: r, Authority: authority, Closer: service, Epoch: sql.Epoch}
		if err := reconciler.Once(ctx); err != nil {
			t.Fatal(err)
		}
		used(128)
		proof.Closed = true
		proof.Generation++
		if err := reconciler.Once(ctx); err != nil {
			t.Fatal(err)
		}
		used(0)
		if next, err := r.ClaimArchiveCapacity(ctx); err != nil || next != nil {
			t.Fatal("released permit remained pending", next, err)
		}
		if err := r.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
		if out, err := r.ReserveArchive(ctx, q, status); fault.Code(err) != "state_conflict" || out.ID != "" {
			t.Fatal(out, err)
		}
	})
	t.Run("durable_cursor_wraps_and_expired_worker_cannot_advance", func(t *testing.T) {
		requests := []wire.ReservationRequest{}
		statuses := []identity.AccountStatus{}
		for range 10 {
			status := mediaStatus(mediaOwner(t, catalog, "shard-b"))
			q := request(status, 1)
			if _, err := r.ReserveArchive(ctx, q, status); fault.Code(err) != "resource_not_found" {
				t.Fatal(err)
			}
			requests = append(requests, q)
			statuses = append(statuses, status)
		}
		used(10)
		first, err := r.ClaimArchiveCapacity(ctx)
		if err != nil || first == nil || len(first.Workflows) != 8 {
			t.Fatal(first, err)
		}
		if duplicate, err := r.ClaimArchiveCapacity(ctx); err != nil || duplicate != nil {
			t.Fatal("live lease duplicated", duplicate, err)
		}
		if _, err := admins[0].Exec(ctx, `UPDATE app.archive_capacity_reconciliation SET lease_until=now()-interval '1 second'`); err != nil {
			t.Fatal(err)
		}
		if err := r.AdvanceArchiveCapacity(ctx, first.Token); fault.Code(err) != "state_conflict" {
			t.Fatal("expired lease advanced", err)
		}
		second, err := r.ClaimArchiveCapacity(ctx)
		if err != nil || second == nil || second.Token == first.Token || !slices.Equal(second.Workflows, first.Workflows) {
			t.Fatal("interrupted page not recovered", first, second, err)
		}
		if err := r.AdvanceArchiveCapacity(ctx, first.Token); fault.Code(err) != "state_conflict" {
			t.Fatal("stale token advanced", err)
		}
		if err := r.AdvanceArchiveCapacity(ctx, second.Token); err != nil {
			t.Fatal(err)
		}
		tail, err := r.ClaimArchiveCapacity(ctx)
		if err != nil || tail == nil || len(tail.Workflows) != 2 {
			t.Fatal("tail starved", tail, err)
		}
		if tail.Workflows[0].ID <= second.Workflows[7].ID {
			t.Fatal("cursor went backwards before tail")
		}
		if err := r.AdvanceArchiveCapacity(ctx, tail.Token); err != nil {
			t.Fatal(err)
		}
		wrapped, err := r.ClaimArchiveCapacity(ctx)
		if err != nil || wrapped == nil || !slices.Equal(wrapped.Workflows, first.Workflows) {
			t.Fatal("cursor did not wrap", wrapped, err)
		}
		used(10)
		for index, q := range requests {
			closeArchive(q, statuses[index])
		}
		if err := r.AdvanceArchiveCapacity(ctx, wrapped.Token); err != nil {
			t.Fatal(err)
		}
		used(0)
	})
	t.Run("committed_stage_acknowledgements_are_resolved_by_the_original_binding", func(t *testing.T) {
		for _, stage := range []string{"control-permit", "owner-admission", "owner-close", "global-release"} {
			t.Run(stage, func(t *testing.T) {
				status := account("shard-b")
				q := request(status, 128)
				closing := stage == "owner-close" || stage == "global-release"
				if closing {
					if _, err := r.ReserveArchive(ctx, q, status); err != nil {
						t.Fatal(err)
					}
				}
				node, statement := 0, "INSERT INTO app.archive_global_reservations"
				switch stage {
				case "owner-admission":
					node, statement = 1, "INSERT INTO app.archive_workflows"
				case "owner-close":
					node, statement = 1, "UPDATE app.archive_workflows SET state="
				case "global-release":
					statement = "UPDATE app.archive_global_reservations SET state="
				}
				proxy := testkit.CutCommitACK(t, sql.Nodes[node].RuntimeDSN, statement)
				source := sql
				source.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
				source.Nodes[node].RuntimeDSN = proxy.DSN
				_, throughProxy := mediaRouter(t, source)
				candidate, err := postgres.NewRoutedRepository(throughProxy)
				if err != nil {
					t.Fatal(err)
				}
				proxy.Arm()
				w := q.Workflow
				w.Generation++
				if closing {
					out, err := candidate.CloseArchive(ctx, w, status)
					if err == nil || out.ID != "" {
						t.Fatal("uncertain closure returned a receipt", out, err)
					}
					if fault.Code(err) != "dependency_unavailable" {
						t.Errorf("closed connection misclassified: %s", fault.Code(err))
					}
				} else {
					out, err := candidate.ReserveArchive(ctx, q, status)
					if err == nil || out.ID != "" {
						t.Fatal("uncertain admission returned a receipt", out, err)
					}
					if fault.Code(err) != "dependency_unavailable" {
						t.Errorf("closed connection misclassified: %s", fault.Code(err))
					}
				}
				select {
				case <-proxy.Dropped:
				default:
					t.Fatal("selected backend COMMIT was not confirmed before response loss")
				}
				if stage == "global-release" {
					used(0)
				} else {
					used(128)
				}
				var workflows, receipts int
				if err := admins[1].QueryRow(ctx, `SELECT (SELECT count(*) FROM app.archive_workflows WHERE id=$1),
                    (SELECT count(*) FROM app.archive_admission_receipts WHERE id=$1)`, q.ID).Scan(&workflows, &receipts); err != nil {
					t.Fatal(err)
				}
				expected := 1
				if stage == "control-permit" {
					expected = 0
				}
				if workflows != expected || receipts != expected {
					t.Fatal("wrong committed owner stage", workflows, receipts, expected)
				}
				// Fresh pools and adapter: recovery uses only durable data.
				_, freshRouter := mediaRouter(t, sql)
				restarted, err := postgres.NewRoutedRepository(freshRouter)
				if err != nil {
					t.Fatal(err)
				}
				if !closing {
					for range 2 {
						if out, err := restarted.ReserveArchive(ctx, q, status); err != nil || out.ID != q.ID || out.Bytes != 128 {
							t.Fatal(out, err)
						}
					}
					used(128)
				}
				for range 2 {
					if out, err := restarted.CloseArchive(ctx, w, status); err != nil || !out.Closed || !out.Complete {
						t.Fatal(out, err)
					}
				}
				used(0)
				if out, err := restarted.ReserveArchive(ctx, q, status); fault.Code(err) != "state_conflict" || out.ID != "" {
					t.Fatal("closed binding revived after a network fault", out, err)
				}
			})
		}
	})
	t.Run("runtime_cannot_reset_capacity_or_rebind_permits", func(t *testing.T) {
		runtime, err := pgx.Connect(ctx, sql.Nodes[0].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer runtime.Close(context.Background())
		for _, statement := range []string{`UPDATE app.archive_global_capacity SET reserved_bytes=0`, `DELETE FROM app.archive_global_reservations`, `UPDATE app.archive_global_reservations SET owner_id=gen_random_uuid()`} {
			if _, err := runtime.Exec(ctx, statement); err == nil {
				t.Fatal("runtime could alter ledger", statement)
			}
		}
	})
	if _, err := admins[0].Exec(ctx, `UPDATE app.archive_global_capacity SET limit_bytes=$1 WHERE singleton`, int64(256<<30)); err != nil {
		t.Fatal(err)
	}
	healthy := account("shard-b")
	retained := request(healthy, 128)
	if _, err := r.ReserveArchive(ctx, retained, healthy); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `CREATE TABLE public.archive_capacity_fixture(owner_id uuid NOT NULL,workflow_id uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `INSERT INTO public.archive_capacity_fixture VALUES($1,$2)`, healthy.ID, retained.ID); err != nil {
		t.Fatal(err)
	}
	t.Log("One global limit survived cross-primary concurrency, legacy backfill/copy exclusion, control and owner COMMIT failures, release retry and close-before-provisioning")
}

func TestArchiveCapacityWithUnavailableControl(t *testing.T) {
	sql := testkit.SQLShards(t, "mp_media_capacity")
	_, router := mediaRouter(t, sql)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(t.Context(), sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var owner, id string
	if err := admin.QueryRow(t.Context(), `SELECT owner_id::text,workflow_id::text FROM public.archive_capacity_fixture`).Scan(&owner, &id); err != nil {
		t.Fatal(err)
	}
	status := mediaStatus(owner)
	ctx, cancel := context.WithTimeout(t.Context(), 700*time.Millisecond)
	defer cancel()
	q := archiveRequest(&postgres.Store{Epoch: sql.Epoch}, status, 128)
	if out, err := r.ReserveArchive(ctx, q, status); err == nil || out.ID != "" {
		t.Fatal("control failure fell back", out, err)
	}
	var count int
	if err := admin.QueryRow(t.Context(), `SELECT count(*) FROM app.archive_workflows WHERE id=$1`, q.ID).Scan(&count); err != nil || count != 0 {
		t.Fatal("local-only reserve bypassed control", count, err)
	}
	if _, err := r.UsageSnapshot(t.Context(), status); err != nil {
		t.Fatal("control failure gated existing owner data", err)
	}
}

type capacityAuthority func(context.Context, string, string) (wire.Proof, error)

func (f capacityAuthority) Proof(ctx context.Context, id, owner string) (wire.Proof, error) {
	return f(ctx, id, owner)
}

type capacityIdentity struct{ status identity.AccountStatus }

func (f capacityIdentity) Status(context.Context, string) (identity.AccountStatus, error) {
	return f.status, nil
}
