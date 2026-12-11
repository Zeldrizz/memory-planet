//go:build integration

package postgres_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

// These are queue descriptors. Aggregate processing is tested separately by
// upload/economy/action services; the queue must preserve their opaque payload.
func enqueueOwnedJob(t *testing.T, db *pgx.Conn, owner string, max int) string {
	t.Helper()
	id := uuid.NewString()
	if _, err := db.Exec(t.Context(), `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts,sensitive_payload_encrypted,sensitive_payload_key_id)
  VALUES($1,$2,'UPLOAD_SAGA','upload_saga',$3,$1::uuid::text,$4,decode('aabbcc','hex'),'fixture')`, id, owner, uuid.NewString(), max); err != nil {
		t.Fatal(err)
	}
	return id
}

func requireOwnedJob(t *testing.T, repository *postgres.RoutedJobs, kinds ...string) jobs.Job {
	t.Helper()
	for range 3 {
		job, err := repository.Claim(t.Context(), kinds, "memories-worker")
		if err != nil {
			t.Fatal(err)
		}
		if job != nil {
			return *job
		}
	}
	t.Fatal("ready owner job was not claimed")
	return jobs.Job{}
}

func TestRoutedJobs(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_jobs")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	repository, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	t.Run("retry_restart_stale_leases_and_sensitive_completion", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[0], f.actor, 5)
		first := requireOwnedJob(t, repository, "UPLOAD_SAGA")
		if first.ID != id || first.OwnerID != f.actor || first.Attempt != 1 || string(first.SensitivePayload) != string([]byte{0xaa, 0xbb, 0xcc}) {
			t.Fatal(first)
		}
		if alive, err := repository.Heartbeat(ctx, first); err != nil || !alive {
			t.Fatal(alive, err)
		}
		if err := repository.Fail(ctx, first, "dependency_unavailable", false, 0); err != nil {
			t.Fatal(err)
		}
		restarted, err := postgres.NewRoutedJobs(router)
		if err != nil {
			t.Fatal(err)
		}
		second := requireOwnedJob(t, restarted, "UPLOAD_SAGA")
		if second.ID != id || second.Attempt != 2 || second.LeaseToken == first.LeaseToken {
			t.Fatal("retry lost immutable job identity or lease fencing", second)
		}
		if alive, err := repository.Heartbeat(ctx, first); err != nil || alive {
			t.Fatal("old worker renewed replacement lease", alive, err)
		}
		if err = repository.Finish(ctx, first, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		var state, token string
		if err = f.admins[0].QueryRow(ctx, `SELECT state,lease_token::text FROM app.jobs WHERE id=$1`, id).Scan(&state, &token); err != nil || state != "RUNNING" || token != second.LeaseToken {
			t.Fatal("old completion changed replacement", state, token, err)
		}
		if err = restarted.Finish(ctx, second, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		var scrubbed bool
		if err = f.admins[0].QueryRow(ctx, `SELECT state='SUCCEEDED' AND sensitive_payload_encrypted IS NULL AND sensitive_payload_key_id IS NULL FROM app.jobs WHERE id=$1`, id).Scan(&scrubbed); err != nil || !scrubbed {
			t.Fatal(scrubbed, err)
		}
		var attempts []string
		if err = f.admins[0].QueryRow(ctx, `SELECT array_agg(outcome ORDER BY attempt_no) FROM app.job_attempts WHERE job_id=$1`, id).Scan(&attempts); err != nil || strings.Join(attempts, ",") != "FAILED,SUCCEEDED" {
			t.Fatal(attempts, err)
		}
	})

	t.Run("co_located_owner_and_aggregate_substitution_cannot_acknowledge", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[0], f.actor, 5)
		current := requireOwnedJob(t, repository, "UPLOAD_SAGA")
		wrong := current
		wrong.OwnerID = f.a
		if err := repository.Finish(ctx, wrong, "SUCCEEDED"); fault.Code(err) != "resource_not_found" {
			t.Fatal("co-located owner finished another job", err)
		}
		for _, change := range []func(*jobs.Job){
			func(j *jobs.Job) { j.AggregateID = uuid.NewString() },
			func(j *jobs.Job) { j.Generation++ },
			func(j *jobs.Job) { j.Kind = "ATTACHMENT_ACTION"; j.AggregateType = "attachment_action" },
		} {
			altered := current
			change(&altered)
			if err := repository.Fail(ctx, altered, "dependency_unavailable", true, 0); fault.Code(err) != "state_conflict" {
				t.Fatal("changed work descriptor acknowledged", err)
			}
		}
		if err := repository.Finish(ctx, current, "RUNNING"); fault.Code(err) != "invalid_request" {
			t.Fatal(err)
		}
		if current.ID != id {
			t.Fatal(current)
		}
		if err := repository.Finish(ctx, current, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("exhaustion_settles_the_attempt_log_without_reclaiming", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[0], f.actor, 1)
		current := requireOwnedJob(t, repository, "UPLOAD_SAGA")
		if current.ID != id {
			t.Fatal(current)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		if job, err := repository.Claim(ctx, []string{"UPLOAD_SAGA"}, "memories-worker"); err != nil || job != nil {
			t.Fatal(job, err)
		}
		var settled bool
		if err := f.admins[0].QueryRow(ctx, `SELECT j.state='FAILED' AND j.attempt_count=1 AND a.outcome='FAILED' AND a.error_code='lease_expired' AND a.finished_at IS NOT NULL
   FROM app.jobs j JOIN app.job_attempts a ON a.job_id=j.id WHERE j.id=$1`, id).Scan(&settled); err != nil || !settled {
			t.Fatal(settled, err)
		}
	})

	t.Run("corrupt_work_rolls_back_claim_and_invalid_selectors_are_rejected", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[1], f.b, 5)
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.jobs SET aggregate_type='unrelated' WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		if job, err := repository.Claim(ctx, []string{"UPLOAD_SAGA"}, "memories-worker"); fault.Code(err) != "dependency_unavailable" || job != nil {
			t.Fatal(job, err)
		}
		var rolledBack bool
		if err := f.admins[1].QueryRow(ctx, `SELECT state='PENDING' AND attempt_count=0 AND lease_token IS NULL FROM app.jobs WHERE id=$1`, id).Scan(&rolledBack); err != nil || !rolledBack {
			t.Fatal(rolledBack, err)
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.jobs SET aggregate_type='upload_saga' WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		job := requireOwnedJob(t, repository, "UPLOAD_SAGA")
		if err := repository.Finish(ctx, job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		for _, kinds := range [][]string{nil, {"UNKNOWN"}} {
			if job, err := repository.Claim(ctx, kinds, "memories-worker"); fault.Code(err) != "invalid_request" || job != nil {
				t.Fatal(job, err)
			}
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if job, err := repository.Claim(cancelled, []string{"UPLOAD_SAGA"}, "memories-worker"); fault.Code(err) != "dependency_unavailable" || job != nil {
			t.Fatal(job, err)
		}
	})

	t.Run("attempt_log_failure_rolls_back_lease_and_claim_output", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[1], f.b, 5)
		if _, err := f.admins[1].Exec(ctx, `CREATE FUNCTION app.fixture_attempt_failure() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture attempt log failed' USING ERRCODE='40001';END;$$;
   CREATE TRIGGER fixture_attempt_failure BEFORE INSERT ON app.job_attempts FOR EACH ROW EXECUTE FUNCTION app.fixture_attempt_failure()`); err != nil {
			t.Fatal(err)
		}
		job, err := repository.Claim(ctx, []string{"UPLOAD_SAGA"}, "memories-worker")
		if _, dropErr := f.admins[1].Exec(ctx, `DROP TRIGGER fixture_attempt_failure ON app.job_attempts;DROP FUNCTION app.fixture_attempt_failure()`); dropErr != nil {
			t.Fatal(dropErr)
		}
		if fault.Code(err) != "dependency_unavailable" || job != nil {
			t.Fatal("uncommitted job escaped", job, err)
		}
		var empty bool
		if err = f.admins[1].QueryRow(ctx, `SELECT state='PENDING' AND attempt_count=0 AND lease_token IS NULL FROM app.jobs WHERE id=$1`, id).Scan(&empty); err != nil || !empty {
			t.Fatal("failed claim retained lease", empty, err)
		}
		ready := requireOwnedJob(t, repository, "UPLOAD_SAGA")
		if err = repository.Finish(ctx, ready, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("independent_workers_cannot_claim_one_job_twice", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[1], f.b, 5)
		_, otherRouter := memoryReadRouterWithLimit(t, f.source, 1, 1)
		other, err := postgres.NewRoutedJobs(otherRouter)
		if err != nil {
			t.Fatal(err)
		}
		type result struct {
			job *jobs.Job
			err error
		}
		results := make(chan result, 2)
		for _, worker := range []*postgres.RoutedJobs{repository, other} {
			go func() {
				job, err := worker.Claim(ctx, []string{"UPLOAD_SAGA"}, "memories-worker")
				results <- result{job, err}
			}()
		}
		claimed := []jobs.Job{}
		for range 2 {
			r := <-results
			if r.err != nil {
				t.Fatal(r.err)
			}
			if r.job != nil {
				claimed = append(claimed, *r.job)
			}
		}
		if len(claimed) != 1 || claimed[0].ID != id || claimed[0].Attempt != 1 {
			t.Fatal("duplicate active lease", claimed)
		}
		if err = repository.Finish(ctx, claimed[0], "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("journal_payload_hash_owner_and_idempotent_ack_are_fenced", func(t *testing.T) {
		directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
		commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		id := f.records[f.b][0]
		if _, err = commands.TransitionMemory(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "DELETE /api/v1/memories/"+id), id, 1, "trash"); err != nil {
			t.Fatal(err)
		}
		job := requireOwnedJob(t, repository, "PRIVACY_JOURNAL")
		raw, err := repository.JournalEnvelope(ctx, job)
		if err != nil || len(raw) == 0 {
			t.Fatal(err)
		}
		wrong := job
		wrong.OwnerID = f.a
		if out, err := repository.JournalEnvelope(ctx, wrong); fault.Code(err) != "resource_not_found" || len(out) != 0 {
			t.Fatal("foreign privacy envelope escaped", err)
		}

		if _, err = f.admins[1].Exec(ctx, `UPDATE app.privacy_intents SET owner_id=$2 WHERE id=$1`, job.AggregateID, f.a); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.JournalEnvelope(ctx, job); fault.Code(err) != "resource_not_found" || len(out) != 0 {
			t.Fatal("corrupt co-located intent owner leaked payload", err)
		}
		if err = repository.AcknowledgePrivacy(ctx, job, wire.Receipt{ID: job.AggregateID, Reference: wire.HexHash(raw)}); fault.Code(err) != "state_conflict" {
			t.Fatal("foreign intent owner acknowledged", err)
		}
		if _, err = f.admins[1].Exec(ctx, `UPDATE app.privacy_intents SET owner_id=$2,envelope_hash=$3 WHERE id=$1`, job.AggregateID, f.b, strings.Repeat("b", 64)); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.JournalEnvelope(ctx, job); fault.Code(err) != "dependency_unavailable" || len(out) != 0 {
			t.Fatal("corrupt envelope bytes escaped", err)
		}
		if _, err = f.admins[1].Exec(ctx, `UPDATE app.privacy_intents SET envelope_hash=$2 WHERE id=$1`, job.AggregateID, wire.HexHash(raw)); err != nil {
			t.Fatal(err)
		}
		for _, actor := range []string{f.b, f.a} {
			if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.idempotency_records(actor_id,route_scope,key_hash,request_hash,state,result_status,safe_result)
    VALUES($1,'queue-fixture',$2,$2,'PENDING',202,jsonb_build_object('operation_id',($3::uuid)::text))`, actor, security.Hash("fixture"), job.AggregateID); err != nil {
				t.Fatal(err)
			}
		}
		if err = repository.AcknowledgePrivacy(ctx, job, wire.Receipt{ID: job.AggregateID, Reference: strings.Repeat("a", 64)}); fault.Code(err) != "state_conflict" {
			t.Fatal(err)
		}
		receipt := wire.Receipt{ID: job.AggregateID, Reference: wire.HexHash(raw)}
		for range 2 {
			if err = repository.AcknowledgePrivacy(ctx, job, receipt); err != nil {
				t.Fatal(err)
			}
		}
		var state string
		if err = f.admins[1].QueryRow(ctx, `SELECT state FROM app.idempotency_records WHERE actor_id=$1 AND route_scope='queue-fixture'`, f.a).Scan(&state); err != nil || state != "PENDING" {
			t.Fatal("owner ACK changed a foreign actor's receipt", state, err)
		}
		if err = f.admins[1].QueryRow(ctx, `SELECT state FROM app.idempotency_records WHERE actor_id=$1 AND route_scope='queue-fixture'`, f.b).Scan(&state); err != nil || state != "SUCCEEDED" {
			t.Fatal(state, err)
		}
		if err = repository.Finish(ctx, job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.JournalEnvelope(ctx, job); fault.Code(err) != "resource_not_found" || len(out) != 0 {
			t.Fatal("completed lease still read payload", err)
		}
	})

	t.Run("actual_runner_releases_sql_before_mtls_handler_work", func(t *testing.T) {
		id := enqueueOwnedJob(t, f.admins[1], f.b, 5)
		observer := routedObserverPools(t, f.source.Nodes)
		target := httptest.NewUnstartedServer(identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for _, pool := range observer {
				var held int
				if err := pool.QueryRow(r.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename='mp_memories_runtime' AND xact_start IS NOT NULL`).Scan(&held); err != nil || held != 0 {
					http.Error(w, "job SQL root held across RPC", 500)
					return
				}
			}
			if r.Method != "PUT" || r.URL.Path != "/internal/v1/work-check/"+id {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}), "memories"))
		var err error
		target.TLS, err = identitytls.Server(indexTLSFiles("media"))
		if err != nil {
			t.Fatal(err)
		}
		target.StartTLS()
		t.Cleanup(target.Close)
		tls, err := identitytls.Client(indexTLSFiles("memories"), "media")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(tls)
		t.Cleanup(client.CloseIdleConnections)
		rpc := servicehttp.RPC{HTTP: client, Endpoint: target.URL}
		run, cancel := context.WithCancel(ctx)
		runner := jobs.Runner{Repo: repository, Concurrency: 1, Role: "memories-uploads", PollInterval: 10 * time.Millisecond, ErrorInterval: 20 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Handlers: map[string]jobs.Handler{"UPLOAD_SAGA": func(ctx context.Context, job jobs.Job) error {
			if job.ID != id || job.OwnerID != f.b {
				return fault.New("state_conflict")
			}
			return rpc.Call(ctx, "PUT", "/internal/v1/work-check/"+job.ID, "", nil, nil)
		}}}
		done := make(chan error, 1)
		go func() { done <- runner.Run(run) }()
		stopped := false
		t.Cleanup(func() {
			cancel()
			if stopped {
				return
			}
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Error("runner did not stop")
			}
		})
		deadline := time.Now().Add(5 * time.Second)
		for {
			var state string
			if err = f.admins[1].QueryRow(ctx, `SELECT state FROM app.jobs WHERE id=$1`, id).Scan(&state); err != nil {
				t.Fatal(err)
			}
			if state == "SUCCEEDED" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("runner did not complete mTLS work", state)
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		select {
		case err = <-done:
			stopped = true
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("runner did not finish")
		}
	})

	t.Run("historical_owner_backfill_is_atomic_and_refuses_orphaned_active_work", func(t *testing.T) {
		db := f.admins[1]
		var intent string
		if err := db.QueryRow(ctx, `SELECT id::text FROM app.privacy_intents WHERE owner_id=$1 LIMIT 1`, f.b).Scan(&intent); err != nil {
			t.Fatal(err)
		}
		// Recreate the exact pre-extension schema in this disposable database.
		if _, err := db.Exec(ctx, `ALTER TABLE app.jobs DROP COLUMN owner_bucket;ALTER TABLE app.jobs DROP CONSTRAINT active_background_job_owner;
   DELETE FROM runtime.schema_migrations WHERE name='900009_owned_background_queues.sql'`); err != nil {
			t.Fatal(err)
		}
		legacy, orphan := uuid.NewString(), uuid.NewString()
		if _, err := db.Exec(ctx, `INSERT INTO app.jobs(id,kind,aggregate_type,aggregate_id,dedupe_key) VALUES($1,'PRIVACY_JOURNAL','privacy_intent',$2,($1::uuid)::text),($3,'UPLOAD_SAGA','upload_saga',$4,($3::uuid)::text)`, legacy, intent, orphan, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
		if err := migrations.Apply(ctx, f.source.Nodes[1].MigrationDSN); err == nil {
			t.Fatal("orphaned accepted work was silently abandoned")
		}
		var stillNull bool
		if err := db.QueryRow(ctx, `SELECT owner_id IS NULL FROM app.jobs WHERE id=$1`, legacy).Scan(&stillNull); err != nil || !stillNull {
			t.Fatal("failed migration partially backfilled owners", stillNull, err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.jobs SET state='FAILED' WHERE id=$1`, orphan); err != nil {
			t.Fatal(err)
		}
		if err := migrations.Apply(ctx, f.source.Nodes[1].MigrationDSN); err != nil {
			t.Fatal(err)
		}
		var bound bool
		if err := db.QueryRow(ctx, `SELECT owner_id=$2 AND owner_bucket=runtime.owner_bucket($2) FROM app.jobs WHERE id=$1`, legacy, f.b).Scan(&bound); err != nil || !bound {
			t.Fatal(bound, err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.jobs SET state='CANCELLED' WHERE id=$1`, legacy); err != nil {
			t.Fatal(err)
		}
	})
	// Leave a fresh B job for the phase with the unrelated physical primary paused.
	enqueueOwnedJob(t, f.admins[1], f.b, 5)
	t.Run("acknowledgement_survives_known_admission_without_repeating_the_handler", func(t *testing.T) { testOwnedJobAcknowledgementPressure(t, f, repository, router) })

}

func TestJobsWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_jobs")
	_, router := memoryReadRouterWithLimit(t, f, 1, 1)
	repository, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	job := requireOwnedJob(t, repository, "UPLOAD_SAGA")
	if job.OwnerID != "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93" {
		t.Fatal(job)
	}
	if alive, err := repository.Heartbeat(t.Context(), job); err != nil || !alive {
		t.Fatal(alive, err)
	}
	if err = repository.Finish(t.Context(), job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	t.Logf("Healthy B claimed, renewed and finished work with A physically paused in %s", time.Since(started))
}
