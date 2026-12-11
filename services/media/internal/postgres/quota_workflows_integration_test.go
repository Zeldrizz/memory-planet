//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/quota"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type quotaWorkflowIdentity struct {
	fixture     *quotaPolicyFixture
	states      map[string]identity.AccountStatus
	calls       int
	unavailable bool
}

func (a *quotaWorkflowIdentity) Status(ctx context.Context, id string) (identity.AccountStatus, error) {
	a.calls++
	if a.unavailable {
		return identity.AccountStatus{}, fault.New("dependency_unavailable")
	}
	for _, db := range a.fixture.admins {
		var held bool
		if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename='mp_media_runtime' AND datname=current_database() AND xact_start IS NOT NULL)`).Scan(&held); err != nil {
			return identity.AccountStatus{}, err
		}
		if held {
			return identity.AccountStatus{}, errors.New("quota workflow held SQL during Identity call")
		}
	}
	status, ok := a.states[id]
	if !ok {
		return identity.AccountStatus{}, fault.New("resource_not_found")
	}
	return status, nil
}
func overrideCommand(actor, target string, version, limit int64, inherit bool) wire.Admission {
	in := policyCommand(version, limit, false)
	in.Command.Action, in.Command.ActorID, in.Command.TargetID = "quota.override", actor, target
	in.Command.Change.UseDefault = inherit
	raw, _ := json.Marshal(in.Command)
	digest := sha256.Sum256(raw)
	in.BindingHash = digest[:]
	return in
}
func TestRoutedQuotaWorkflows(t *testing.T) {
	f := policyFixtureDatabase(t, "mp_media_workflows")
	ctx := t.Context()
	identity := &quotaWorkflowIdentity{fixture: f, states: map[string]identity.AccountStatus{}}
	worker := quota.Coordinator{Repository: f.repository, Identity: identity}
	for _, owner := range []string{quotaOwnerA, quotaOwnerB} {
		f.account(t, owner)
		identity.states[owner] = mediaStatus(owner)
	}
	if err := postgres.InitializeQuotaCoordinator(ctx, f.catalog, f.dsns); err == nil {
		t.Fatal("coordinator activated before policy genesis")
	}
	if err := postgres.InitializeQuotaPolicy(ctx, f.catalog, f.dsns); err != nil {
		t.Fatal(err)
	}
	beforeGenesis := f.snapshot(t)
	genesisProxy := testkit.CutCommitACK(t, f.sql.Nodes[0].MigrationDSN, "INSERT INTO app.quota_coordinator_genesis")
	dsns := make(map[string]string, len(f.dsns))
	for id, dsn := range f.dsns {
		dsns[id] = dsn
	}
	dsns[f.sql.Nodes[0].ID] = genesisProxy.DSN
	genesisProxy.Arm()
	if err := postgres.InitializeQuotaCoordinator(ctx, f.catalog, dsns); err == nil {
		t.Fatal("unknown coordinator genesis COMMIT reported success")
	}
	select {
	case <-genesisProxy.Dropped:
	default:
		t.Fatal("coordinator genesis response was not cut")
	}
	for range 2 {
		if err := postgres.InitializeQuotaCoordinator(ctx, f.catalog, f.dsns); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(beforeGenesis, f.snapshot(t)) {
		t.Fatal("coordinator genesis rewrote account data")
	}
	submit := func(in wire.Admission) wire.QuotaSubmission {
		t.Helper()
		out, err := f.repository.SubmitQuota(ctx, in)
		if err != nil || !out.ValidFor(wire.CommandReference{ActorID: in.Command.ActorID, ID: in.ID, BindingHash: in.BindingHash}) {
			t.Fatal(out, err)
		}
		return out
	}
	step := func() {
		t.Helper()
		worked, err := worker.Once(ctx)
		if err != nil || !worked {
			t.Fatal("quota step", worked, err)
		}
	}
	state := func(id string) string {
		t.Helper()
		var result string
		if err := f.admins[0].QueryRow(ctx, `SELECT state FROM app.quota_workflows WHERE id=$1`, id).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	drain := func(in wire.Admission) wire.Receipt {
		t.Helper()
		// Queue prepare, one projection per primary and actor completion bound the
		// expected number of steps. A stuck state fails instead of spinning forever.
		for range len(f.catalog.Endpoints()) + 3 {
			if state(in.ID) == "COMPLETE" {
				break
			}
			step()
		}
		out := submit(in)
		if out.State != "COMPLETE" || out.Receipt == nil {
			t.Fatal("workflow did not finish", out)
		}
		return *out.Receipt
	}
	verifyFinal := func(in wire.Admission, actorNode int) {
		t.Helper()
		for node, db := range f.admins {
			var count, jobs, events int
			if err := db.QueryRow(ctx, `SELECT
    (SELECT count(*) FROM app.quota_commands WHERE id=$1 AND actor_id=$2),
    (SELECT count(*) FROM app.jobs WHERE aggregate_id=$1 AND owner_id=$2 AND kind='QUOTA_RECEIPT'),
    (SELECT count(*) FROM runtime.outbox WHERE owner_id=$2 AND convert_from(envelope,'UTF8')::jsonb->>'aggregate_id'=$1::text)`, in.ID, in.Command.ActorID).Scan(&count, &jobs, &events); err != nil {
				t.Fatal(err)
			}
			expected := 0
			if node == actorNode {
				expected = 1
			}
			if count != expected || jobs != expected || events != expected {
				t.Fatal("receipt/job/event on wrong primary or repeated", node, count, jobs, events)
			}
		}
		ref, receipt, err := f.repository.QuotaDeliveryFor(ctx, in.Command.ActorID, in.ID)
		if err != nil || !wire.CompletedQuota(ref, receipt).ValidFor(ref) {
			t.Fatal("actor delivery", ref, receipt, err)
		}
	}
	t.Run("queued_default_control_last_then_foreign_override", func(t *testing.T) {
		d := policyCommand(7, 8192, false)
		o := overrideCommand(quotaOwnerA, quotaOwnerB, 2, 12288, false)
		if submit(d).State != "ACCEPTED" || submit(o).State != "ACCEPTED" {
			t.Fatal("new commands already complete")
		}
		changed := d
		changed.Command.Change.LimitBytes++
		if out, err := f.repository.SubmitQuota(ctx, changed); fault.Code(err) != "idempotency_conflict" || out.CommandID != "" {
			t.Fatal("changed parameters accepted", out, err)
		}
		step()
		step()
		var a, b int64
		if err := f.admins[0].QueryRow(ctx, `SELECT version FROM app.storage_policy WHERE singleton`).Scan(&a); err != nil {
			t.Fatal(err)
		}
		if err := f.admins[1].QueryRow(ctx, `SELECT version FROM app.storage_policy WHERE singleton`).Scan(&b); err != nil {
			t.Fatal(err)
		}
		if a != 7 || b != 8 || state(d.ID) != "PROJECTING" || state(o.ID) != "QUEUED" {
			t.Fatal("global order or control-last violated", a, b)
		}
		// A new repository/worker resumes committed progress without local memory.
		fresh, err := postgres.NewRoutedRepository(f.router)
		if err != nil {
			t.Fatal(err)
		}
		worker.Repository = fresh
		receipt := drain(d)
		if *receipt.PreviousLimitBytes != 4096 || *receipt.LimitBytes != 8192 {
			t.Fatal(receipt)
		}
		verifyFinal(d, 0)
		receipt = drain(o)
		if *receipt.PreviousLimitBytes != 8192 || *receipt.LimitBytes != 12288 {
			t.Fatal(receipt)
		}
		verifyFinal(o, 0)
		values, err := f.repository.Quotas(ctx, []string{quotaOwnerB})
		if err != nil || len(values) != 1 || values[0].Version != 3 || values[0].LimitBytes != 12288 || values[0].UsesDefault {
			t.Fatal(values, err)
		}
		if err := postgres.InitializeQuotaCoordinator(ctx, f.catalog, f.dsns); err != nil {
			t.Fatal("initializer changed or rejected active history", err)
		}
	})
	t.Run("stale_default_negative_receipt_and_inherit", func(t *testing.T) {
		stale := policyCommand(7, 99999, true)
		submit(stale)
		if receipt := drain(stale); receipt.ErrorCode != "version_conflict" {
			t.Fatal(receipt)
		}
		f.heads(t, 8, 8192)
		verifyFinal(stale, 0)
		inherit := overrideCommand(quotaOwnerB, quotaOwnerB, 3, 0, true)
		submit(inherit)
		if receipt := drain(inherit); receipt.ErrorCode != "" || *receipt.LimitBytes != 8192 {
			t.Fatal(receipt)
		}
		verifyFinal(inherit, 1)
	})
	t.Run("retained_override_precedes_changed_identity_and_lease_recovery", func(t *testing.T) {
		in := overrideCommand(quotaOwnerB, quotaOwnerA, 2, 16384, false)
		submit(in)
		step()
		token := uuid.NewString()
		work, err := f.repository.ClaimQuota(ctx, token)
		if err != nil || work == nil || work.State != "TARGET" {
			t.Fatal(work, err)
		}
		status := mediaStatus(quotaOwnerA)
		receipt, err := f.repository.ApplyQuotaOverride(ctx, *work, &status)
		if err != nil {
			t.Fatal(err)
		}
		// Simulate process loss after target COMMIT, before progress is saved.
		if err := f.repository.ReleaseQuota(ctx, token); err != nil {
			t.Fatal(err)
		}
		next, err := f.repository.ClaimQuota(ctx, uuid.NewString())
		if err != nil || next == nil {
			t.Fatal(next, err)
		}
		if err := f.repository.ReleaseQuota(ctx, token); err != nil {
			t.Fatal(err)
		}
		replay, err := f.repository.ApplyQuotaOverride(ctx, *next, nil)
		if err != nil || !bytes.Equal(replay.BindingHash, receipt.BindingHash) || replay.ErrorCode != "" || *replay.LimitBytes != 16384 {
			t.Fatal("target effect reinterpreted", replay, err)
		}
		if err := f.repository.RememberQuotaEffect(ctx, *work, receipt); fault.Code(err) != "state_conflict" {
			t.Fatal("stale lease advanced workflow", err)
		}
		if err := f.repository.RememberQuotaEffect(ctx, *next, replay); err != nil {
			t.Fatal(err)
		}
		if err := f.repository.ReleaseQuota(ctx, next.Token); err != nil {
			t.Fatal(err)
		}
		drain(in)
		verifyFinal(in, 1)
		values, err := f.repository.Quotas(ctx, []string{quotaOwnerA})
		if err != nil || len(values) != 1 || values[0].Version != 3 {
			t.Fatal("effect applied twice", values, err)
		}
	})
	t.Run("missing_target_is_retained_and_cannot_turn_into_success", func(t *testing.T) {
		missing := mediaOwner(t, f.catalog, "shard-b")
		in := overrideCommand(quotaOwnerA, missing, 1, 1, false)
		submit(in)
		if receipt := drain(in); receipt.ErrorCode != "resource_not_found" {
			t.Fatal(receipt)
		}
		f.account(t, missing)
		identity.states[missing] = mediaStatus(missing)
		in.State = "FAILED"
		if receipt := submit(in).Receipt; receipt == nil || receipt.ErrorCode != "resource_not_found" {
			t.Fatal(receipt)
		}
		verifyFinal(in, 0)
	})
	t.Run("committed_admission_ack_loss_keeps_one_durable_command", func(t *testing.T) {
		in := policyCommand(8, 32768, false)
		proxy := testkit.CutCommitACK(t, f.sql.Nodes[0].RuntimeDSN, "INSERT INTO app.quota_workflows")
		changed := f.sql
		changed.Nodes = append([]testkit.SQLShardNode(nil), f.sql.Nodes...)
		changed.Nodes[0].RuntimeDSN = proxy.DSN
		_, router := mediaRouterWithLimit(t, changed, 4)
		candidate, err := postgres.NewRoutedRepository(router)
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		out, err := candidate.SubmitQuota(ctx, in)
		if err == nil || out.CommandID != "" {
			t.Fatal("unknown admission exposed success", out, err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("actual committed response was not cut")
		}
		if submit(in).State != "ACCEPTED" {
			t.Fatal("durable admission lost")
		}
		drain(in)
		verifyFinal(in, 0)
	})
	t.Run("real_commit_ack_loss_at_every_durable_boundary", func(t *testing.T) {
		for _, stage := range []string{"claim", "target", "effect-progress", "actor", "complete", "projection", "projection-ack"} {
			t.Run(stage, func(t *testing.T) {
				isDefault := stage == "projection" || stage == "projection-ack"
				values, err := f.repository.Quotas(ctx, []string{quotaOwnerB})
				if err != nil || len(values) != 1 {
					t.Fatal(values, err)
				}
				in := overrideCommand(quotaOwnerA, quotaOwnerB, values[0].Version, values[0].LimitBytes+1, false)
				if isDefault {
					policy, err := f.repository.StoragePolicy(ctx)
					if err != nil {
						t.Fatal(err)
					}
					in = policyCommand(policy.Version, policy.DefaultLimitBytes+1024, false)
				}
				submit(in)
				node, statement := 0, "UPDATE app.quota_coordinator_state SET active_id=$1"
				switch stage {
				case "target":
					node, statement = 1, "INSERT INTO app.quota_override_receipts"
				case "effect-progress":
					statement = "UPDATE app.quota_workflows SET state='ACTOR'"
				case "actor":
					statement = "INSERT INTO app.quota_commands"
				case "complete":
					statement = "UPDATE app.quota_workflows SET state='COMPLETE'"
				case "projection":
					node, statement = 1, "SELECT app.apply_quota_policy_projection"
				case "projection-ack":
					statement = "INSERT INTO app.quota_projection_receipts"
				}
				proxy := testkit.CutCommitACK(t, f.sql.Nodes[node].RuntimeDSN, statement)
				changed := f.sql
				changed.Nodes = append([]testkit.SQLShardNode(nil), f.sql.Nodes...)
				changed.Nodes[node].RuntimeDSN = proxy.DSN
				_, router := mediaRouterWithLimit(t, changed, 4)
				candidate, err := postgres.NewRoutedRepository(router)
				if err != nil {
					t.Fatal(err)
				}
				if stage == "claim" {
					proxy.Arm()
					if _, err := (quota.Coordinator{Repository: candidate, Identity: identity}).Once(ctx); err == nil {
						t.Fatal("unknown claim returned success")
					}
					var released bool
					if err := f.admins[0].QueryRow(ctx, `SELECT active_id=$1 AND lease_token IS NULL FROM app.quota_coordinator_state WHERE singleton`, in.ID).Scan(&released); err != nil || !released {
						t.Fatal("uncertain claim left its lease", released, err)
					}
				} else {
					for range 4 {
						if state(in.ID) == "TARGET" || state(in.ID) == "PROJECTING" {
							break
						}
						step()
					}
					if stage == "actor" || stage == "complete" {
						step()
					}
					work, err := f.repository.ClaimQuota(ctx, uuid.NewString())
					if err != nil || work == nil {
						t.Fatal(work, err)
					}
					var receipt wire.Receipt
					var policy wire.Policy
					if stage == "effect-progress" {
						status := mediaStatus(quotaOwnerB)
						receipt, err = f.repository.ApplyQuotaOverride(ctx, *work, &status)
					}
					if stage == "complete" {
						receipt, err = f.repository.StoreActorQuotaReceipt(ctx, *work)
					}
					if stage == "projection-ack" {
						policy, err = f.repository.ProjectQuotaPolicy(ctx, work.Targets[work.Next], in)
					}
					if err != nil {
						t.Fatal(err)
					}
					proxy.Arm()
					switch stage {
					case "target":
						status := mediaStatus(quotaOwnerB)
						out, callErr := candidate.ApplyQuotaOverride(ctx, *work, &status)
						err = callErr
						if out.CommandID != "" {
							t.Fatal("unconfirmed target result escaped", out)
						}
					case "effect-progress":
						err = candidate.RememberQuotaEffect(ctx, *work, receipt)
					case "actor":
						out, callErr := candidate.StoreActorQuotaReceipt(ctx, *work)
						err = callErr
						if out.CommandID != "" {
							t.Fatal("unconfirmed actor result escaped", out)
						}
					case "complete":
						err = candidate.CompleteQuota(ctx, *work, receipt)
					case "projection":
						out, callErr := candidate.ProjectQuotaPolicy(ctx, work.Targets[work.Next], in)
						err = callErr
						if out != (wire.Policy{}) {
							t.Fatal("unconfirmed projection escaped", out)
						}
					case "projection-ack":
						err = candidate.AcknowledgeQuotaProjection(ctx, *work, work.Targets[work.Next], policy)
					}
					if err == nil {
						t.Fatal("lost COMMIT response returned success", stage)
					}
					if err := f.repository.ReleaseQuota(ctx, work.Token); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case <-proxy.Dropped:
				default:
					t.Fatal("expected actual committed response cut", stage)
				}
				before := identity.calls
				if stage == "target" {
					identity.unavailable = true
				}
				drain(in)
				identity.unavailable = false
				if stage == "target" && identity.calls != before {
					t.Fatal("durable target receipt still depended on Identity availability")
				}
				verifyFinal(in, 0)
				if !isDefault {
					updated, err := f.repository.Quotas(ctx, []string{quotaOwnerB})
					if err != nil || len(updated) != 1 || updated[0].Version != values[0].Version+1 {
						t.Fatal("override was lost or applied twice", updated, err)
					}
				}
			})
		}
	})
	t.Run("background_runner_recovers_without_http_polling", func(t *testing.T) {
		values, err := f.repository.Quotas(ctx, []string{quotaOwnerB})
		if err != nil || len(values) != 1 {
			t.Fatal(values, err)
		}
		in := overrideCommand(quotaOwnerA, quotaOwnerB, values[0].Version, values[0].LimitBytes+1, false)
		submit(in)
		observer, err := pgx.Connect(ctx, f.sql.Nodes[0].AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer observer.Close(context.Background())
		currentState := func() string {
			t.Helper()
			var value string
			if err := observer.QueryRow(ctx, `SELECT state FROM app.quota_workflows WHERE id=$1`, in.ID).Scan(&value); err != nil {
				t.Fatal(err)
			}
			return value
		}
		runtime, cancel := context.WithCancel(ctx)
		defer cancel()
		finished := make(chan error, 1)
		go func() { finished <- worker.Run(runtime, slog.New(slog.NewJSONHandler(io.Discard, nil))) }()
		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for currentState() != "COMPLETE" {
			select {
			case <-timer.C:
				t.Fatal("independent quota runner did not complete persisted work")
			case err := <-finished:
				t.Fatal("quota runner stopped", err)
			case <-ticker.C:
			}
		}
		cancel()
		select {
		case err := <-finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("quota runner ignored cancellation")
		}
		verifyFinal(in, 0)
	})
	t.Run("terminal_actor_receipts_cannot_be_deleted_or_rebound", func(t *testing.T) {
		in := policyCommand(1, 1, false)
		submit(in)
		drain(in)
		for _, statement := range []string{
			`DELETE FROM app.quota_commands WHERE id=$1`,
			`UPDATE app.quota_commands SET recovery_epoch=gen_random_uuid() WHERE id=$1`,
			`UPDATE app.quota_commands SET actor_id=gen_random_uuid() WHERE id=$1`,
			`UPDATE app.quota_commands SET receipt='{}'::jsonb WHERE id=$1`,
		} {
			err := f.router.WithOwner(ctx, in.Command.ActorID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
				_, err := tx.Exec(ctx, statement, in.ID)
				if err == nil {
					return errors.New("unsafe receipt mutation permitted")
				}
				return err
			})
			var pg *pgconn.PgError
			if !errors.As(err, &pg) || pg.Code != "23514" {
				t.Fatal("immutable actor receipt guard missing", err)
			}
		}
		verifyFinal(in, 0)
	})
	t.Run("actor_receipts_are_claimable_by_the_owned_job_runner", func(t *testing.T) {
		queue, err := postgres.NewRoutedJobs(f.router)
		if err != nil {
			t.Fatal(err)
		}
		expected := 0
		for _, db := range f.admins {
			var count int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE kind='QUOTA_RECEIPT' AND state='PENDING'`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			expected += count
		}
		for range expected {
			job, err := queue.Claim(ctx, []string{"QUOTA_RECEIPT"}, "media-quota-native")
			if err != nil || job == nil {
				t.Fatal("missing owned receipt job", job, err)
			}
			ref, receipt, err := f.repository.QuotaDeliveryFor(ctx, job.OwnerID, job.AggregateID)
			if err != nil || !wire.CompletedQuota(ref, receipt).ValidFor(ref) {
				t.Fatal(ref, receipt, err)
			}
			if alive, err := queue.Heartbeat(ctx, *job); err != nil || !alive {
				t.Fatal(alive, err)
			}
			if err := queue.Finish(ctx, *job, "SUCCEEDED"); err != nil {
				t.Fatal(err)
			}
		}
		if expected == 0 {
			t.Fatal("no actor receipt jobs verified")
		}
	})
	if identity.calls == 0 {
		t.Fatal("coordinator never checked Identity")
	}
}

func TestQuotaWorkflowWithUnavailableControl(t *testing.T) {
	sql := testkit.SQLShards(t, "mp_media_workflows")
	_, router := mediaRouter(t, sql)
	repo, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	rows, err := db.Query(t.Context(), `SELECT id::text FROM app.quota_commands WHERE actor_id=$1 ORDER BY id`, quotaOwnerB)
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(ids) < 2 {
		t.Fatal("missing actor-B fixture receipts", ids, err)
	}
	for _, id := range ids {
		ref, receipt, err := repo.QuotaDeliveryFor(t.Context(), quotaOwnerB, id)
		if err != nil || !wire.CompletedQuota(ref, receipt).ValidFor(ref) {
			t.Fatal("healthy actor B depends on control A", ref, receipt, err)
		}
	}
	if values, err := repo.Quotas(t.Context(), []string{quotaOwnerB}); err != nil || len(values) != 1 {
		t.Fatal(values, err)
	}
	if work, err := repo.ClaimQuota(t.Context(), uuid.NewString()); fault.Code(err) != "dependency_unavailable" || work != nil {
		t.Fatal("unavailable control issued work", work, err)
	}
	in := policyCommand(1, 1, false)
	if out, err := repo.SubmitQuota(t.Context(), in); fault.Code(err) != "dependency_unavailable" || out.CommandID != "" {
		t.Fatal("local primary replaced missing control", out, err)
	}
}
