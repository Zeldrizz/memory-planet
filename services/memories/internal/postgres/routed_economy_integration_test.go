//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func economyReceipt(a wire.Admission, code string) wire.Receipt {
	raw, _ := json.Marshal(a)
	return wire.Receipt{ID: a.ID, AdmissionHash: privacy.HexHash(raw), ErrorCode: code}
}

func TestRoutedEconomy(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_economy")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	logical, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := postgres.NewRoutedEconomy(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	ctx, db := t.Context(), f.admins[1]
	admit := func(t *testing.T, owner string, index int) (wire.Admission, attachments.Result) {
		t.Helper()
		result := readyMaterial(t, f, logical, owner, f.records[owner][index])
		primary := f.admins[0]
		if owner == f.b {
			primary = db
		}
		out, err := commands.AdmitEconomyCommand(ctx, actorSnapshot(f, owner), owner,
			ownerMutation(owner, "POST /api/v1/media/"+result.Fence.AssetID+"/economy"),
			result.Fence.AssetID, materialVersion(t, primary, result.Fence.AssetID), result.Descriptor.Variants[0].ID, false)
		if err != nil {
			t.Fatal(err)
		}
		admission, err := repository.EconomyCommand(ctx, owner, out.ID)
		if err != nil {
			t.Fatal(err)
		}
		return admission, result
	}

	t.Run("same_primary_owner_is_part_of_each_record_lookup", func(t *testing.T) {
		a, _ := admit(t, f.actor, 0)
		if out, err := repository.EconomyCommand(ctx, f.a, a.ID); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("co-located owner substitution returned an admission", out, err)
		}
		if err := repository.AcknowledgeEconomyCommand(ctx, f.a, economyReceipt(a, "")); fault.Code(err) != "resource_not_found" {
			t.Fatal("wrong owner acknowledged an admission", err)
		}
		if _, err := repository.EconomyCommandReceipt(ctx, f.a, a.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal(err)
		}
		port, err := repository.ForOwner(f.actor)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = port.EconomyCommandReceipt(ctx, f.a, a.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("bound port changed owner", err)
		}
	})

	t.Run("temporary_physical_error_retries_one_admission_over_mTLS_without_SQL_roots", func(t *testing.T) {
		a, result := admit(t, f.b, 0)
		pools := routedObserverPools(t, f.source.Nodes)
		var mu sync.Mutex
		calls := 0
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for _, pool := range pools {
				var open int
				if err := pool.QueryRow(r.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                    AND usename='mp_memories_runtime' AND xact_start IS NOT NULL`).Scan(&open); err != nil || open != 0 {
					http.Error(w, "SQL root held during physical command", 500)
					return
				}
			}
			if r.Method != "PUT" || r.URL.Path != "/internal/v1/economy-commands/"+a.ID {
				http.NotFound(w, r)
				return
			}
			mu.Lock()
			calls++
			attempt := calls
			mu.Unlock()
			if attempt == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(503)
				_, _ = w.Write([]byte(`{"code":"dependency_unavailable"}`))
				return
			}
			_ = servicehttp.JSON(w, 200, economyReceipt(a, ""))
		})
		server := httptest.NewUnstartedServer(identitytls.Permit(handler, "memories"))
		server.TLS, err = identitytls.Server(indexTLSFiles("media"))
		if err != nil {
			t.Fatal(err)
		}
		server.StartTLS()
		t.Cleanup(server.Close)
		transport, err := identitytls.Client(indexTLSFiles("memories"), "media")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(transport)
		t.Cleanup(client.CloseIdleConnections)
		port, err := repository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator := economy.Coordinator{Repository: port, Media: servicehttp.RPC{HTTP: client, Endpoint: server.URL}}
		if err = coordinator.Once(ctx, a.ID); fault.Code(err) != "dependency_unavailable" || materialVersion(t, db, result.Fence.AssetID) != a.Version {
			t.Fatal("temporary physical error consumed logical CAS", err)
		}
		restarted, err := postgres.NewRoutedEconomy(router, directory)
		if err != nil {
			t.Fatal(err)
		}
		coordinator.Repository, err = restarted.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		if err = coordinator.Once(ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		if err = coordinator.Once(ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		count := calls
		mu.Unlock()
		if count != 2 || materialVersion(t, db, result.Fence.AssetID) != a.Version+1 {
			t.Fatal("committed physical receipt was applied again", count)
		}
		receipt, err := restarted.EconomyCommandReceipt(ctx, f.b, a.ID)
		if err != nil || receipt != economyReceipt(a, "") {
			t.Fatal(receipt, err)
		}
		application := wire.Application{Admission: a, State: "APPLYING"}
		first, err := restarted.ApproveEconomy(ctx, application)
		if err != nil || !first.Accepted {
			t.Fatal(first, err)
		}
		replay, err := restarted.ApproveEconomy(ctx, application)
		if err != nil || replay != first || materialVersion(t, db, result.Fence.AssetID) != a.Version+2 {
			t.Fatal("approval retired the original twice", replay, err)
		}
		if _, err = logical.ApplyAttachment(ctx, result, commandAuthority(f).statuses[f.b]); err != nil {
			t.Fatal(err)
		}
		late := result
		late.Revision++
		if _, err = logical.ApplyAttachment(ctx, late, commandAuthority(f).statuses[f.b]); fault.Code(err) != "state_conflict" {
			t.Fatal("old original was restored", err)
		}
	})

	t.Run("wrong_hash_and_negative_receipts_do_not_consume_a_version", func(t *testing.T) {
		a, result := admit(t, f.b, 1)
		wrong := economyReceipt(a, "")
		wrong.AdmissionHash = strings.Repeat("a", 64)
		if err := repository.AcknowledgeEconomyCommand(ctx, f.b, wrong); fault.Code(err) != "state_conflict" {
			t.Fatal("wrong admission hash acknowledged", err)
		}
		receipt := economyReceipt(a, "state_conflict")
		for range 2 {
			if err := repository.AcknowledgeEconomyCommand(ctx, f.b, receipt); err != nil {
				t.Fatal(err)
			}
		}
		saved, err := repository.EconomyCommandReceipt(ctx, f.b, a.ID)
		if err != nil || saved != receipt || materialVersion(t, db, result.Fence.AssetID) != a.Version {
			t.Fatal(saved, err)
		}
		caption := "CAS released by a definitive refusal"
		if _, err = commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+result.Fence.AssetID), result.Fence.AssetID, a.Version, &caption, nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("approval_requires_exact_admission_and_fresh_provisioned_Identity", func(t *testing.T) {
		a, _ := admit(t, f.b, 2)
		application := wire.Application{Admission: a, State: "APPLYING"}
		if _, err := repository.ApproveEconomy(ctx, application); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("pending physical command authorized deletion", err)
		}
		if err := repository.AcknowledgeEconomyCommand(ctx, f.b, economyReceipt(a, "")); err != nil {
			t.Fatal(err)
		}
		changed := application
		changed.Admission.ManifestID = uuid.NewString()
		if _, err := repository.ApproveEconomy(ctx, changed); fault.Code(err) != "state_conflict" {
			t.Fatal("changed physical application accepted", err)
		}
		directory.fail = f.b
		if out, err := repository.ApproveEconomy(ctx, application); fault.Code(err) != "dependency_unavailable" || out.Accepted {
			t.Fatal("missing Identity authorized original deletion", out, err)
		}
		directory.fail = ""
		directory.inner.mu.Lock()
		status := directory.inner.statuses[f.b]
		notReady := status
		notReady.Provisioned = false
		directory.inner.statuses[f.b] = notReady
		directory.inner.mu.Unlock()
		out, err := repository.ApproveEconomy(ctx, application)
		directory.inner.mu.Lock()
		directory.inner.statuses[f.b] = status
		directory.inner.mu.Unlock()
		if fault.Code(err) != "dependency_unavailable" || out.Accepted {
			t.Fatal("unprovisioned account authorized original deletion", out, err)
		}
		if out, err = repository.ApproveEconomy(ctx, application); err != nil || !out.Accepted {
			t.Fatal("same application did not recover", out, err)
		}
	})

	t.Run("privacy_deletion_and_reprocessing_win_over_late_approval", func(t *testing.T) {
		for _, remove := range []bool{false, true} {
			a, result := admit(t, f.b, 3)
			asset := result.Fence.AssetID
			if !remove {
				if err := repository.AcknowledgeEconomyCommand(ctx, f.b, economyReceipt(a, "")); err != nil {
					t.Fatal(err)
				}
			}
			if remove {
				_, err = commands.DeleteMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "DELETE /api/v1/media/"+asset), asset, materialVersion(t, db, asset))
			} else {
				_, err = commands.ReprocessMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/media/"+asset+"/reprocess"), asset, materialVersion(t, db, asset))
			}
			if err != nil {
				t.Fatal(err)
			}
			if remove {
				if err = repository.AcknowledgeEconomyCommand(ctx, f.b, economyReceipt(a, "")); err != nil {
					t.Fatal(err)
				}
				receipt, err := repository.EconomyCommandReceipt(ctx, f.b, a.ID)
				if err != nil || receipt.ErrorCode != "state_conflict" {
					t.Fatal("late physical success crossed deletion", receipt, err)
				}
			}
			out, err := repository.ApproveEconomy(ctx, wire.Application{Admission: a, State: "APPLYING"})
			if err != nil || out.Accepted {
				t.Fatal("obsolete lifecycle authorized original deletion", out, err)
			}
		}
	})

	t.Run("missing_or_corrupted_admission_never_becomes_an_authorization", func(t *testing.T) {
		a, _ := admit(t, f.b, 4)
		if _, err := db.Exec(ctx, `UPDATE app.economy_commands SET admission=admission||'{"unexpected":"field"}'::jsonb WHERE id=$1`, a.ID); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.EconomyCommand(ctx, f.b, a.ID); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("malformed durable record returned", out, err)
		}
		if err := repository.AcknowledgeEconomyCommand(ctx, f.b, economyReceipt(a, "")); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("corrupted record acknowledged", err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.economy_commands SET admission=admission-'unexpected' WHERE id=$1`, a.ID); err != nil {
			t.Fatal(err)
		}
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if out, err := repository.EconomyCommand(cancelled, f.b, a.ID); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
	})

	t.Run("terminal_physical_receipt_is_immutable", func(t *testing.T) {
		for _, code := range []string{"", "state_conflict", "resource_not_found"} {
			a, result := admit(t, f.b, 4)
			original := economyReceipt(a, code)
			for range 2 {
				if err := repository.AcknowledgeEconomyCommand(ctx, f.b, original); err != nil {
					t.Fatal(err)
				}
			}
			version := materialVersion(t, db, result.Fence.AssetID)
			for _, other := range []string{"", "state_conflict", "resource_not_found"} {
				if other == code {
					continue
				}
				if err := repository.AcknowledgeEconomyCommand(ctx, f.b, economyReceipt(a, other)); fault.Code(err) != "state_conflict" {
					t.Fatal("contradictory physical receipt accepted", err)
				}
			}
			if materialVersion(t, db, result.Fence.AssetID) != version {
				t.Fatal("contradictory receipt changed version")
			}
			var physical wire.Receipt
			if err := db.QueryRow(ctx, `SELECT physical_receipt FROM app.economy_commands WHERE id=$1`, a.ID).Scan(&physical); err != nil || physical != original {
				t.Fatal(physical, err)
			}
			if _, err := db.Exec(ctx, `UPDATE app.economy_commands SET physical_receipt=jsonb_set(physical_receipt,'{error_code}','"state_conflict"'::jsonb) WHERE id=$1 AND coalesce(physical_receipt->>'error_code','')<>'state_conflict'`, a.ID); code != "state_conflict" && fault.Code(postgres.Translate(err)) != "state_conflict" {
				t.Fatal("SQL can replace a physical receipt", err)
			}
		}
	})
	t.Run("normalized_logical_failure_keeps_original_physical_success", func(t *testing.T) {
		a, result := admit(t, f.b, 4)
		asset := result.Fence.AssetID
		if _, err := commands.DeleteMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "DELETE /api/v1/media/"+asset), asset, a.Version); err != nil {
			t.Fatal(err)
		}
		original := economyReceipt(a, "")
		for range 2 {
			if err := repository.AcknowledgeEconomyCommand(ctx, f.b, original); err != nil {
				t.Fatal(err)
			}
		}
		logical, err := repository.EconomyCommandReceipt(ctx, f.b, a.ID)
		if err != nil || logical.ErrorCode != "state_conflict" {
			t.Fatal(logical, err)
		}
		if err := repository.AcknowledgeEconomyCommand(ctx, f.b, logical); fault.Code(err) != "state_conflict" {
			t.Fatal("normalized logical receipt replaced physical success", err)
		}
		var physical wire.Receipt
		if err := db.QueryRow(ctx, `SELECT physical_receipt FROM app.economy_commands WHERE id=$1`, a.ID).Scan(&physical); err != nil || physical != original {
			t.Fatal(physical, err)
		}
	})

	t.Run("legacy_receipt_is_read_over_mTLS_without_new_physical_effect", func(t *testing.T) {
		a, result := admit(t, f.b, 4)
		normalized := economyReceipt(a, "state_conflict")
		if _, err := db.Exec(ctx, `UPDATE app.economy_commands SET state='FAILED',receipt=$2,completed_at=now(),receipt_source='LEGACY' WHERE id=$1`, a.ID, normalized); err != nil {
			t.Fatal(err)
		}
		var unavailable bool
		calls := 0
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if r.Method != "GET" || r.URL.Path != "/internal/v1/economy-command-receipts/"+a.ID || r.URL.RawQuery != "owner_id="+f.b {
				t.Error("legacy recovery attempted a new physical effect", r.Method, r.URL)
				w.WriteHeader(500)
				return
			}
			for _, primary := range f.admins {
				var open bool
				if err := primary.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename='mp_memories_runtime' AND xact_start IS NOT NULL AND datname=current_database())`).Scan(&open); err != nil || open {
					t.Error("SQL retained across receipt recovery", open, err)
				}
			}
			if unavailable {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(404)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": "resource_not_found"})
				return
			}
			_ = json.NewEncoder(w).Encode(economyReceipt(a, ""))
		})
		peer := httptest.NewUnstartedServer(identitytls.Permit(handler, "memories"))
		peer.TLS, err = identitytls.Server(indexTLSFiles("media"))
		if err != nil {
			t.Fatal(err)
		}
		peer.StartTLS()
		defer peer.Close()
		client := requestHTTPClientForRole(t, "memories", "media")
		port, err := repository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator := economy.Coordinator{Repository: port, Media: servicehttp.RPC{HTTP: client, Endpoint: peer.URL}}
		unavailable = true
		if err := coordinator.Once(ctx, a.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("missing original receipt was guessed", err)
		}
		if _, err := repository.EconomyCommandReceipt(ctx, f.b, a.ID); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("unresolved history returned a receipt", err)
		}
		unavailable = false
		for range 2 {
			if err := coordinator.Once(ctx, a.ID); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 2 || materialVersion(t, db, result.Fence.AssetID) != a.Version {
			t.Fatal("recovery changed logical version or repeated RPC", calls)
		}
		got, err := repository.EconomyCommandReceipt(ctx, f.b, a.ID)
		if err != nil || got != normalized {
			t.Fatal("recovery replaced logical outcome", got, err)
		}
		if err := repository.AcknowledgeEconomyCommand(ctx, f.b, normalized); fault.Code(err) != "state_conflict" {
			t.Fatal("legacy recovery did not bind physical outcome", err)
		}
	})

	pending, _ := admit(t, f.b, 5)
	raw, _ := json.Marshal(pending)
	if _, err = db.Exec(ctx, `CREATE TABLE app.economy_fixture(admission jsonb NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `INSERT INTO app.economy_fixture VALUES($1)`, raw); err != nil {
		t.Fatal(err)
	}
}

func TestEconomyWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_economy")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true,
		Handle: "healthy_economy", DisplayName: "Healthy owner", Avatar: "planet-sage"}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{owner: status}}, admins: []*pgx.Conn{db}}
	repository, err := postgres.NewRoutedEconomy(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err = db.QueryRow(t.Context(), `SELECT admission FROM app.economy_fixture`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var a wire.Admission
	if err = json.Unmarshal(raw, &a); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, err = repository.EconomyCommand(t.Context(), owner, a.ID); err != nil {
		t.Fatal(err)
	}
	if err = repository.AcknowledgeEconomyCommand(t.Context(), owner, economyReceipt(a, "")); err != nil {
		t.Fatal(err)
	}
	if _, err = repository.EconomyCommandReceipt(t.Context(), owner, a.ID); err != nil {
		t.Fatal(err)
	}
	out, err := repository.ApproveEconomy(t.Context(), wire.Application{Admission: a, State: "APPLYING"})
	if err != nil || !out.Accepted {
		t.Fatal(out, err)
	}
	t.Logf("Healthy B read, acknowledged and approved original retirement with A physically paused in %s", time.Since(started))
}
