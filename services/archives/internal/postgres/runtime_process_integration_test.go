//go:build integration

package postgres_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"memoryplanet/archives/internal/app"
	"memoryplanet/archives/internal/config"
	"memoryplanet/archives/internal/inspection"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestArchivesRuntimeProcesses(t *testing.T) {
	exerciseArchivesProcesses(t, false)
}

func TestArchivesProcessesWithUnavailablePrimary(t *testing.T) {
	exerciseArchivesProcesses(t, true)
}

func exerciseArchivesProcesses(t *testing.T, unavailable bool) {
	t.Helper()
	if os.Getenv("MP_TEST_ARCHIVE_INSPECTOR") == "" {
		t.Skip("native sandbox parser executable required")
	}
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_archives_process")
	catalog, path := archiveCatalog(t, fixture)
	scratch := t.TempDir()
	address := archiveProcessAddress(t)
	files := archiveProcessTLS("archives")
	environment := map[string]string{
		"MP_SHARD_CATALOG_FILE": path, "MP_RECOVERY_EPOCH": fixture.Epoch,
		"MP_LISTEN": address, "MP_DATABASE_MAX_CONNS_PER_SHARD": "1",
		"MP_ARCHIVE_INSPECTOR": os.Getenv("MP_TEST_ARCHIVE_INSPECTOR"), "MP_SCRATCH_DIR": scratch,
		"MP_TLS_CERT_FILE": files.Certificate, "MP_TLS_KEY_FILE": files.Key, "MP_TLS_CA_FILE": files.CA,
	}
	if !unavailable {
		for _, node := range fixture.Nodes {
			migration := make(map[string]string, len(environment)+1)
			for k, v := range environment {
				migration[k] = v
			}
			migration["MP_DATABASE_URL"] = node.MigrationDSN
			archiveProcessCLI(t, migration, "migrate")
			archiveProcessCLI(t, migration, "initialize-shard", node.ID)
			archiveProcessCLI(t, migration, "initialize-shard", node.ID)
		}
	}
	repositories, err := app.OpenRepositories(ctx, config.Config{ShardCatalogFile: path, Epoch: fixture.Epoch, ShardOptions: shards.DefaultOptions()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(repositories.Router.Close)
	owner := archiveStatus(archiveHealthyOwner)
	if !unavailable {
		owner = archiveOwner(t, catalog, "shard-a")
	}
	record, command := begin(t, repositories.Owner, owner)
	peers := archiveRuntimeDependencies(t, fixture, "https://"+address)
	environment["MP_IDENTITY_URL"] = peers.identity
	environment["MP_MEMORIES_URL"] = peers.memories
	environment["MP_MEDIA_URL"] = peers.media
	apiLog := startArchiveProcess(t, environment, "api")
	client := archiveProcessHTTP(t, "media")
	archiveProcessEventually(t, func() bool {
		code, err := archiveProcessRequest(ctx, client, peers.api+"/health/ready", nil)
		return err == nil && code == 204
	}, apiLog)
	proofURL := peers.api + "/internal/v1/workflows/" + record.ID
	var proof wire.Proof
	code, err := archiveProcessRequest(ctx, client, proofURL+"?owner_id="+owner.ID, &proof)
	if err != nil || code != 200 || proof.Workflow != record.Workflow {
		t.Fatal("actual API did not read owner workflow", code, err)
	}
	for _, test := range []struct {
		query, role string
		code        int
	}{
		{"", "media", 400},
		{"?owner_id=" + owner.ID + "&owner_id=" + owner.ID, "media", 400},
		{"?owner_id=" + archiveOwner(t, catalog, "shard-b").ID, "media", 404},
		{"?owner_id=" + owner.ID, "web-bff", 403},
	} {
		code, err := archiveProcessRequest(ctx, archiveProcessHTTP(t, test.role), proofURL+test.query, nil)
		if err != nil || code != test.code {
			t.Fatal("actual API accepted malformed/private proof", code, test.code, err)
		}
	}
	t.Run("worker_refuses_missing_parser_before_claiming_work", func(t *testing.T) {
		rejected := make(map[string]string, len(environment))
		for k, v := range environment {
			rejected[k] = v
		}
		rejected["MP_ARCHIVE_INSPECTOR"] = ""
		command := archiveProcessCommand(t, rejected, "worker")
		var log archiveProcessLog
		command.Stdout = &log
		command.Stderr = &log
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- command.Wait() }()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("worker accepted a missing sandbox parser", log.String())
			}
		case <-time.After(5 * time.Second):
			_ = command.Process.Kill()
			<-done
			t.Fatal("worker did not refuse missing parser", log.String())
		}
		value, err := repositories.Owner.Workflow(ctx, record.Reference())
		if err != nil || value.Phase != "SNAPSHOT" {
			t.Fatal("failed preflight consumed archive work", value.Phase, err)
		}
	})
	workerLog := startArchiveProcess(t, environment, "worker")
	archiveProcessEventually(t, func() bool {
		value, err := repositories.Owner.Workflow(ctx, record.Reference())
		return err == nil && value.State == "READY" && value.Phase == "DONE"
	}, apiLog, workerLog)
	repeated, err := repositories.Owner.BeginExport(ctx, command, owner)
	if err != nil || repeated.ID != record.ID || repeated.State != "READY" {
		t.Fatal("process lost durable request identity", repeated, err)
	}
	code, err = archiveProcessRequest(ctx, client, proofURL+"?owner_id="+owner.ID, &proof)
	if err != nil || code != 200 || proof.State != "READY" {
		t.Fatal("API did not observe worker publication", code, err)
	}
	peers.mu.Lock()
	output := bytes.Clone(peers.uploaded[record.ID])
	callbacks := peers.callbacks
	peers.mu.Unlock()
	if len(output) == 0 || callbacks < 6 {
		t.Fatal("worker did not exercise stream and reentrant workflow checks", len(output), callbacks)
	}
	input := filepath.Join(t.TempDir(), "actual-export.zip")
	if err := os.WriteFile(input, output, 0600); err != nil {
		t.Fatal(err)
	}
	destination := t.TempDir()
	report, err := (inspection.Inspector{Binary: environment["MP_ARCHIVE_INSPECTOR"]}).Inspect(ctx, input, destination, true)
	if err != nil || report.Memories != 1 || report.Files != 1 {
		t.Fatal("actual worker produced an invalid portable archive", report, err)
	}
	original, err := os.ReadFile(filepath.Join(destination, "files", peers.asset))
	if err != nil || !bytes.Equal(original, peers.original) {
		t.Fatal("streamed archive lost original bytes", err)
	}
	work, err := filepath.Glob(filepath.Join(scratch, "archive-work-*"))
	if err != nil || len(work) != 0 {
		t.Fatal("worker retained archive scratch after publication", err)
	}
	// Reading another owner cannot return this workflow, even on the same SQL
	// node. The API only receives the explicit owner/id pair and workload TLS.
	missing := archiveOwner(t, catalog, "shard-b")
	ref := workflow.Reference{OwnerID: missing.ID, ID: record.ID}
	if value, err := repositories.Owner.Workflow(ctx, ref); err == nil || value.ID != "" {
		t.Fatal("foreign workflow escaped factory", err)
	}
	t.Log("Actual Archives API/worker completed export, streamed original and ZIP bytes, passed native parser isolation and reentrant mTLS proofs; peers are controlled, not the full product/S3 journey")
}
