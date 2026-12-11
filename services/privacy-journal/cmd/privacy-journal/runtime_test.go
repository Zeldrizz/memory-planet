package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func runtimeAddresses(t *testing.T) (string, string) {
	t.Helper()
	api, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	health, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer health.Close()
	return api.Addr().String(), health.Addr().String()
}

func awaitRuntime(t *testing.T, address string, result <-chan error) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	client := &http.Client{Timeout: 200 * time.Millisecond}
	defer client.CloseIdleConnections()
	for {
		select {
		case err := <-result:
			t.Fatal("replica exited before readiness", err)
		case <-deadline.C:
			t.Fatal("replica failed to become ready")
		case <-poll.C:
			response, err := client.Get("http://" + address + "/health/ready")
			if err == nil {
				response.Body.Close()
				if response.StatusCode == http.StatusNoContent {
					return
				}
			}
		}
	}
}

func TestReplicaRuntimeAuthenticatesCoordinatorAndPreservesDataAcrossRestart(t *testing.T) {
	ca := testkit.CA(t)
	files := ca.Issue(t, "journal-replica-ru-6")
	t.Setenv("MP_JOURNAL_MODE", "replica")
	t.Setenv("MP_JOURNAL_DIR", filepath.Join(t.TempDir(), "records"))
	t.Setenv("MP_JOURNAL_REPLICAS_FILE", "")
	t.Setenv("MP_JOURNAL_WITNESS_FILE", "")
	t.Setenv("MP_TLS_CERT_FILE", files.Certificate)
	t.Setenv("MP_TLS_KEY_FILE", files.Key)
	t.Setenv("MP_TLS_CA_FILE", files.CA)
	client := func(identity string) *http.Client {
		config, err := identitytls.Client(ca.Issue(t, identity), "journal-replica-ru-6")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(config)
		t.Cleanup(client.CloseIdleConnections)
		return client
	}
	coordinator, producer := client("privacy-journal"), client("memories")
	event := wire.Envelope{ID: uuid.NewString(), KeyID: "test-key", Digest: wire.HexHash([]byte("restriction")),
		Ciphertext: make([]byte, 32), SchemaVersion: 2, Producer: "memories"}
	raw, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var receipt wire.Receipt
	for generation := range 2 {
		api, health := runtimeAddresses(t)
		t.Setenv("MP_LISTEN", api)
		t.Setenv("MP_DIAGNOSTICS_ADDR", health)
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- run(ctx, logger) }()
		stop := sync.OnceFunc(func() {
			cancel()
			if err := waitStartup(t, result); err != nil {
				t.Error("replica shutdown", err)
			}
		})
		t.Cleanup(stop)
		awaitRuntime(t, health, result)
		diagnosticStatus(t, health, "/health/live", 204)
		path := "https://" + api + "/replica/v1/events/" + event.ID

		request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := coordinator.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var actual struct {
			wire.Receipt
			Digest string `json:"digest"`
		}
		decode := json.NewDecoder(response.Body).Decode(&actual)
		response.Body.Close()
		if response.StatusCode != 200 || decode != nil || actual.ID != event.ID || actual.Reference != wire.HexHash(raw) || actual.Digest != actual.Reference {
			t.Fatalf("generation %d: durable receipt rejected: status %d, %v", generation, response.StatusCode, decode)
		}
		if generation == 0 {
			receipt = actual.Receipt
		} else if receipt != actual.Receipt {
			t.Fatal("restart changed an acknowledged receipt")
		}
		response, err = coordinator.Get(path)
		if err != nil {
			t.Fatal(err)
		}
		read, err := io.ReadAll(io.LimitReader(response.Body, int64(len(raw)+1)))
		response.Body.Close()
		if err != nil || response.StatusCode != 200 || !bytes.Equal(raw, bytes.TrimSpace(read)) {
			t.Fatal("replica read changed encrypted bytes", err)
		}
		response, err = producer.Get(path)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Fatal("producer bypassed the coordinator")
		}
		stop()
	}
}
