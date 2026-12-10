package journal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type diskReplica struct {
	configuration ReplicaConfig
	directory     string
	store         *Store
	server        *httptest.Server
	unavailable   atomic.Bool
	dropReply     atomic.Bool
	wrongReceipt  atomic.Bool
	hold          atomic.Bool
}

func disk(t *testing.T, ca testkit.Authority, region, directory string) *diskReplica {
	t.Helper()
	if directory == "" {
		directory = filepath.Join(t.TempDir(), "journal")
	}
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	replica := &diskReplica{directory: directory, store: store}
	next := ReplicaHandler(slog.New(slog.DiscardHandler), store)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if replica.unavailable.Load() {
			http.Error(w, "unavailable", 503)
			return
		}
		if replica.hold.Load() {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(time.Second):
				http.Error(w, "timed out", 503)
				return
			}
		}
		if r.Method == http.MethodPut && (replica.dropReply.Load() || replica.wrongReceipt.Load()) {
			recorder := httptest.NewRecorder()
			next.ServeHTTP(recorder, r)
			if recorder.Code != http.StatusOK {
				w.WriteHeader(recorder.Code)
				return
			}
			if replica.dropReply.Load() {
				http.Error(w, "reply lost after durable append", 503)
				return
			}
			var response map[string]any
			if json.Unmarshal(recorder.Body.Bytes(), &response) != nil {
				t.Error("replica did not encode its receipt")
				w.WriteHeader(503)
				return
			}
			response["reference"] = strings.Repeat("f", 64)
			_ = servicehttp.JSON(w, 200, response)
			return
		}
		next.ServeHTTP(w, r)
	})
	serverTLS, err := identitytls.Server(ca.Issue(t, "journal-replica-"+region))
	if err != nil {
		t.Fatal(err)
	}
	replica.server = httptest.NewUnstartedServer(handler)
	replica.server.TLS = serverTLS
	replica.server.Config.ErrorLog = log.New(io.Discard, "", 0)
	replica.server.StartTLS()
	replica.configuration = ReplicaConfig{Region: region, Identity: "journal-replica-" + region, Endpoint: replica.server.URL}
	t.Cleanup(func() { replica.server.Close(); _ = replica.store.Close() })
	return replica
}

func replicated(t *testing.T, ca testkit.Authority, first, second *diskReplica) *Replicated {
	t.Helper()
	out, err := newReplicated(ReplicatedConfig{Replicas: []ReplicaConfig{first.configuration, second.configuration}}, ca.Issue(t, "privacy-journal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.Close() })
	return out
}

func TestReplicatedAppendRetryAndRestart(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	event := fixture()
	second.unavailable.Store(true)
	if receipt, err := coordinator.Append(t.Context(), event); err == nil || receipt != (Receipt{}) {
		t.Fatal("one-copy write received a final receipt")
	}
	if _, _, err := first.store.Read(event.ID); err != nil {
		t.Fatal("successful regional branch did not persist its envelope", err)
	}
	if _, _, err := second.store.Read(event.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("unavailable region unexpectedly persisted an envelope", err)
	}
	if _, _, err := coordinator.Read(t.Context(), event.ID); err == nil {
		t.Fatal("partial append was exposed as a complete event")
	}
	if _, err := coordinator.Page(t.Context(), "", wire.MaxManifestPage); err == nil {
		t.Fatal("partial replica was hidden by a shorter manifest")
	}
	if err := coordinator.Ready(t.Context()); err == nil {
		t.Fatal("one-copy backend remained ready")
	}
	second.unavailable.Store(false)
	receipt, err := coordinator.Append(t.Context(), event)
	if err != nil {
		t.Fatal(err)
	}
	for _, peer := range []*diskReplica{first, second} {
		raw, found, err := peer.store.Read(event.ID)
		if err != nil || found.ID != event.ID || wire.HexHash(raw) != receipt.Reference {
			t.Fatal("final receipt lacks its exact durable copy", err)
		}
	}
	if err := coordinator.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	before, err := coordinator.Page(t.Context(), "", wire.MaxManifestPage)
	if err != nil || before.Count != 1 {
		t.Fatal("complete manifest unavailable", err)
	}
	for _, peer := range []*diskReplica{first, second} {
		peer.server.Close()
		if err := peer.store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	firstRestart := disk(t, ca, "ru-6", first.directory)
	secondRestart := disk(t, ca, "ru-1", second.directory)
	restarted := replicated(t, ca, firstRestart, secondRestart)
	after, err := restarted.Append(t.Context(), event)
	if err != nil || after != receipt {
		t.Fatal("restart changed the immutable receipt", err)
	}
	manifest, err := restarted.Page(t.Context(), "", wire.MaxManifestPage)
	if err != nil || manifest.Digest != before.Digest || manifest.Count != 1 {
		t.Fatal("restart duplicated or lost the journal", err)
	}
}

func TestMixedLegacyAndPrefixedReplicasKeepTheSameReceipt(t *testing.T) {
	ca := testkit.CA(t)
	legacyDirectory := privateJournalDirectory(t)
	event := fixture()
	raw, expected := writeLegacyJournal(t, legacyDirectory, event)
	first := disk(t, ca, "ru-6", legacyDirectory)
	second := disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	receipt, err := coordinator.Append(t.Context(), event)
	if err != nil || receipt != expected {
		t.Fatal("replica format changed the immutable receipt", err)
	}
	data, _, err := coordinator.Read(t.Context(), event.ID)
	if err != nil || !bytes.Equal(data, raw) {
		t.Fatal("mixed layouts changed encrypted bytes", err)
	}
	manifest, err := coordinator.Page(t.Context(), "", wire.MaxManifestPage)
	if err != nil || manifest.Count != 1 || manifest.Items[0].Receipt != expected {
		t.Fatal("mixed layouts produced inconsistent history", err)
	}
	if _, err = os.Stat(filepath.Join(legacyDirectory, event.ID+".json")); err != nil {
		t.Fatal("migration moved the original legacy file", err)
	}
	if _, err = os.Stat(second.store.eventPath(event.ID, prefixedFile)); err != nil {
		t.Fatal("new replica did not use the bounded prefix layout", err)
	}
}

func TestLostReplyAndConflictCannotBecomeFalseSuccess(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	event := fixture()
	second.dropReply.Store(true)
	if _, err := coordinator.Append(t.Context(), event); err == nil {
		t.Fatal("lost regional receipt was acknowledged")
	}
	for _, peer := range []*diskReplica{first, second} {
		if _, _, err := peer.store.Read(event.ID); err != nil {
			t.Fatal("fault was not after durable persistence", err)
		}
	}
	second.dropReply.Store(false)
	receipt, err := coordinator.Append(t.Context(), event)
	if err != nil {
		t.Fatal(err)
	}
	changed := event
	changed.Ciphertext = append([]byte(nil), event.Ciphertext...)
	changed.Ciphertext[0] = 42
	if _, err := coordinator.Append(t.Context(), changed); !errors.Is(err, ErrConflict) {
		t.Fatal("same ID with different bytes was accepted", err)
	}
	second.wrongReceipt.Store(true)
	if _, err := coordinator.Append(t.Context(), event); err == nil {
		t.Fatal("forged acknowledgement was accepted")
	}
	second.wrongReceipt.Store(false)
	if actual, err := coordinator.Append(t.Context(), event); err != nil || actual != receipt {
		t.Fatal("failed attempt modified the original receipt", err)
	}
}

func TestReplicaLossAndCorruptionFailClosed(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	event := fixture()
	if _, err := coordinator.Append(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second.store.eventPath(event.ID, prefixedFile), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := coordinator.Read(t.Context(), event.ID); err == nil {
		t.Fatal("corrupt replica ignored")
	}
	if _, err := coordinator.Page(t.Context(), "", wire.MaxManifestPage); err == nil {
		t.Fatal("corrupt replica omitted from the manifest")
	}
	if _, err := coordinator.Append(t.Context(), event); err == nil {
		t.Fatal("corrupted event received a final receipt")
	}
	if _, _, err := first.store.Read(event.ID); err != nil {
		t.Fatal("corruption crossed to the healthy replica", err)
	}
}

func TestIndependentlyValidButDivergentCopiesAreRejected(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	event := fixture()
	changed := event
	changed.Ciphertext = append([]byte(nil), event.Ciphertext...)
	changed.Ciphertext[0] = 23
	if _, err := first.store.Append(event); err != nil {
		t.Fatal(err)
	}
	if _, err := second.store.Append(changed); err != nil {
		t.Fatal(err)
	}
	coordinator := replicated(t, ca, first, second)
	if _, _, err := coordinator.Read(t.Context(), event.ID); !errors.Is(err, ErrCorrupt) {
		t.Fatal("valid but disagreeing copies were combined", err)
	}
	if _, err := coordinator.Page(t.Context(), "", wire.MaxManifestPage); !errors.Is(err, ErrCorrupt) {
		t.Fatal("valid but disagreeing histories were combined", err)
	}
	if _, err := coordinator.Append(t.Context(), event); !errors.Is(err, ErrConflict) {
		t.Fatal("a divergent copy was silently replaced", err)
	}
}

func TestProducerAndReplicaTrustBoundaries(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	config, err := identitytls.Server(ca.Issue(t, "privacy-journal"))
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewUnstartedServer(Handler(slog.New(slog.DiscardHandler), coordinator))
	front.TLS = config
	front.StartTLS()
	t.Cleanup(front.Close)
	clientTLS, err := identitytls.Client(ca.Issue(t, "memories"), "privacy-journal")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(clientTLS)
	t.Cleanup(client.CloseIdleConnections)
	event := fixture()
	send := func(origin, path string, expected int) {
		t.Helper()
		raw, _ := event.Encode()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, origin+path+event.ID, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != expected {
			t.Fatalf("status %d, want %d", response.StatusCode, expected)
		}
	}
	send(front.URL, "/internal/v1/events/", 200)
	event.ID = fixture().ID
	event.Producer = "identity"
	send(front.URL, "/internal/v1/events/", 403)
	replicaTLS, err := identitytls.Client(ca.Issue(t, "memories"), first.configuration.Identity)
	if err != nil {
		t.Fatal(err)
	}
	replicaClient := servicehttp.Client(replicaTLS)
	t.Cleanup(replicaClient.CloseIdleConnections)
	raw, _ := event.Encode()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, first.server.URL+"/replica/v1/events/"+event.ID, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	response, err := replicaClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 403 {
		t.Fatal("producer bypassed the two-copy coordinator")
	}
	if _, _, err := first.store.Read(event.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("forged producer touched a replica", err)
	}
}

func TestParallelRequestsAndCancellation(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	event := fixture()
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			if _, err := coordinator.Append(t.Context(), event); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	manifest, err := coordinator.Page(t.Context(), "", wire.MaxManifestPage)
	if err != nil || manifest.Count != 1 {
		t.Fatal("concurrent retries duplicated the event", err)
	}
	second.hold.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := coordinator.Append(ctx, fixture()); err == nil {
		t.Fatal("canceled operation was acknowledged")
	}
	if time.Since(started) > time.Second {
		t.Fatal("caller cancellation did not bound the remote branch")
	}
	ctx, cancel = context.WithCancel(t.Context())
	cancel()
	if _, err := coordinator.Append(ctx, fixture()); !errors.Is(err, context.Canceled) {
		t.Fatal("pre-canceled operation accepted", err)
	}
}

func TestReplicaConfigurationRejectsAmbiguousIdentity(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	original := ReplicatedConfig{Replicas: []ReplicaConfig{first.configuration, second.configuration}}
	tests := []struct {
		name   string
		change func(*ReplicatedConfig)
	}{
		{"one replica", func(c *ReplicatedConfig) { c.Replicas = c.Replicas[:1] }},
		{"same region", func(c *ReplicatedConfig) { c.Replicas[1].Region = c.Replicas[0].Region }},
		{"same identity", func(c *ReplicatedConfig) { c.Replicas[1].Identity = c.Replicas[0].Identity }},
		{"same origin", func(c *ReplicatedConfig) { c.Replicas[1].Endpoint = c.Replicas[0].Endpoint }},
		{"plain HTTP", func(c *ReplicatedConfig) { c.Replicas[1].Endpoint = "http://127.0.0.1" }},
		{"credential URL", func(c *ReplicatedConfig) { c.Replicas[1].Endpoint = "https://user:pass@127.0.0.1" }},
		{"wrong role", func(c *ReplicatedConfig) { c.Replicas[1].Identity = "memories" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			configuration := ReplicatedConfig{Replicas: append([]ReplicaConfig(nil), original.Replicas...)}
			test.change(&configuration)
			if backend, err := newReplicated(configuration, ca.Issue(t, "privacy-journal")); err == nil {
				_ = backend.Close()
				t.Fatal("ambiguous configuration accepted")
			}
		})
	}
}

func TestPeerWorkloadIdentityAndClientRoleAreVerified(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	configuration := ReplicatedConfig{Replicas: []ReplicaConfig{first.configuration, second.configuration}}
	unauthorized, err := newReplicated(configuration, ca.Issue(t, "memories"))
	if err != nil {
		t.Fatal(err)
	}
	defer unauthorized.Close()
	if _, err := unauthorized.Append(t.Context(), fixture()); err == nil {
		t.Fatal("wrong coordinator client role was accepted")
	}
	for _, peer := range []*diskReplica{first, second} {
		manifest, err := peer.store.Manifest()
		if err != nil || manifest.Count != 0 {
			t.Fatal("unauthorized peer changed storage", err)
		}
	}
	wrongTLS, err := identitytls.Server(ca.Issue(t, "journal-replica-ru-6"))
	if err != nil {
		t.Fatal(err)
	}
	wrongServer := httptest.NewUnstartedServer(ReplicaHandler(slog.New(slog.DiscardHandler), second.store))
	wrongServer.Config.ErrorLog = log.New(io.Discard, "", 0)
	wrongServer.TLS = wrongTLS
	wrongServer.StartTLS()
	defer wrongServer.Close()
	configuration.Replicas[1].Endpoint = wrongServer.URL
	coordinator, err := newReplicated(configuration, ca.Issue(t, "privacy-journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer coordinator.Close()
	if _, err := coordinator.Append(t.Context(), fixture()); err == nil {
		t.Fatal("wrong regional server identity was accepted")
	}
}

func TestReplicaConfigFileIsStrictAndBounded(t *testing.T) {
	ca := testkit.CA(t)
	files := ca.Issue(t, "privacy-journal")
	valid := `{"replicas":[{"region":"ru-6","identity":"journal-replica-ru-6","endpoint":"https://127.0.0.1:10001"},{"region":"ru-1","identity":"journal-replica-ru-1","endpoint":"https://127.0.0.1:10002"}]}`
	for _, text := range []string{"", valid + "{}", strings.Replace(valid, "replicas", "replica_typo", 1), valid + strings.Repeat(" ", 64<<10)} {
		path := filepath.Join(t.TempDir(), "replicas.json")
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		if backend, err := OpenReplicated(path, files); err == nil {
			backend.Close()
			t.Fatal("invalid replica configuration accepted")
		}
	}
}
