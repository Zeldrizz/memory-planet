package journal

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func operatorFront(t *testing.T, ca testkit.Authority, backend Backend) (privacysink.Client, *http.Client) {
	t.Helper()
	serverTLS, err := identitytls.Server(ca.Issue(t, "privacy-journal"))
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewUnstartedServer(Handler(slog.New(slog.DiscardHandler), backend))
	front.TLS = serverTLS
	front.StartTLS()
	t.Cleanup(front.Close)
	clientTLS, err := identitytls.Client(ca.Issue(t, "operator"), "privacy-journal")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(clientTLS)
	t.Cleanup(client.CloseIdleConnections)
	return privacysink.Client{Endpoint: front.URL, HTTP: client}, client
}

func TestActualPagedCoordinatorKeepsCutAndRejectsBadQueries(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	events := appendSnapshotFixtures(t, first.store, 7)
	for i := len(events) - 1; i >= 0; i-- {
		if _, err := second.store.Append(events[i]); err != nil {
			t.Fatal(err)
		}
	}
	coordinator := replicated(t, ca, first, second)
	client, httpClient := operatorFront(t, ca, coordinator)
	captured, err := client.Manifest(t.Context())
	if err != nil {
		t.Fatal("actual paged mTLS capture failed", err)
	}
	defer captured.Close()
	if captured.Summary().Count != 7 {
		t.Fatal(captured.Summary())
	}
	response, err := httpClient.Get(client.Endpoint + "/internal/v1/manifest?limit=2")
	if err != nil {
		t.Fatal(err)
	}
	var page wire.ManifestPage
	if json.NewDecoder(response.Body).Decode(&page) != nil || response.StatusCode != 200 {
		response.Body.Close()
		t.Fatal("first page unavailable")
	}
	response.Body.Close()
	var verifier wire.ManifestVerifier
	if err := verifier.Add(page); err != nil {
		t.Fatal(err)
	}
	cursor := *page.NextCursor
	if _, err := coordinator.Append(t.Context(), fixture()); err != nil {
		t.Fatal(err)
	}
	for page.NextCursor != nil {
		response, err := httpClient.Get(client.Endpoint + "/internal/v1/manifest?limit=2&cursor=" + url.QueryEscape(*page.NextCursor))
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != 200 || json.NewDecoder(response.Body).Decode(&page) != nil {
			response.Body.Close()
			t.Fatal("continuation failed")
		}
		response.Body.Close()
		if err := verifier.Add(page); err != nil {
			t.Fatal(err)
		}
	}
	if summary, err := verifier.Summary(); err != nil || summary.Count != 7 {
		t.Fatal("continuation admitted the new tail", summary, err)
	}
	if current, err := client.WalkManifest(t.Context(), nil); err != nil || current.Count != 8 || current.Digest == captured.Summary().Digest {
		t.Fatal("fresh read omitted tail", current, err)
	}
	for _, query := range []string{"limit=0", "limit=1025", "limit=2&limit=3", "limit=bad", "unknown=value", "cursor=forged", "cursor=" + url.QueryEscape(cursor+"x")} {
		response, err := httpClient.Get(client.Endpoint + "/internal/v1/manifest?" + query)
		if err != nil {
			t.Fatal(err)
		}
		var problem struct {
			Code      string `json:"code"`
			RequestID string `json:"request_id"`
		}
		decodeErr := json.NewDecoder(response.Body).Decode(&problem)
		response.Body.Close()
		if response.StatusCode != 400 || response.Header.Get("Content-Type") != "application/problem+json" || decodeErr != nil || problem.Code != "invalid_request" || problem.RequestID == "" {
			t.Fatal("bad query did not match Problem contract", query, response.StatusCode, decodeErr)
		}
	}
	// An extra valid event on only one disk cannot be hidden behind the shorter
	// replica's previously published snapshot.
	if _, err := first.store.Append(fixture()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Manifest(t.Context()); err == nil {
		t.Fatal("divergent current cuts were combined")
	}
}

func TestBothCachedPagesStillRequireCompleteRootVerification(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	coordinator := replicated(t, ca, first, second)
	for range 4 {
		if _, err := coordinator.Append(t.Context(), fixture()); err != nil {
			t.Fatal(err)
		}
	}
	client, _ := operatorFront(t, ca, coordinator)
	before, err := client.WalkManifest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, peer := range []*diskReplica{first, second} {
		path := snapshotFilename(peer.directory, before.SnapshotID, "bin")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 1
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if captured, err := client.Manifest(t.Context()); err == nil || captured != nil {
		t.Fatal("equal but corrupted copies passed the root check", err)
	}
}

func TestPublisherOutlivesReaderButIsJoinedOnStoreClose(t *testing.T) {
	store, directory := openSnapshotStore(t)
	appendSnapshotFixtures(t, store, 17)
	publication, err := store.requestSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := store.Page(ctx, "", 2); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled reader succeeded", err)
	}
	select {
	case <-publication.done:
	case <-time.After(10 * time.Second):
		t.Fatal("detached publisher did not finish")
	}
	if publication.err != nil {
		t.Fatal("reader canceled the shared publication", publication.err)
	}
	if page, err := store.Page(t.Context(), "", 2); err != nil || page.Count != 17 {
		t.Fatal(page, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(directory)
	if err != nil {
		t.Fatal("publisher retained the writer lease", err)
	}
	defer restarted.Close()
	if page, err := restarted.Page(t.Context(), "", 2); err != nil || page.Count != 17 {
		t.Fatal(page, err)
	}
	// Concurrent close must either cancel a newly requested publication or join
	// its completed result before allowing another process to take this volume.
	for range 8 {
		current, path := openSnapshotStore(t)
		publication, err := current.requestSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if err := current.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-publication.done:
		default:
			t.Fatal("close left a publisher running")
		}
		reopened, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		reopened.Close()
	}
}

func TestManifestRequestHeaderRejectsNonCanonicalIdentity(t *testing.T) {
	ca := testkit.CA(t)
	coordinator := replicated(t, ca, disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", ""))
	client, httpClient := operatorFront(t, ca, coordinator)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, client.Endpoint+"/internal/v1/manifest", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set(wire.ManifestRequestHeader, "not-a-uuid")
	response, err := httpClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatal("invalid manifest attempt accepted", response.StatusCode)
	}
}
