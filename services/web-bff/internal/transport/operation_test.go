package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestOperationUsesOnlyItsOwner(t *testing.T) {
	for _, owner := range []string{"identity", "memories", "media"} {
		for _, status := range []int{200, 404, 503} {
			t.Run(owner+"/"+http.StatusText(status), func(t *testing.T) {
				var calls atomic.Int32
				server := facade(t, func(actual string, w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					if actual != owner {
						t.Errorf("operation reached %s instead of %s", actual, owner)
					}
					path := "/internal/v1/public/api/v1/operations/" + actorID
					auth := "Bearer " + owner + "-proof"
					if owner == "identity" {
						path = "/internal/v1/operations/" + actorID
						auth = "Session browser-secret"
					}
					if r.URL.Path != path || r.Header.Get("Authorization") != auth {
						t.Error("incorrect owner path or authorization")
					}
					w.WriteHeader(status)
					if status != 200 {
						code := "dependency_unavailable"
						if status == 404 {
							code = "resource_not_found"
						}
						_ = json.NewEncoder(w).Encode(map[string]string{"code": code})
						return
					}
					_ = json.NewEncoder(w).Encode(operationStatus{OperationID: actorID, Owner: owner, PrivacyState: "DURABLE", Effective: true})
				})
				response := request(t, server, "GET", "/api/v1/operations/"+actorID+"?owner="+owner, "", nil)
				requireStatus(t, response, status)
				if calls.Load() != 1 {
					t.Fatalf("got %d operation calls", calls.Load())
				}
			})
		}
	}
}

func TestOperationRejectsAmbiguousOrUnknownOwner(t *testing.T) {
	for _, query := range []string{"", "owner=", "owner=discovery", "owner=https://evil.test", "owner=memories&owner=media"} {
		t.Run(query, func(t *testing.T) {
			server := facade(t, func(string, http.ResponseWriter, *http.Request) { t.Error("invalid operation owner reached a service") })
			requireStatus(t, request(t, server, "GET", "/api/v1/operations/"+actorID+"?"+query, "", nil), 400)
		})
	}
}

func TestOwnerlessOperationLookupHasBoundedCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name     string
		query    string
		statuses map[string]int
		want     int
		lookups  int32
	}{
		{
			name: "older link to Memories", statuses: map[string]int{"memories": 200},
			want: 200, lookups: 3,
		},
		{
			name: "older link to Identity", statuses: map[string]int{"identity": 200},
			want: 200, lookups: 3,
		},
		{
			name: "older link to Media", statuses: map[string]int{"media": 200},
			want: 200, lookups: 3,
		},
		{name: "unknown or invisible operation", want: 404, lookups: 3},
		{
			name:     "incomplete lookup with an earlier success",
			statuses: map[string]int{"identity": 200, "memories": 503}, want: 503, lookups: 2,
		},
		{
			name: "ambiguous owners", statuses: map[string]int{"identity": 200, "memories": 200},
			want: 503, lookups: 2,
		},
		{
			name: "current client still calls only its owner", query: "?owner=memories",
			statuses: map[string]int{"memories": 200}, want: 200, lookups: 1,
		},
		{name: "empty owner does not activate fallback", query: "?owner=", want: 400},
		{name: "unknown owner does not activate fallback", query: "?owner=archives", want: 400},
		{name: "repeated owner does not activate fallback", query: "?owner=memories&owner=media", want: 400},
		{name: "malformed query does not activate fallback", query: "?owner=%ZZ", want: 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				path := "/internal/v1/public/api/v1/operations/" + actorID
				auth := "Bearer " + owner + "-proof"
				if owner == "identity" {
					path = "/internal/v1/operations/" + actorID
					auth = "Session browser-secret"
				}
				if r.Method != http.MethodGet || r.URL.Path != path || r.Header.Get("Authorization") != auth {
					t.Error("operation status lost its original authorization boundary")
				}
				switch tc.statuses[owner] {
				case 200:
					_ = json.NewEncoder(w).Encode(operationStatus{OperationID: actorID, Owner: owner, PrivacyState: "DURABLE", Effective: true})
				case 503:
					w.WriteHeader(503)
					_ = json.NewEncoder(w).Encode(map[string]string{"code": "dependency_unavailable"})
				default:
					w.WriteHeader(404)
					_ = json.NewEncoder(w).Encode(map[string]string{"code": "resource_not_found"})
				}
			})
			server.Config.AllowOwnerlessOperationLookup = true
			response := request(t, server, "GET", "/api/v1/operations/"+actorID+tc.query, "", nil)
			requireStatus(t, response, tc.want)
			if calls.Load() != tc.lookups {
				t.Fatalf("operation lookups: got %d, want %d", calls.Load(), tc.lookups)
			}
			if tc.want == 200 {
				var status operationStatus
				if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil ||
					status.OperationID != actorID || tc.statuses[status.Owner] != 200 {
					t.Fatal("response does not identify the matching owner", err)
				}
			}
		})
	}
}

func TestOwnerlessOperationSharesOneDeadline(t *testing.T) {
	var lookups atomic.Int32
	server := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		if owner != "identity" {
			t.Error("lookup continued after an unavailable dependency")
			return
		}
		<-r.Context().Done()
	})
	server.Config.AllowOwnerlessOperationLookup = true
	start := time.Now()
	response := request(t, server, "GET", "/api/v1/operations/"+actorID, "", nil)
	requireStatus(t, response, 503)
	if lookups.Load() != 1 || time.Since(start) > 3*time.Second {
		t.Fatal("legacy lookup was not bounded by the common deadline")
	}
}

func TestOperationRejectsMismatchedReceipt(t *testing.T) {
	for _, result := range []operationStatus{
		{OperationID: actorID, Owner: "media", PrivacyState: "DURABLE", Effective: true},
		{OperationID: "22222222-2222-4222-8222-222222222222", Owner: "memories", PrivacyState: "DURABLE", Effective: true},
		{OperationID: actorID, Owner: "memories", PrivacyState: "UNKNOWN", Effective: true},
		{OperationID: actorID, Owner: "memories", PrivacyState: "DURABLE", Effective: false},
	} {
		server := facade(t, func(_ string, w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode(result) })
		requireStatus(t, request(t, server, "GET", "/api/v1/operations/"+actorID+"?owner=memories", "", nil), 503)
	}
}

func TestOperationCancellationDoesNotQueryAnotherOwner(t *testing.T) {
	entered := make(chan struct{})
	var calls atomic.Int32
	server := facade(t, func(owner string, _ http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if owner != "memories" {
			t.Error("unexpected fallback owner")
		}
		close(entered)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequest("GET", "http://app.test/api/v1/operations/"+actorID+"?owner=memories", nil).WithContext(ctx)
	req.AddCookie(&http.Cookie{Name: server.Config.CookieName, Value: "browser-secret"})
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { defer close(done); server.Handler().ServeHTTP(response, req) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("owner request did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("owner request ignored cancellation")
	}
	requireStatus(t, response, 503)
	if calls.Load() != 1 {
		t.Fatal("cancellation queried another owner")
	}
}
