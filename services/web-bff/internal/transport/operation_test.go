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
