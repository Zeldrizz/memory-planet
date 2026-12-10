package publicapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOldUnauthorizedReplyCannotInvalidateRenewedSession(t *testing.T) {
	var logins atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	var finish sync.Once
	unblock := func() { finish.Do(func() { close(release) }) }
	defer unblock()
	server := secureServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/auth/login" {
			generation := logins.Add(1)
			http.SetCookie(w, &http.Cookie{Name: "__Host-mp_session", Value: fmt.Sprint(generation),
				Secure: true, HttpOnly: true, Path: "/"})
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(Session{User: User{ID: actor, State: "ACTIVE"},
				CSRF: fmt.Sprint(generation), Expires: time.Now().Add(time.Hour)})
			return
		}
		cookie, err := r.Cookie("__Host-mp_session")
		if err != nil {
			t.Error("missing session cookie")
			w.WriteHeader(401)
			return
		}
		if cookie.Value == "1" {
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
			}
			w.WriteHeader(401)
			return
		}
		if cookie.Value != "2" {
			t.Error("unexpected session generation")
		}
		w.WriteHeader(200)
	})
	client, err := New(Options{Origin: server.URL, Roots: roots(server), Credentials: credentials()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := client.JSON(ctx, "GET", "/api/v1/memories", nil, nil, Call{}); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("old request did not start")
	}
	client.mu.Lock()
	client.session.Expires = time.Time{}
	client.mu.Unlock()
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	unblock()
	select {
	case err = <-done:
		requireKind(t, err, Status)
	case <-ctx.Done():
		t.Fatal("old reply did not complete")
	}
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	if logins.Load() != 2 {
		t.Fatal("old reply invalidated a new session", logins.Load())
	}
	if _, err = client.JSON(ctx, "GET", "/api/v1/memories", nil, nil, Call{}); err != nil {
		t.Fatal("renewed client cannot make a protected request", err)
	}
}
