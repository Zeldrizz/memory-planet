package servicehttp_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func TestShutdownDrainsAcceptedRequest(t *testing.T) {
	ca := testkit.CA(t)
	serverTLS, err := identitytls.Server(ca.Issue(t, "identity"))
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := identitytls.Client(ca.Issue(t, "web-bff"), "identity")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
			http.Error(w, "cancelled", 500)
		case <-release:
			w.WriteHeader(204)
		}
	})
	serverDone := make(chan error, 1)
	go func() { serverDone <- servicehttp.Serve(ctx, listener, handler, serverTLS) }()
	client := servicehttp.Client(clientTLS)
	defer client.CloseIdleConnections()
	client.Timeout = 5 * time.Second
	responseDone := make(chan error, 1)
	go func() {
		response, err := client.Get("https://" + listener.Addr().String())
		if err == nil {
			response.Body.Close()
			if response.StatusCode != 204 {
				t.Errorf("in-flight request status %d", response.StatusCode)
			}
		}
		responseDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not reached")
	}
	cancel()
	// Give Shutdown a chance to execute while the accepted request is in-flight.
	select {
	case err := <-responseDone:
		t.Fatalf("accepted request was aborted: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-responseDone; err != nil {
		t.Fatal(err)
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}
