//go:build integration

package witness

import (
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "memoryplanet/contracts/privacy"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNativeEpochSealDefeatsAlreadyPreparedAppend(t *testing.T) {
	ledger, _ := nativeLedger(t)
	original := ledger.objects.http.Transport
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	var paused atomic.Bool
	ledger.objects.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == "PUT" && strings.Contains(request.URL.Path, "/control/heads/") && request.Header.Get("If-Match") != "" && paused.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-request.Context().Done():
				return nil, request.Context().Err()
			}
		}
		return original.RoundTrip(request)
	})
	result := make(chan error, 1)
	go func() {
		receipt, err := ledger.Append(t.Context(), testEnvelope())
		if receipt != (wire.Receipt{}) {
			result <- ErrCorrupt
			return
		}
		result <- err
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatal("append failed before its conditional commit", err)
	case <-time.After(2 * time.Second):
		t.Fatal("append did not reach its conditional commit")
	}
	cut, err := ledger.CloseEpoch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	once.Do(func() { close(release) })
	if err := <-result; !errors.Is(err, ErrPrecondition) {
		t.Fatal("prepared old append bypassed closed head", err)
	}
	summary, err := ledger.Summary(t.Context(), cut.Heads)
	if err != nil || summary.Count != 0 {
		t.Fatal("uncommitted node entered the closed cut", summary, err)
	}
}
