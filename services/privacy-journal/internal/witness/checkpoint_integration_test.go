//go:build integration

package witness

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	wire "memoryplanet/contracts/privacy"
)

func appendCheckpointEvents(t *testing.T, ledger *Ledger, count int) {
	t.Helper()
	for range count {
		if _, err := ledger.Append(t.Context(), testEnvelope()); err != nil {
			t.Fatal(err)
		}
	}
}

func removeCoveredNodes(t *testing.T, ledger *Ledger, heads []Head) {
	t.Helper()
	for partition, head := range heads {
		tail, epoch := head.Tail, head.Epoch
		for sequence := head.Sequence; sequence > 0; sequence-- {
			entry, err := ledger.readNode(t.Context(), tail, partition, sequence, epoch)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.objects.client.DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(ledger.config.Bucket), Key: aws.String(ledger.objects.prefix + "nodes/" + tail[:2] + "/" + tail)}); err != nil {
				t.Fatal(err)
			}
			tail, epoch = entry.Previous, entry.Epoch
		}
	}
}

func TestNativeCheckpointLoadsCompactPrefixAndOnlyReadsNewTail(t *testing.T) {
	ledger, _ := nativeLedger(t)
	ctx := t.Context()
	appendCheckpointEvents(t, ledger, 7)
	first, err := ledger.publishCheckpoint(ctx, 2)
	if err != nil || first.Summary.Count != 7 {
		t.Fatal("compact checkpoint publication failed", first, err)
	}
	descriptor, err := ledger.readCheckpoint(ctx, first.Reference)
	if err != nil || len(descriptor.Chunks) != 4 {
		t.Fatal("checkpoint did not cross chunk boundaries", err)
	}
	if replay, err := ledger.Checkpoint(ctx); err != nil || replay != first {
		t.Fatal("unchanged checkpoint replay changed identity", replay, err)
	}
	savedHeads := append([]Head(nil), descriptor.Heads...)
	// Fault injection proves the production reader is not walking covered nodes.
	// Real storage policies retain them until an independently approved GC cut.
	removeCoveredNodes(t, ledger, savedHeads)
	appendCheckpointEvents(t, ledger, 3)
	heads, _, err := ledger.Heads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := ledger.Summary(ctx, heads)
	if err != nil || summary.Count != 10 {
		t.Fatal("compact prefix plus committed tail lost receipts", summary, err)
	}
	second, err := ledger.Checkpoint(ctx)
	if err != nil || second.Summary != summary || second.Reference == first.Reference {
		t.Fatal("next checkpoint did not advance", second, err)
	}
	// An older fixed cut selects the immutable parent checkpoint, not a future
	// prefix and not missing individual nodes from before that checkpoint.
	historical, err := ledger.Summary(ctx, savedHeads)
	if err != nil || historical != first.Summary {
		t.Fatal("historical cut changed after checkpoint advanced", historical, err)
	}
	reordered := descriptor
	reordered.Chunks = append([]checkpointChunk(nil), descriptor.Chunks...)
	reordered.Chunks[0], reordered.Chunks[1] = reordered.Chunks[1], reordered.Chunks[0]
	index, err := newReceiptIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	if err := ledger.loadCheckpoint(ctx, index, reordered); !errors.Is(err, ErrCorrupt) {
		t.Fatal("cross-chunk UUID disorder accepted", err)
	}
}

func TestNativeCheckpointFailureCannotPublishPartialCoverage(t *testing.T) {
	ledger, _ := nativeLedger(t)
	ctx := t.Context()
	appendCheckpointEvents(t, ledger, 2)
	before, err := ledger.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	appendCheckpointEvents(t, ledger, 1)
	original := ledger.objects.recoveryHTTP.Transport
	t.Cleanup(func() {
		if transport, ok := original.(interface{ CloseIdleConnections() }); ok {
			transport.CloseIdleConnections()
		}
	})
	var fail atomic.Bool
	fail.Store(true)
	ledger.objects.recoveryHTTP.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if fail.Load() && request.Method == "PUT" && strings.Contains(request.URL.Path, "/checkpoints/") {
			return &http.Response{StatusCode: 503, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("<Error><Code>ServiceUnavailable</Code></Error>")), Request: request}, nil
		}
		return original.RoundTrip(request)
	})
	if receipt, err := ledger.Checkpoint(ctx); err == nil || receipt != (CheckpointReceipt{}) {
		t.Fatal("incomplete descriptor received a publication receipt", receipt, err)
	}
	control, _, err := ledger.readCatalogue(ctx)
	if err != nil || control.Checkpoint != before.Reference {
		t.Fatal("failed upload changed authoritative pointer", err)
	}
	heads, _, err := ledger.Heads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary, err := ledger.Summary(ctx, heads); err != nil || summary.Count != 3 {
		t.Fatal("failed checkpoint hid a previously acknowledged tail", summary, err)
	}
	fail.Store(false)
	if receipt, err := ledger.Checkpoint(ctx); err != nil || receipt.Summary.Count != 3 {
		t.Fatal("checkpoint retry did not recover", receipt, err)
	}
}

func TestNativeCheckpointMissingOrCorruptObjectsNeverBecomeEmptyHistory(t *testing.T) {
	for _, damage := range []string{"descriptor-missing", "chunk-missing", "chunk-corrupt"} {
		t.Run(damage, func(t *testing.T) {
			ledger, _ := nativeLedger(t)
			appendCheckpointEvents(t, ledger, 3)
			receipt, err := ledger.Checkpoint(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			value, err := ledger.readCheckpoint(t.Context(), receipt.Reference)
			if err != nil {
				t.Fatal(err)
			}
			key := "checkpoint-chunks/" + value.Chunks[0].Hash
			if damage == "descriptor-missing" {
				key = "checkpoints/" + receipt.Reference
			}
			if damage == "chunk-corrupt" {
				_, err = ledger.objects.client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String(ledger.config.Bucket), Key: aws.String(ledger.objects.prefix + key), Body: bytes.NewReader([]byte("corrupt"))})
			} else {
				_, err = ledger.objects.client.DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(ledger.config.Bucket), Key: aws.String(ledger.objects.prefix + key)})
			}
			if err != nil {
				t.Fatal(err)
			}
			heads, _, err := ledger.Heads(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if summary, err := ledger.Summary(t.Context(), heads); err == nil || summary != (wire.ManifestSummary{}) {
				t.Fatal("damaged checkpoint silently fell back to another history", summary, err)
			}
		})
	}
}

func TestNativeCheckpointCatalogueCASRejectsConcurrentOlderPublication(t *testing.T) {
	ledger, config := nativeLedger(t)
	appendCheckpointEvents(t, ledger, 2)
	if _, err := ledger.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	appendCheckpointEvents(t, ledger, 1)
	original := ledger.objects.recoveryHTTP.Transport
	t.Cleanup(func() {
		if transport, ok := original.(interface{ CloseIdleConnections() }); ok {
			transport.CloseIdleConnections()
		}
	})
	entered, release := make(chan struct{}), make(chan struct{})
	var released sync.Once
	defer released.Do(func() { close(release) })
	var blocked atomic.Bool
	ledger.objects.recoveryHTTP.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == "PUT" && strings.HasSuffix(request.URL.Path, "/control/catalogue") && blocked.CompareAndSwap(false, true) {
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
	go func() { _, err := ledger.Checkpoint(t.Context()); result <- err }()
	select {
	case <-entered:
	case err := <-result:
		t.Fatal("older publication failed before CAS", err)
	case <-time.After(2 * time.Second):
		t.Fatal("checkpoint did not reach CAS")
	}
	appendCheckpointEvents(t, ledger, 1)
	peer, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	current, err := peer.Checkpoint(t.Context())
	if err != nil || current.Summary.Count != 4 {
		t.Fatal("newer publisher did not advance", current, err)
	}
	released.Do(func() { close(release) })
	if err := <-result; !errors.Is(err, ErrPrecondition) {
		t.Fatal("stale publisher replaced newer checkpoint", err)
	}
	control, _, err := ledger.readCatalogue(t.Context())
	if err != nil || control.Checkpoint != current.Reference {
		t.Fatal("newer authoritative pointer lost", err)
	}
}

func TestNativeCurrentHeadBarrierRejectsStaleGET(t *testing.T) {
	ledger, _ := nativeLedger(t)
	event := testEnvelope()
	partition := ledger.partition(event.ID)
	old, tag, err := ledger.objects.get(t.Context(), headKey(partition), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Append(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	original := ledger.objects.recoveryHTTP.Transport
	t.Cleanup(func() {
		if transport, ok := original.(interface{ CloseIdleConnections() }); ok {
			transport.CloseIdleConnections()
		}
	})
	var stale atomic.Bool
	ledger.objects.recoveryHTTP.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == "GET" && strings.HasSuffix(request.URL.Path, "/"+headKey(partition)) && stale.CompareAndSwap(false, true) {
			return &http.Response{StatusCode: 200, Header: http.Header{"Etag": []string{tag}}, Body: io.NopCloser(bytes.NewReader(old)), ContentLength: int64(len(old)), Request: request}, nil
		}
		return original.RoundTrip(request)
	})
	heads, _, err := ledger.Heads(context.Background())
	if err != nil || heads[partition].Sequence != 1 {
		t.Fatal("stale head passed conditional freshness barrier", heads, err)
	}
	if summary, err := ledger.Summary(t.Context(), heads); err != nil || summary.Count != 1 {
		t.Fatal("stale GET hid acknowledged event", summary, err)
	}
}

func TestNativeCheckpointCrossesReceiptBatchBoundary(t *testing.T) {
	ledger, _ := nativeLedger(t)
	appendCheckpointEvents(t, ledger, 1031)
	receipt, err := ledger.Checkpoint(t.Context())
	if err != nil || receipt.Summary.Count != 1031 {
		t.Fatal("batched checkpoint lost a boundary receipt", receipt, err)
	}
	descriptor, err := ledger.readCheckpoint(t.Context(), receipt.Reference)
	if err != nil {
		t.Fatal(err)
	}
	index, err := newReceiptIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	if err := ledger.loadCheckpoint(t.Context(), index, descriptor); err != nil {
		t.Fatal("cold load failed across index batch boundary", err)
	}
	summary, err := index.summary(t.Context())
	if err != nil || summary != receipt.Summary {
		t.Fatal("cold checkpoint root changed", summary, err)
	}
}

func TestNativeRecoveryRetriesReadsButLiveAppendHasOneAttempt(t *testing.T) {
	ledger, _ := nativeLedger(t)
	appendCheckpointEvents(t, ledger, 1)
	recovery := ledger.objects.recoveryHTTP.Transport
	live := ledger.objects.http.Transport
	t.Cleanup(func() {
		for _, transport := range []http.RoundTripper{recovery, live} {
			if closer, ok := transport.(interface{ CloseIdleConnections() }); ok {
				closer.CloseIdleConnections()
			}
		}
	})
	var reads, appends atomic.Int32
	unavailable := func(request *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 503, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("<Error><Code>ServiceUnavailable</Code></Error>")), Request: request}, nil
	}
	ledger.objects.recoveryHTTP.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == "GET" && strings.Contains(request.URL.Path, "/nodes/") && reads.Add(1) <= 2 {
			return unavailable(request)
		}
		return recovery.RoundTrip(request)
	})
	heads, _, err := ledger.Heads(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if summary, err := ledger.Summary(t.Context(), heads); err != nil || summary.Count != 1 || reads.Load() != 3 {
		t.Fatal("bounded recovery retry lost the current history", summary, reads.Load(), err)
	}
	ledger.objects.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method == "PUT" && strings.Contains(request.URL.Path, "/events/") {
			appends.Add(1)
			return unavailable(request)
		}
		return live.RoundTrip(request)
	})
	if receipt, err := ledger.Append(t.Context(), testEnvelope()); err == nil || receipt != (wire.Receipt{}) || appends.Load() != 1 {
		t.Fatal("live ACK retried beyond its short budget", receipt, appends.Load(), err)
	}
}

func TestNativeInitializeCannotAcceptAnExistingMissingHead(t *testing.T) {
	ledger, _ := nativeLedger(t)
	_, err := ledger.objects.client.DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(ledger.config.Bucket), Key: aws.String(ledger.objects.prefix + headKey(0))})
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Initialize(t.Context()); !errors.Is(err, ErrMissing) {
		t.Fatal("existing catalogue hid a missing head", err)
	}
}
