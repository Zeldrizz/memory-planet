package application

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/journey-prober/internal/archive"
	"memoryplanet/platform/journey"
)

func TestBackupLoopPublishesHealthAndStops(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" {
			t.Error("unexpected backup request")
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"snapshot"`)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	store, err := archive.New(archive.Config{Endpoint: server.URL, Region: "test", Bucket: "backups", AccessKey: "key", SecretKey: "private", PathStyle: true}, strings.Repeat("a", 64), roots)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ledger, err := journey.Open(filepath.Join(t.TempDir(), "annual.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	registry := prometheus.NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		backupLoop(ctx, store, ledger, registry, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	observed := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		metrics, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, metric := range metrics {
			if metric.GetName() == "memoryplanet_journey_backup_timestamp_seconds" && len(metric.Metric) == 1 && metric.Metric[0].GetGauge().GetValue() > 0 {
				observed = true
			}
		}
		if observed {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !observed {
		t.Fatal("background backup did not publish its result")
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("backup did not stop")
	}
}
