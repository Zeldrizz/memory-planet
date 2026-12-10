package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/journey-prober/internal/archive"
	"memoryplanet/platform/journey"
)

func newBackup(c Config, f Fixture) (*archive.Store, error) {
	if c.Backup == nil {
		return nil, nil
	}
	if f.Validate() != nil || f.Baseline.OwnerID != c.Owner.UserID || f.Mutations.ReaderID != c.Reader.UserID {
		return nil, ErrConfig
	}
	roots, err := roots(c.CAFile)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(struct {
		Origin  string
		Fixture Fixture
	}{c.Origin, f})
	if err != nil {
		return nil, ErrConfig
	}
	hash := sha256.Sum256(raw)
	return archive.New(*c.Backup, hex.EncodeToString(hash[:]), roots)
}

func RestoreAnnual(ctx context.Context, c Config, f Fixture, key, destination string) error {
	store, err := newBackup(c, f)
	if err != nil {
		return err
	}
	if store == nil {
		return ErrConfig
	}
	defer store.Close()
	return store.Restore(ctx, key, destination)
}

// One bounded transfer per hour and on process start. The calendar read
// transaction ends before network I/O; backup failures do not pause journeys.
func backupLoop(ctx context.Context, store *archive.Store, ledger *journey.Ledger, registry *prometheus.Registry, log *slog.Logger) {
	configured := prometheus.NewGauge(prometheus.GaugeOpts{Name: "memoryplanet_journey_backup_configured", Help: "Whether independent annual-history backup is configured."})
	last := prometheus.NewGauge(prometheus.GaugeOpts{Name: "memoryplanet_journey_backup_timestamp_seconds", Help: "Last successful independent annual-history backup."})
	failures := prometheus.NewCounter(prometheus.CounterOpts{Name: "memoryplanet_journey_backup_failures_total", Help: "Failed bounded annual-history backup attempts."})
	registry.MustRegister(configured, last, failures)
	if store == nil {
		return
	}
	configured.Set(1)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		raw, err := ledger.Export()
		if err == nil {
			request, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, err = store.Save(request, raw)
			cancel()
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			failures.Inc()
			log.Error("annual history backup failed")
		} else {
			last.SetToCurrentTime()
		}
		timer.Reset(time.Hour)
	}
}
