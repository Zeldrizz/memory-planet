package telemetry

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// ObserveDatabase registers one process-owned pool. The exporter uses the same
// limited credentials as the process; it never connects to a foreign database.
func (m *Metrics) ObserveDatabase(pool *pgxpool.Pool) {
	m.Registry.MustRegister(&databaseCollector{pool: pool})
}

type databaseCollector struct{ pool *pgxpool.Pool }
type sample struct {
	name, help string
	value      float64
}

func (*databaseCollector) Describe(chan<- *prometheus.Desc) {} // values share no dynamic labels
func (c *databaseCollector) Collect(ch chan<- prometheus.Metric) {
	stats := c.pool.Stat()
	values := []sample{
		{"database_connections", "Current connections in this process pool.", float64(stats.TotalConns())},
		{
			"database_connections_used",
			"Acquired connections in this process pool.",
			float64(stats.AcquiredConns()),
		},
		{"database_connections_limit", "Configured pool connection limit.", float64(stats.MaxConns())},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var pending, age, quarantined, rejected float64
	err := c.pool.QueryRow(ctx, `SELECT
  (SELECT count(*) FROM runtime.outbox WHERE dispatched_at IS NULL),
  (SELECT coalesce(greatest(extract(epoch FROM clock_timestamp()-min(created_at)),0),0) FROM runtime.outbox WHERE dispatched_at IS NULL),
  (SELECT count(*) FROM runtime.quarantine WHERE resolved_at IS NULL),
  (SELECT count(*) FROM runtime.rejected_messages)`).Scan(&pending, &age, &quarantined, &rejected)
	ok := float64(0)
	if err == nil {
		ok = 1
		values = append(values,
			sample{"outbox_pending", "Undispatched durable events.", pending},
			sample{"outbox_oldest_seconds", "Age of the oldest undispatched event.", age},
			sample{"quarantined_events", "Unresolved quarantined events.", quarantined},
			sample{"rejected_messages", "Retained unprocessable broker messages.", rejected},
		)
	}
	values = append(
		values,
		sample{"database_scrape_success", "One when private event queue diagnostics succeeded.", ok},
	)
	for _, value := range values {
		ch <- prometheus.MustNewConstMetric(prometheus.NewDesc("memoryplanet_service_"+value.name, value.help, nil, nil), prometheus.GaugeValue, value.value)
	}
}
