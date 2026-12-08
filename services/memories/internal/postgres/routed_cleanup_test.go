//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"memoryplanet/platform/shards"
)

// A cancelled pgx call returns before its discarded connection finishes
// asynchronous cleanup. Keep that previous backend out of the next test's
// strict, global no-SQL-during-RPC observer. Active routing must already be zero;
// only pool destruction and server cleanup may finish inside this barrier.
func waitRoutedCancellation(t *testing.T, router *shards.Router, admins []*pgx.Conn) {
	t.Helper()
	registry := prometheus.NewRegistry()
	registry.MustRegister(router)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 3*time.Second)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		acquired := float64(0)
		for _, family := range families {
			if family.GetName() != "memoryplanet_shard_connections" && family.GetName() != "memoryplanet_shard_router_admission_used" {
				continue
			}
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					if label.GetName() != "state" {
						continue
					}
					if family.GetName() == "memoryplanet_shard_router_admission_used" && metric.GetGauge().GetValue() != 0 {
						t.Fatal("cancelled call retained router admission", label.GetValue())
					}
					if label.GetValue() == "acquired" {
						acquired += metric.GetGauge().GetValue()
					}
				}
			}
		}
		open := 0
		for _, db := range admins {
			var count int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
    WHERE datname=current_database() AND usename='mp_memories_runtime' AND xact_start IS NOT NULL`).Scan(&count); err != nil {
				t.Fatal("cancelled SQL backend did not finish cleanup", err)
			}
			open += count
		}
		if acquired == 0 && open == 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("cancelled connection cleanup exceeded its bound", acquired, open)
		case <-ticker.C:
		}
	}
}
