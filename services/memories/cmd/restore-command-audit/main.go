// Offline audit of Memories command and receipt placement in a closed restore.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/restorecli"
)

type auditConfig struct {
	recoveryset.ActivationEvidence
	Plan      string            `json:"plan_path"`
	Primaries map[string]string `json:"primary_configs"`
}

func audit(ctx context.Context, path string) (postgres.RestoreCommandAudit, error) {
	var zero postgres.RestoreCommandAudit
	var cfg auditConfig
	if err := recoveryset.DecodePrivate(path, &cfg); err != nil {
		return zero, err
	}
	var plan wire.ActivationPlan
	if err := recoveryset.DecodePrivate(cfg.Plan, &plan); err != nil {
		return zero, err
	}
	verified, err := recoveryset.OpenVerified(cfg.VerifyInput)
	if err != nil {
		return zero, err
	}
	if err := verified.AuthorizeActivation(ctx, plan, cfg.EvidenceDir); err != nil {
		return zero, err
	}
	count := 0
	for key, p := range plan.Layout.Primaries {
		if p.Owner == "memories" {
			count++
			if cfg.Primaries[key] == "" {
				return zero, errors.New("private configurations for all Memories primaries required")
			}
		}
	}
	if len(cfg.Primaries) != count {
		return zero, errors.New("unexpected target in the Memories audit settings")
	}
	return postgres.AuditRestoredOwnerCommands(ctx, plan,
		func(ctx context.Context, key string, inspect func(pgx.Tx, recovery.RestoreTarget) error) error {
			page, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return restorecli.TransactionUntilDeadline(page, cfg.Primaries[key], "memories", inspect)
		})
}

func main() {
	path := flag.String("config", "", "private signed recovery evidence, activation plan and Memories primary configurations")
	timeout := flag.Duration("timeout", 30*time.Minute, "total deadline for command authority audit")
	flag.Parse()
	if flag.NArg() != 0 || *path == "" || *timeout <= 0 {
		fmt.Fprintln(os.Stderr, "private audit configuration and a positive timeout are required")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	check, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	result, err := audit(check, *path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "owner command authority audit failed:", diagnostics.Cause(err))
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(result) != nil {
		os.Exit(1)
	}
}
