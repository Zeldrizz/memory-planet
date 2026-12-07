// Offline activation for one database owner; no public listener.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/migrations"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	var in wire.ActivationCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	receipt, err := restorecli.Activate(
		ctx,
		path,
		"discovery",
		in,
		func(ctx context.Context, tx pgx.Tx, plan wire.ActivationPlan) error {
			if err := migrations.VerifyRuntimePermissions(ctx, tx); err != nil {
				return err
			}
			return postgres.VerifyRecoveryActivation(ctx, tx, plan)
		},
	)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(wire.ActivationReply{Receipt: receipt})
}
func main() {
	path := flag.String("config", "", "private owner restore configuration")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments")
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *path); err != nil {
		fmt.Fprintln(os.Stderr, "restore activation rejected:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
