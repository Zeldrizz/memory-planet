// Offline delivery of already persisted privacy requests. No HTTP listener.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"memoryplanet/identity/internal/postgres"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/restorecli"
)

func main() {
	path := flag.String("config", "", "private restore configuration with producer TLS")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments")
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	out, err := restorecli.DrainPending(
		ctx,
		*path,
		"identity",
		postgres.ReadRestorePending,
		postgres.AckRestorePending,
	)
	if err != nil {
		fmt.Fprintln(
			os.Stderr,
			"pending privacy restore failed; barrier remains closed:",
			restorecli.FailureStage(err),
			diagnostics.Cause(err),
		)
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(out) != nil {
		os.Exit(1)
	}
}
