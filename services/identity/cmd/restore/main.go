// Offline operator executable; no HTTP listener or runtime credentials.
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
	path := flag.String("config", "", "private operator restore configuration")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	result, err := restorecli.Run(
		ctx,
		*path,
		"identity",
		postgres.ReplayRestriction,
		postgres.ReconcileRestoreCredentials,
	)
	if err != nil {
		fmt.Fprintln(
			os.Stderr,
			"restore replay failed; barrier remains closed:",
			restorecli.FailureStage(err),
			diagnostics.Cause(err),
		)
		os.Exit(1)
	}
	if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
		os.Exit(1)
	}
}
