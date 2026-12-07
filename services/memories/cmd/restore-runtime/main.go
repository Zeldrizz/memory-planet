// Offline Memories recovery; no listener and no foreign database authority.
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
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
)

func main() {
	path := flag.String("config", "", "private owner restore configuration")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments")
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var result wire.RuntimeResult
	err := restorecli.Transaction(ctx, *path, "memories", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		var err error
		result, err = postgres.ReconcileRestoreRuntime(ctx, tx)
		return err
	})
	if err != nil {
		fmt.Fprintln(
			os.Stderr,
			"memories runtime restore failed; barrier remains closed:",
			diagnostics.Cause(err),
		)
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(result) != nil {
		os.Exit(1)
	}
}
