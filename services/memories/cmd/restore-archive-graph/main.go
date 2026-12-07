// Final archive proof for a single owner; never opens the application.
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

func run(ctx context.Context, path string) error {
	var in struct {
		Peer *wire.ArchiveGraph `json:"peer,omitempty"`
	}
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var proof wire.ArchiveGraph
	err := restorecli.Transaction(ctx, path, "memories", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		var err error
		proof, err = postgres.VerifyRestoredArchiveGraph(ctx, tx, in.Peer)
		return err
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(proof)
}
func main() {
	path := flag.String("config", "", "private owner restore configuration")
	flag.Parse()
	if flag.NArg() != 0 {
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *path); err != nil {
		fmt.Fprintln(os.Stderr, "restore archive proof rejected:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
