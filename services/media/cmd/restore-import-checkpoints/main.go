// Offline archive recovery; no runtime listener or foreign database access.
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

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	var in wire.ImportCheckpointCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.ImportCheckpointReply
	err := restorecli.Transaction(ctx, path, "media", func(tx pgx.Tx, _ recovery.RestoreTarget) error {

		if in.Action == "resume" && in.Continuation != nil {
			receipt, err := postgres.ResumeRestoredImport(ctx, tx, *in.Continuation)
			out.Continuation = &receipt
			return err
		}
		if in.Action == "budget" && in.Budget != nil {
			receipt, err := postgres.InspectRestoredImportBudget(ctx, tx, *in.Budget)
			out.Budget = &receipt
			return err
		}
		if in.Action == "adopt-budget" && in.Budget != nil {
			receipt, err := postgres.AdoptRestoredImportBudget(ctx, tx, *in.Budget)
			out.Budget = &receipt
			return err
		}
		if in.Action != "file" || in.File == nil || in.LogicalFile == nil {
			return errors.New("logical import file checkpoint missing")
		}
		receipt, err := postgres.InspectRestoredImportFile(ctx, tx, *in.File, *in.LogicalFile)
		out.File = &receipt
		return err

	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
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
		fmt.Fprintln(
			os.Stderr,
			"import checkpoint inspection failed; barrier remains closed:",
			diagnostics.Cause(err),
		)
		os.Exit(1)
	}
}
