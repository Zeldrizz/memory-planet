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
	"memoryplanet/memories/internal/postgres"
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
	err := restorecli.Transaction(ctx, path, "memories", func(tx pgx.Tx, _ recovery.RestoreTarget) error {

		if in.Action == "resume" && in.Continuation != nil {
			receipt, err := postgres.ResumeRestoredImport(ctx, tx, *in.Continuation)
			out.Continuation = &receipt
			return err
		}
		if in.Action == "library" && in.Library != nil {
			receipt, err := postgres.InspectRestoredImportLibrary(ctx, tx, *in.Library)
			out.Library = &receipt
			return err
		}
		if (in.Action == "file" || in.Action == "adopt-file") && in.File != nil {
			receipt, err := postgres.InspectRestoredImportFile(ctx, tx, *in.File)
			out.File = &receipt
			if err == nil && in.Action == "adopt-file" {
				return postgres.ActivateRestoredImportFile(ctx, tx, *in.File, receipt)
			}
			return err
		}
		if in.Action != "memory" || in.Memory == nil {
			return errors.New("import checkpoint inspection missing")
		}
		receipt, err := postgres.InspectRestoredImportMemory(ctx, tx, *in.Memory)
		out.Memory = &receipt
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
