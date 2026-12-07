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

	"memoryplanet/archives/internal/postgres"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	var in wire.ArchiveExportCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.ArchiveExportReply
	err := restorecli.Transaction(ctx, path, "archives", func(tx pgx.Tx, _ recovery.RestoreTarget) error {

		switch in.Action {
		case "page":
			page, err := postgres.RestoredExportsPage(ctx, tx, in.After)
			out.Page = &page
			return err
		case "finalize":
			if in.Export == nil {
				return errors.New("export recovery missing")
			}
			receipt, err := postgres.FinalizeRestoredExport(ctx, tx, *in.Export, in.Memories, in.Media)
			out.Receipt = &receipt
			return err
		default:
			return errors.New("unknown export recovery command")
		}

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
		fmt.Fprintln(os.Stderr, "export recovery failed; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
