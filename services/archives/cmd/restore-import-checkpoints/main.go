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
	var in wire.ImportCatalogCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.ImportCatalogReply
	err := restorecli.Transaction(ctx, path, "archives", func(tx pgx.Tx, _ recovery.RestoreTarget) error {

		switch in.Action {
		case "continuations":
			page, err := postgres.RestoredImportContinuationsPage(ctx, tx, in.After)
			out.Continuations = &page
			return err
		case "finalize-continuation":
			if in.Continuation == nil {
				return errors.New("import continuation missing")
			}
			receipt, err := postgres.FinalizeRestoredImportContinuation(
				ctx,
				tx,
				*in.Continuation,
				in.Memories,
				in.Media,
			)
			out.Continuation = &receipt
			return err
		case "library-page":
			page, err := postgres.RestoredImportLibraryPage(ctx, tx, in.After)
			out.LibraryPage = &page
			return err
		case "library-acknowledge":
			if in.Library == nil || in.LibraryCheckpoint == nil {
				return errors.New("missing import library checkpoint")
			}
			if err := postgres.AcknowledgeRestoredImportLibrary(
				ctx,
				tx,
				*in.Library,
				*in.LibraryCheckpoint,
			); err != nil {
				return err
			}
			out.Acknowledged = true
			out.EntrySHA256 = in.Library.Digest()
			return nil
		case "page":
			page, err := postgres.RestoredImportCatalogPage(ctx, tx, in.After)
			out.Page = &page
			return err
		case "budget-acknowledge":
			if in.Budget == nil || in.BudgetCheckpoint == nil {
				return errors.New("missing import budget checkpoint")
			}
			if err := postgres.AcknowledgeRestoredImportBudget(
				ctx,
				tx,
				*in.Budget,
				*in.BudgetCheckpoint,
			); err != nil {
				return err
			}
			out.Acknowledged = true
			out.EntrySHA256 = in.Budget.Digest()
			return nil
		case "materialize":
			if err := postgres.MaterializeRestoredImportCheckpoint(ctx, tx, in); err != nil {
				return err
			}
			out.Acknowledged = true
			out.EntrySHA256 = in.Entry.Digest()
			return nil
		case "acknowledge":
			if err := postgres.AcknowledgeRestoredImportCheckpoint(ctx, tx, in); err != nil {
				return err
			}
			out.Acknowledged = true
			out.EntrySHA256 = in.Entry.Digest()
			return nil
		default:
			return errors.New("unknown import recovery command")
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
		fmt.Fprintln(os.Stderr, "import recovery failed; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
