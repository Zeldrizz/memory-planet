// Offline recovery of command outcomes; never executes an old physical command.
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
	"memoryplanet/platform/restoreeconomy"
)

func run(ctx context.Context, path string) error {
	var in wire.EconomyCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.EconomyReply
	err := restorecli.Transaction(ctx, path, "memories", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		switch in.Action {
		case "page":
			page, err := postgres.RestoreEconomyPage(ctx, tx, in.After)
			out.Page = &page
			return err
		case "apply":
			if in.Resolution == nil {
				return errors.New("economy resolution missing")
			}
			err := postgres.ApplyRestoreEconomy(ctx, tx, *in.Resolution)
			out.Acknowledged = err == nil
			return err

		case "proof", "verify":
			if in.Action == "verify" && in.Proof == nil {
				return errors.New("economy peer proof missing")
			}
			var peer *wire.EconomyProof
			if in.Action == "verify" {
				peer = in.Proof
			}
			proof, err := restoreeconomy.Proof(ctx, tx, postgres.VerifyRestoreEconomy, peer)
			out.Proof = &proof
			out.Acknowledged = err == nil && peer != nil
			return err
		default:
			return errors.New("unknown economy restore command")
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
		fmt.Fprintln(os.Stderr, "economy restore failed; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
