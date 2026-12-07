// Offline owned account recovery. No HTTP listener or foreign database access.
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
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreaccounts"
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	var in wire.AccountCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.AccountReply
	err := restorecli.Transaction(ctx, path, "discovery", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		stamp, err := recovery.CurrentStamp(ctx, tx)
		if err != nil {
			return err
		}
		out.Stamp = stamp
		switch in.Action {
		case "apply-page":
			if in.Page == nil || in.Page.Stamp != stamp || len(in.Page.Items) > 128 {
				return errors.New("invalid account page")
			}
			previous := ""
			for _, account := range in.Page.Items {
				if account.ID <= previous {
					return errors.New("invalid account page order")
				}
				if err := restoreaccounts.Accept(
					ctx,
					tx,
					stamp,
					account,
					postgres.RestoreAccountFence,
				); err != nil {
					return err
				}
				previous = account.ID
			}
			out.Acknowledged = true
			return nil
		case "apply":
			if in.Account == nil {
				return errors.New("account fence missing")
			}
			err := restoreaccounts.Accept(ctx, tx, in.Stamp, *in.Account, postgres.RestoreAccountFence)
			out.Acknowledged = err == nil
			return err
		case "proof", "verify":
			if in.Action == "verify" && in.Proof == nil {
				return errors.New("Identity proof missing")
			}
			var peer *wire.AccountProof
			if in.Action == "verify" {
				peer = in.Proof
			}
			proof, err := restoreaccounts.Proof(ctx, tx, postgres.VerifyRestoreAccounts, peer)
			out.Proof = &proof
			out.Acknowledged = err == nil && peer != nil
			return err

		default:
			return errors.New("unknown account restore command")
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
		fmt.Fprintln(os.Stderr, "account restore failed; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
