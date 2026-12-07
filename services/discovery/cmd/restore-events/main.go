// Offline event checkpoint verification using only this owner's database.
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
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	var in wire.EventRecoveryCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	if in.Recovery.Owner != "discovery" {
		return errors.New("event owner mismatch")
	}
	var out wire.EventRecoveryReply
	err := restorecli.Transaction(ctx, path, "discovery", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		receipt, err := events.VerifyRestoreCheckpoint(ctx, tx, in.Recovery)
		out.Receipt = &receipt
		if err != nil {
			return err
		}
		if in.Broker != nil || in.Plan != nil {
			if in.Broker == nil || in.Plan == nil {
				return errors.New("complete broker proof required")
			}
			if err = events.AcknowledgeRestoreBroker(ctx, tx, in.Recovery, *in.Plan, *in.Broker); err != nil {
				return err
			}
			out.Broker = in.Broker
		}
		return nil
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
		fmt.Fprintln(os.Stderr, "event checkpoint rejected; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
