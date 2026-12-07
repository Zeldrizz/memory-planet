// Offline owned projection recovery. No HTTP listener or foreign database access.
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
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	var in wire.ProjectionCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.ProjectionReply
	err := restorecli.Transaction(ctx, path, "discovery", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		stamp, err := recovery.CurrentStamp(ctx, tx)
		if err != nil {
			return err
		}
		out.Stamp = stamp
		switch in.Action {
		case "start":
			var err error
			out, err = postgres.StartRestoreProjection(ctx, tx)
			return err
		case "apply":
			if in.Page == nil {
				return errors.New("projection page missing")
			}
			var err error
			out, err = postgres.ApplyRestoreProjection(ctx, tx, *in.Page)
			return err
		case "proof", "verify":
			if in.Action == "verify" && in.Proof == nil {
				return errors.New("source proof missing")
			}
			var peer *wire.ProjectionProof
			if in.Action == "verify" {
				peer = in.Proof
			}
			proof, err := postgres.RestoreProjectionProof(ctx, tx, peer)
			out.Proof = &proof
			out.Acknowledged = err == nil && peer != nil
			return err
		default:
			return errors.New("unknown projection restore command")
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
		fmt.Fprintln(os.Stderr, "projection restore failed; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
