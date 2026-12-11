// Offline operator bridge; no runtime endpoint or foreign database access.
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
	var in wire.AttachmentCommand
	if err := restorecli.DecodeCommand(os.Stdin, &in); err != nil {
		return err
	}
	var out wire.AttachmentReply
	err := restorecli.Transaction(ctx, path, "media", func(tx pgx.Tx, _ recovery.RestoreTarget) error {
		switch in.Action {
		case "purge-page":
			page, err := postgres.RestoreAttachmentPurgesPage(ctx, tx, in.After)
			out.PurgePage = &page
			return err
		case "purge":
			if in.Purge == nil {
				return errors.New("terminal attachment proof missing")
			}
			proof, err := postgres.PurgeRestoredAttachment(ctx, tx, *in.Purge)
			out.Purge = &proof
			return err

		case "purge-graph", "verify-purge-graph":
			if in.Action == "verify-purge-graph" && in.Graph == nil {
				return errors.New("terminal peer graph missing")
			}
			var peer *wire.AttachmentGraph
			if in.Action == "verify-purge-graph" {
				peer = in.Graph
			}
			graph, err := postgres.VerifyRestoredPurgeGraph(ctx, tx, peer)
			out.Graph = &graph
			out.GraphVerified = err == nil && peer != nil
			return err
		case "graph", "verify-graph":
			if in.Action == "verify-graph" && in.Graph == nil {
				return errors.New("peer graph missing")
			}
			var peer *wire.AttachmentGraph
			if in.Action == "verify-graph" {
				peer = in.Graph
			}
			graph, err := postgres.VerifyRestoreAttachmentGraph(ctx, tx, peer)
			out.Graph = &graph
			out.GraphVerified = err == nil && peer != nil
			return err
		case "reconcile":
			if in.Logical == nil {
				return errors.New("logical restore snapshot missing")
			}
			result, err := postgres.ReconcileRestoreAttachment(ctx, tx, *in.Logical)
			out.Resolution = &result
			return err

		default:
			return errors.New("unknown restore attachment command")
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
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments")
		os.Exit(1)
	}
	if err := run(ctx, *path); err != nil {
		fmt.Fprintln(os.Stderr, "attachment restore failed; barrier remains closed:", diagnostics.Cause(err))
		os.Exit(1)
	}
}
