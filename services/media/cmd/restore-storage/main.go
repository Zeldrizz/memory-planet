// Command restore-storage owns isolated object mappings and single-use writes.
// Operator only: strict JSON stdin, private config, no listener or runtime DSN.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
)

func run(ctx context.Context, path string) error {
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, (256<<10)+1))
	if err != nil || len(raw) > 256<<10 {
		return errors.New("storage command exceeds limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var command wire.StorageCommand
	if err = decoder.Decode(&command); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("trailing storage command")
	}
	var out wire.StorageResult
	err = restorecli.Transaction(ctx, path, "media", func(tx pgx.Tx, target recovery.RestoreTarget) error {
		if command.Storage.RestoreID != target.ID || command.SnapshotID != target.Snapshot.SetID ||
			command.SnapshotEpoch != target.Snapshot.Epoch {
			return recovery.ErrFence
		}
		switch command.Action {
		case "close-writes":
			cut, err := postgres.CloseRestoreWrites(ctx, tx, command.Storage)
			out.Cut = &cut
			return err
		case "quiescence":
			if command.Quiescence == nil {
				return errors.New("missing storage quiescence")
			}
			return postgres.AcknowledgeRestoreQuiescence(ctx, tx, command.Storage, *command.Quiescence)
		case "abandoned-page":
			page, err := postgres.RestoreAbandonedPage(ctx, tx, command.Storage, command.After)
			out.Page = &page
			return err
		case "abandoned-claim":
			if command.Item == nil {
				return errors.New("missing abandoned copy")
			}
			claim, err := postgres.ClaimRestoreAbandoned(ctx, tx, command.Storage, *command.Item)
			out.Deletion = &claim
			return err
		case "abandoned-ack":
			if command.Deletion == nil {
				return errors.New("missing abandoned deletion receipt")
			}
			return postgres.AcknowledgeRestoreAbandoned(ctx, tx, command.Storage, *command.Deletion)
		case "abandoned-complete":
			err := postgres.CompleteRestoreAbandoned(ctx, tx, command.Storage)
			out.Complete = err == nil
			return err
		case "garbage-page":
			page, err := postgres.RestoreGarbagePage(ctx, tx, command.Storage, command.After)
			out.Page = &page
			return err
		case "garbage-claim":
			if command.Item == nil {
				return errors.New("missing garbage item")
			}
			claim, err := postgres.ClaimRestoreGarbage(ctx, tx, command.Storage, *command.Item)
			out.Deletion = &claim
			return err
		case "garbage-ack":
			if command.Deletion == nil {
				return errors.New("missing deletion receipt")
			}
			return postgres.AcknowledgeRestoreGarbage(ctx, tx, command.Storage, *command.Deletion)
		case "garbage-complete":
			err := postgres.CompleteRestoreGarbage(ctx, tx, command.Storage)
			out.Complete = err == nil
			return err
		case "page":
			page, err := postgres.RestoreObjectsPage(ctx, tx, command.Storage, command.After)
			out.Page = &page
			return err
		case "claim":
			if command.Item == nil {
				return errors.New("missing restore item")
			}
			var err error
			out.Claimed, err = postgres.ClaimRestoreWrite(ctx, tx, command.Storage, *command.Item)
			return err
		case "retry":
			if command.Item == nil {
				return errors.New("missing restore item")
			}
			item, err := postgres.RetryRestoreObject(ctx, tx, command.Storage, *command.Item)
			out.Item = &item
			return err
		case "acknowledge":
			return postgres.AcknowledgeRestoreObjects(ctx, tx, command.Storage, command.Receipts)
		case "reconcile-transfers":
			return postgres.ReconcileRestoreTransfers(ctx, tx, command.Storage)
		case "complete":
			err := postgres.CompleteRestoreObjects(ctx, tx, command.Storage)
			out.Complete = err == nil
			return err
		default:
			return errors.New("unknown storage restore action")
		}
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
func main() {
	path := flag.String("config", "", "private Media restore configuration")
	replica := flag.String("replica-evidence", "", "private signed-set inputs for warm object adoption")
	timeout := flag.Duration("replica-timeout", time.Hour, "deadline for this primary's inventory import")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments")
		os.Exit(1)
	}
	var err error
	if *replica != "" {
		err = runReplica(ctx, *path, *replica, *timeout)
	} else {
		err = run(ctx, *path)
	}
	if err != nil {
		fmt.Fprintln(
			os.Stderr,
			"Media storage restore failed; barrier remains closed:",
			diagnostics.Cause(err),
		)
		os.Exit(1)
	}
}
