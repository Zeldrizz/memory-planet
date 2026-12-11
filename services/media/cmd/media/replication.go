package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/shards"
)

func replicationInventory(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("replication-inventory", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	id := flags.String("set-id", "", "frozen recovery set UUID")
	shard := flags.String("shard", "", "Media physical primary ID")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *id == "" || *shard == "" {
		return errors.New("replication-inventory requires --set-id and --shard")
	}
	catalog, directory, err := shards.Load(os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE"))
	if err != nil {
		return err
	}
	call, cancel := context.WithTimeout(ctx, 90*time.Minute)
	defer cancel()
	buffer := bufio.NewWriterSize(output, 64<<10)
	if err = postgres.ExportReplicationInventory(call, catalog, directory, *shard, *id, buffer); err != nil {
		return err
	}
	return buffer.Flush()
}
