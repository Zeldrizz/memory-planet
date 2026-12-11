package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"memoryplanet/discovery/internal/projectionstage"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

func stageProjection(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("stage-legacy-projection", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	source := flags.String("source-dsn", "", "private DSN file of frozen Memories")
	set := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	catalogue := flags.String("catalogue", "", "migration catalogue of closed Discovery primaries")
	timeout := flags.Duration("timeout", 30*time.Minute, "total deadline for copying the projection")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *source == "" || *set == "" || *catalogue == "" || *timeout <= 0 {
		return errors.New("source DSN, freeze set UUID, Discovery catalogue and positive timeout required")
	}
	dsn, err := recoveryset.ReadPrivate(*source)
	if err != nil {
		return err
	}
	catalog, directory, err := shards.Load(*catalogue)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	counts, err := projectionstage.Copy(ctx, strings.TrimSpace(string(dsn)), *set, catalog, directory)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(counts)
}
