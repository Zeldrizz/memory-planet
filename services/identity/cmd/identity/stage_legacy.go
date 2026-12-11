package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"memoryplanet/identity/internal/placementcheck"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

func stageLegacy(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("stage-legacy", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	source := flags.String("source-dsn", "", "private DSN file of a frozen unsharded Identity snapshot")
	sourceSet := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	destination := flags.String("catalogue", "", "migration catalogue of initialized, unsealed Identity primaries")
	timeout := flags.Duration("timeout", 30*time.Minute, "total deadline for copying and comparing snapshots")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *source == "" ||
		*sourceSet == "" || *destination == "" || *timeout <= 0 {
		return errors.New("a source DSN file, freeze set UUID, destination catalogue and positive timeout required")
	}
	raw, err := recoveryset.ReadPrivate(*source)
	if err != nil {
		return err
	}
	catalog, directory, err := shards.Load(*destination)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	result, err := placementcheck.Stage(ctx, strings.TrimSpace(string(raw)), *sourceSet, catalog, directory)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
