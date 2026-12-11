package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"memoryplanet/media/internal/storagestage"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

func stageStorage(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("stage-legacy-storage", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	sourcePath := flags.String("source-dsn", "", "private DSN file of a frozen unsharded Media snapshot")
	sourceSet := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	catalogPath := flags.String("catalogue", "", "migration catalogue of initialized, closed Media primaries")
	timeout := flags.Duration("timeout", 30*time.Minute, "total deadline for copying the catalogue")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *sourcePath == "" ||
		*sourceSet == "" || *catalogPath == "" || *timeout <= 0 {
		return errors.New("source DSN, freeze set UUID, destination catalogue and positive timeout required")
	}
	raw, err := recoveryset.ReadPrivate(*sourcePath)
	if err != nil {
		return err
	}
	catalog, directory, err := shards.Load(*catalogPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	counts, err := storagestage.Copy(ctx, strings.TrimSpace(string(raw)), *sourceSet, catalog, directory)
	if err != nil {
		if errors.Is(err, storagestage.ErrPendingRemoval) {
			fmt.Fprintln(os.Stderr, storagestage.ErrPendingRemoval)
		}
		return err
	}
	return json.NewEncoder(output).Encode(counts)
}
