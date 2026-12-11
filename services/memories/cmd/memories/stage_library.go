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

	"memoryplanet/memories/internal/librarystage"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

func legacyLibrary(parent context.Context, command string, args []string, output io.Writer) error {
	operation := librarystage.Copy
	if command == "verify-legacy-library" {
		operation = librarystage.Verify
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	sourcePath := flags.String("source-dsn", "", "private DSN file of a frozen unsharded Memories snapshot")
	sourceSet := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	catalogPath := flags.String("catalogue", "", "migration catalogue of initialized Memories targets with runtime CONNECT revoked")
	timeout := flags.Duration("timeout", 30*time.Minute, "total deadline for the library operation")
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
	counts, err := operation(ctx, strings.TrimSpace(string(raw)), *sourceSet, catalog, directory)
	if err != nil {
		var mismatch *shardstage.Mismatch
		switch {
		case errors.Is(err, librarystage.ErrPendingRemoval):
			fmt.Fprintln(os.Stderr, librarystage.ErrPendingRemoval)
		case errors.As(err, &mismatch):
			fmt.Fprintln(os.Stderr, mismatch)
		}
		return err
	}
	return json.NewEncoder(output).Encode(counts)
}
