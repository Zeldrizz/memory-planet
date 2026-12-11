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
	verify := command == "verify-legacy-library"
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	sourcePath := flags.String("source-dsn", "", "private DSN file of a frozen unsharded Memories snapshot")
	sourceSet := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	catalogPath := flags.String("catalogue", "", "migration catalogue of initialized Memories targets with runtime CONNECT revoked")
	var samplePath string
	if verify {
		flags.StringVar(&samplePath, "card-samples", "", "private JSON array of memory card checks")
	}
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
	var samples []librarystage.CardSample
	if samplePath != "" {
		samples, err = loadCardSamples(samplePath)
		if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	dsn := strings.TrimSpace(string(raw))
	var counts map[string]uint64
	if verify {
		counts, err = librarystage.Verify(ctx, dsn, *sourceSet, catalog, directory, samples...)
	} else {
		counts, err = librarystage.Copy(ctx, dsn, *sourceSet, catalog, directory)
	}
	if err != nil {
		var mismatch *shardstage.Mismatch
		var cardMismatch *librarystage.CardMismatch
		switch {
		case errors.Is(err, librarystage.ErrPendingRemoval):
			fmt.Fprintln(os.Stderr, librarystage.ErrPendingRemoval)
		case errors.As(err, &mismatch):
			fmt.Fprintln(os.Stderr, mismatch)
		case errors.As(err, &cardMismatch):
			fmt.Fprintln(os.Stderr, cardMismatch)
		}
		return err
	}
	return json.NewEncoder(output).Encode(counts)
}

func loadCardSamples(path string) ([]librarystage.CardSample, error) {
	raw, err := recoveryset.ReadPrivate(path)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	var samples []librarystage.CardSample
	if decoder.Decode(&samples) != nil || len(samples) == 0 || decoder.Decode(new(json.RawMessage)) != io.EOF {
		return nil, errors.New("card samples must be a non-empty JSON array")
	}
	return samples, nil
}
