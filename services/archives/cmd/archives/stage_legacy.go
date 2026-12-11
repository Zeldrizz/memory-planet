package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"memoryplanet/archives/internal/archivestage"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

func stageLegacy(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("stage-legacy", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	source := flags.String("source-dsn", "", "private DSN file of frozen Archives")
	set := flags.String("source-set", "", "freeze set UUID")
	destination := flags.String("catalogue", "", "migration catalogue of closed Archives primaries")
	timeout := flags.Duration("timeout", 30*time.Minute, "copy deadline")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *source == "" || *set == "" || *destination == "" || *timeout <= 0 {
		return errors.New("private source DSN, freeze set UUID, destination catalogue and positive timeout required")
	}
	raw, err := recoveryset.ReadPrivate(*source)
	if err != nil {
		return err
	}
	catalogue, directory, err := shards.Load(*destination)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	counts, err := archivestage.Copy(ctx, strings.TrimSpace(string(raw)), *set, catalogue, directory)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(counts)
}
