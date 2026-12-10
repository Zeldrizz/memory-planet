package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"

	"memoryplanet/identity/internal/placementcheck"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

func verifyPlacement(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("verify-placement", flag.ContinueOnError)
	source := flags.String("source-dsn", "", "private DSN file of the offline unsharded Identity snapshot")
	destination := flags.String("catalogue", "", "Identity migration catalogue of offline target shards")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *source == "" || *destination == "" || flags.NArg() != 0 {
		return errors.New("source DSN file and target migration catalogue required")
	}
	raw, err := recoveryset.ReadPrivate(*source)
	if err != nil {
		return err
	}
	catalog, directory, err := shards.Load(*destination)
	if err != nil {
		return err
	}
	result, err := placementcheck.Compare(ctx, strings.TrimSpace(string(raw)), catalog, directory)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
