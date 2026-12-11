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

	"memoryplanet/identity/internal/placementcheck"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

func verifyPlacement(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("verify-placement", flag.ContinueOnError)
	source := flags.String("source-dsn", "", "private DSN file of the offline unsharded Identity snapshot")
	sourceSet := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	destination := flags.String("catalogue", "", "Identity migration catalogue of offline target shards")
	timeout := flags.Duration("timeout", 30*time.Minute, "total verification deadline")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *source == "" || *sourceSet == "" || *destination == "" || *timeout <= 0 || flags.NArg() != 0 {
		return errors.New("source DSN file, freeze set UUID, target migration catalogue and positive deadline required")
	}
	raw, err := recoveryset.ReadPrivate(*source)
	if err != nil {
		return err
	}
	catalog, directory, err := shards.Load(*destination)
	if err != nil {
		return err
	}
	verifyCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	result, err := placementcheck.Compare(verifyCtx, strings.TrimSpace(string(raw)), *sourceSet, catalog, directory)
	if err != nil {
		for _, reason := range []error{placementcheck.ErrSourceCut, placementcheck.ErrTargetPlacement} {
			if errors.Is(err, reason) {
				fmt.Fprintln(os.Stderr, reason)
			}
		}
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
