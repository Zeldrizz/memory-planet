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

func stageLegacy(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("stage-legacy", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	source := flags.String("source-dsn", "", "private DSN file of a frozen unsharded Identity snapshot")
	sourceSet := flags.String("source-set", "", "freeze set UUID of the source snapshot")
	inboxProof := flags.String("inbox-evidence", "", "private JSONL of original envelopes for inbox records without owner IDs")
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
	var evidence io.Reader
	if *inboxProof != "" {
		file, err := openInboxEvidence(*inboxProof)
		if err != nil {
			return err
		}
		defer file.Close()
		evidence = file
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	result, err := placementcheck.Stage(ctx, strings.TrimSpace(string(raw)), *sourceSet, catalog, directory, evidence)
	if err != nil {
		if errors.Is(err, placementcheck.ErrUnboundPrivacyReplay) {
			fmt.Fprintln(os.Stderr, placementcheck.ErrUnboundPrivacyReplay)
		}
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

func openInboxEvidence(path string) (*os.File, error) {
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || before.Mode().Perm()&0077 != 0 {
		return nil, errors.New("private regular inbox evidence file required")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.New("inbox evidence unavailable")
	}
	after, err := file.Stat()
	if err != nil || !os.SameFile(before, after) || after.Mode().Perm()&0077 != 0 {
		_ = file.Close()
		return nil, errors.New("inbox evidence changed while opening")
	}
	return file, nil
}
