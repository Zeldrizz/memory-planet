package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/privacy-journal/internal/journal"
)

// The offline command shares the exclusive journal writer lock. It refuses to
// create a new store or to race a running replica; it does not fence another site.
func offlineManifest(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("manifest", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	directory := flags.String("directory", "", "existing journal volume")
	cursor := flags.String("cursor", "", "signed continuation cursor")
	limit := flags.Int("limit", 256, "receipts per page")
	all := flags.Bool("all", false, "stream the complete snapshot without reopening the index")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !filepath.IsAbs(*directory) || *limit < 1 || *limit > wire.MaxManifestPage || (*all && *cursor != "") {
		return errors.New("manifest requires an absolute --directory and --limit 1..1024")
	}
	marker, err := os.Lstat(filepath.Join(*directory, "index.required"))
	if err != nil || !marker.Mode().IsRegular() {
		return errors.New("existing journal marker required")
	}
	store, err := journal.OpenContext(ctx, *directory)
	if err != nil {
		return err
	}
	defer store.Close()
	if *cursor == "" {
		if err := store.PrepareManifest(ctx); err != nil {
			return err
		}
	}
	encoder := json.NewEncoder(out)
	var verifier wire.ManifestVerifier
	next := *cursor
	for {
		page, err := store.ManifestPage(ctx, next, *limit)
		if err != nil {
			return err
		}
		if *all {
			if err := verifier.Add(page); err != nil {
				return err
			}
		}
		if err := encoder.Encode(page); err != nil {
			return err
		}
		if !*all || page.NextCursor == nil {
			break
		}
		next = *page.NextCursor
	}
	if *all {
		_, err := verifier.Summary()
		return err
	}
	return nil
}

// verifyManifestStream accepts the newline-separated pages produced by manifest.
// A page is bounded before JSON decoding; no receipt array accumulates in RAM.
func verifyManifestStream(ctx context.Context, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64<<10), 512<<10)
	var verifier wire.ManifestVerifier
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		decoder := json.NewDecoder(bytes.NewReader(scanner.Bytes()))
		decoder.DisallowUnknownFields()
		var page wire.ManifestPage
		if decoder.Decode(&page) != nil {
			return wire.ErrManifest
		}
		var trailing any
		if decoder.Decode(&trailing) != io.EOF {
			return wire.ErrManifest
		}
		if err := verifier.Add(page); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	summary, err := verifier.Summary()
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(summary)
}
