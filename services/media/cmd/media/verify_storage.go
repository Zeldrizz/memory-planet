package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/media/internal/storagecheck"
	"memoryplanet/platform/shards"
)

func verifyStorage(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("verify-legacy-storage", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	memoriesPath := flags.String("memories-catalogue", "", "migration catalogue of closed Memories primaries")
	mediaPath := flags.String("media-catalogue", "", "migration catalogue of closed Media primaries")
	timeout := flags.Duration("timeout", 30*time.Minute, "total deadline for reading staged references and objects")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *memoriesPath == "" || *mediaPath == "" || *timeout <= 0 {
		return errors.New("Memories and Media catalogues and positive timeout required")
	}
	memories, memoriesDir, err := shards.Load(*memoriesPath)
	if err != nil {
		return err
	}
	media, mediaDir, err := shards.Load(*mediaPath)
	if err != nil {
		return err
	}
	storage, err := config.LoadObjectStorage()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	result, err := storagecheck.Verify(ctx,
		storagecheck.Target{Catalogue: memories, Directory: memoriesDir},
		storagecheck.Target{Catalogue: media, Directory: mediaDir},
		s3store.New(storage),
	)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
