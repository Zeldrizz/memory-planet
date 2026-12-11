package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"memoryplanet/platform/recoveryset"
)

func preparePrimary(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("prepare-primary", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "private configuration for one isolated restored primary")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *configPath == "" {
		return errors.New("private primary preparation configuration required")
	}
	var config struct {
		recoveryset.VerifyInput
		Primary        string `json:"primary"`
		RestoreID      string `json:"restore_id"`
		SourceDatabase string `json:"source_database"`
		MaintenanceDSN string `json:"maintenance_database_url"`
	}
	if err := recoveryset.DecodePrivate(*configPath, &config); err != nil {
		return err
	}
	verified, err := recoveryset.OpenVerified(config.VerifyInput)
	if err != nil {
		return err
	}
	primary, err := verified.PrimaryTarget(config.Primary, config.RestoreID, config.SourceDatabase)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 45*time.Second)
	defer cancel()
	if err := primary.Prepare(ctx, config.MaintenanceDSN); err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(primary.Target())
}
