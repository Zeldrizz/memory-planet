package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"memoryplanet/platform/recoveryset"
)

func postgresValues(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("postgres-values", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "private verification configuration")
	path := flags.String("output", "", "new private values file")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *configPath == "" || *path == "" {
		return errors.New("verification configuration and output path required")
	}
	var config struct {
		recoveryset.VerifyInput
		EvidenceDir string `json:"evidence_dir"`
	}
	if err := recoveryset.DecodePrivate(*configPath, &config); err != nil {
		return err
	}
	verified, err := recoveryset.OpenVerified(config.VerifyInput)
	if err != nil {
		return err
	}
	values, err := verified.PostgresValues(ctx, config.EvidenceDir)
	if err != nil {
		return err
	}
	if err = recoveryset.Publish(*path, values); err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(map[string]any{
		"namespace": values.PostgreSQL.Recovery.Namespace(),
		"databases": len(values.PostgreSQL.Recovery.Clusters),
	})
}
