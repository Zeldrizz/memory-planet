package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"memoryplanet/privacy-journal/internal/witness"
)

// Administrative changes use a private S3 credential file, never a public
// endpoint. Initialize is explicit and cannot silently adopt a missing ledger.
func witnessCommand(ctx context.Context, command string, args []string, output io.Writer) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("config", "", "private witness configuration")
	nextSite := flags.String("next-site", "", "next writer site")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *file == "" {
		return errors.New("witness command requires --config")
	}
	if (command == "witness-open") != (*nextSite != "") {
		return errors.New("--next-site is required only for witness-open")
	}
	config, err := witness.LoadConfig(*file)
	if err != nil {
		return err
	}
	ledger, err := witness.New(config)
	if err != nil {
		return err
	}
	defer ledger.Close()
	budget := 2 * time.Minute
	if command == "witness-checkpoint" {
		budget = 30 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	switch command {
	case "witness-init":
		if err := ledger.Initialize(ctx); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(map[string]any{"ledger_id": config.LedgerID, "epoch": config.Epoch, "site": config.Site, "initialized": true})
	case "witness-checkpoint":
		receipt, err := ledger.Checkpoint(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(receipt)
	case "witness-close":
		cut, err := ledger.CloseEpoch(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(cut)
	case "witness-open":
		if err := ledger.OpenEpoch(ctx, *nextSite); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(map[string]any{"ledger_id": config.LedgerID, "epoch": config.Epoch + 1, "site": *nextSite, "opened": true})
	default:
		return errors.New("unknown witness operation")
	}
}
