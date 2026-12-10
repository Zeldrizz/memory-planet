package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/journey-prober/internal/application"
	"memoryplanet/journey-prober/internal/preparation"
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(args) == 0 || args[0] != "run" && args[0] != "prepare" {
		log.Error("expected run or prepare command")
		return 2
	}
	command := args[0]
	flags := flag.NewFlagSet("journey-prober "+command, flag.ContinueOnError)
	config := flags.String("config", "", "Private JSON configuration with two verified control accounts")
	fixture := flags.String("fixture", "", "Prepared fixture JSON; output for prepare, immutable input for run")
	state := flags.String("state", "", "Dedicated persistent runtime state directory")
	work := flags.String("work", "", "Durable preparation journal file")
	namespace := flags.String("namespace", "", "Stable explicitly selected control namespace UUID")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *config == "" || *fixture == "" {
		return 2
	}
	if command == "run" && (*state == "" || *work != "" || *namespace != "") || command == "prepare" && (*work == "" || *namespace == "" || *state != "") {
		return 2
	}
	c, err := application.LoadConfig(*config)
	if err != nil {
		log.Error("cannot load private configuration")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if command == "prepare" {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		owner, reader, err := application.Clients(c)
		if err != nil {
			log.Error("control account configuration is invalid")
			return 2
		}
		defer owner.Close()
		defer reader.Close()
		if err = preparation.Prepare(ctx, owner, reader, *namespace, *work, *fixture); err != nil {
			kind := "request_or_state"
			if errors.Is(err, preparation.ErrExpired) {
				kind = "expired_command_requires_reconciliation"
			}
			if errors.Is(err, preparation.ErrBinding) {
				kind = "configuration_mismatch"
			}
			log.Error("control preparation did not complete", "kind", kind)
			return 1
		}
		log.Info("control fixture is prepared")
		return 0
	}
	f, err := application.LoadFixture(*fixture)
	if err != nil {
		log.Error("cannot load prepared fixture")
		return 2
	}
	if application.Serve(ctx, c, f, *state, log) != nil {
		// Raw errors may include a URL, private path or credential-bearing input.
		log.Error("journey prober stopped because its configuration, listener or durable state was unavailable")
		return 1
	}
	return 0
}
