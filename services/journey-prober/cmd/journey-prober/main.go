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
	if len(args) == 0 || args[0] != "run" && args[0] != "prepare" && args[0] != "restore-annual" && args[0] != "verify-recovery" {
		log.Error("expected run, prepare, restore-annual or verify-recovery command")
		return 2
	}
	command := args[0]
	flags := flag.NewFlagSet("journey-prober "+command, flag.ContinueOnError)
	config := flags.String("config", "", "Private JSON configuration with two verified control accounts")
	fixture := flags.String("fixture", "", "Prepared fixture JSON; output for prepare, immutable input for run, verify-recovery or restore-annual")
	revoked := flags.String("revoked-fixture", "", "Saved revoked record and display variant; required for verify-recovery")
	state := flags.String("state", "", "Private persistent state directory for run or verify-recovery")
	work := flags.String("work", "", "Durable preparation journal file")
	requiredBackup := flags.Bool("require-backup", false, "Require independent annual-history backup in run mode")
	object := flags.String("object", "", "Explicit annual backup object key for restore-annual")
	destination := flags.String("destination", "", "New standalone annual ledger file; existing files are never replaced")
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
	if (command == "verify-recovery") != (*revoked != "") {
		log.Error("revoked-fixture is required for verify-recovery only")
		return 2
	}
	if command != "restore-annual" && (*object != "" || *destination != "") || command != "run" && *requiredBackup {
		return 2
	}
	if command == "restore-annual" && (*object == "" || *destination == "" || *state != "" || *work != "" || *namespace != "") {
		return 2
	}
	if (command == "run" || command == "verify-recovery") && (*state == "" || *work != "" || *namespace != "") || command == "prepare" && (*work == "" || *namespace == "" || *state != "") {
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
	if command == "restore-annual" {
		request, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if application.RestoreAnnual(request, c, f, *object, *destination) != nil {
			log.Error("annual history restore failed")
			return 1
		}
		log.Info("annual history restored to a new ledger")
		return 0
	}
	if command == "verify-recovery" {
		access, err := application.LoadRevokedFixture(*revoked)
		if err != nil {
			log.Error("cannot load saved revocation fixture")
			return 2
		}
		check, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		if err := application.VerifyRecovery(check, c, f, access, *state, log); err != nil {
			log.Error("recovery verification did not pass")
			return 1
		}
		log.Info("all six recovery journeys passed")
		return 0
	}
	if *requiredBackup && c.Backup == nil {
		log.Error("independent annual history backup is required")
		return 2
	}
	if application.Serve(ctx, c, f, *state, log) != nil {
		// Raw errors may include a URL, private path or credential-bearing input.
		log.Error("journey prober stopped because its configuration, listener or durable state was unavailable")
		return 1
	}
	return 0
}
