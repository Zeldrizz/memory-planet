package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"memoryplanet/journey-prober/internal/application"
)

func main() { os.Exit(run(os.Args[1:])) }
func run(args []string) int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	flags := flag.NewFlagSet("journey-prober run", flag.ContinueOnError)
	config := flags.String("config", "", "Private JSON configuration with the two verified control accounts")
	fixture := flags.String("fixture", "", "Explicitly prepared immutable fixture JSON")
	state := flags.String("state", "", "Dedicated persistent state directory")
	if len(args) == 0 || args[0] != "run" {
		log.Error("expected run command")
		return 2
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *config == "" || *fixture == "" || *state == "" {
		return 2
	}
	c, f, err := application.Load(*config, *fixture)
	if err != nil {
		log.Error("cannot load private configuration or prepared fixture")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if application.Serve(ctx, c, f, *state, log) != nil {
		// Do not print raw config, HTTP errors or signed URLs on a startup failure.
		log.Error("journey prober stopped because its configuration, listener or durable state was unavailable")
		return 1
	}
	return 0
}
