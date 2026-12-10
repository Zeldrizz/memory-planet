package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"

	"memoryplanet/platform/identitytls"
	"memoryplanet/privacy-journal/internal/journal"
)

type journalRuntime struct {
	handler http.Handler
	ready   func(context.Context) error
	close   func() error
}

func openJournal(logger *slog.Logger, files identitytls.Files) (journalRuntime, error) {
	mode := os.Getenv("MP_JOURNAL_MODE")
	directory := os.Getenv("MP_JOURNAL_DIR")
	replicas := os.Getenv("MP_JOURNAL_REPLICAS_FILE")
	switch mode {
	case "coordinator":
		if replicas == "" || directory != "" {
			return journalRuntime{}, errors.New("coordinator requires only MP_JOURNAL_REPLICAS_FILE")
		}
		backend, err := journal.OpenReplicated(replicas, files)
		if err != nil {
			return journalRuntime{}, err
		}
		return journalRuntime{handler: journal.Handler(logger, backend), ready: backend.Ready, close: backend.Close}, nil
	case "replica", "standalone":
		if mode == "standalone" {
			host, _, err := net.SplitHostPort(os.Getenv("MP_LISTEN"))
			address := net.ParseIP(host)
			if err != nil || address == nil || !address.IsLoopback() || os.Getenv("MP_ENVIRONMENT") != "development" {
				return journalRuntime{}, errors.New("standalone journal is limited to loopback development")
			}
		}
		if directory == "" || replicas != "" {
			return journalRuntime{}, errors.New("local journal requires only MP_JOURNAL_DIR")
		}
		store, err := journal.Open(directory)
		if err != nil {
			return journalRuntime{}, errors.New("journal storage initialization failed")
		}
		handler := store.Handler(logger)
		if mode == "replica" {
			handler = journal.ReplicaHandler(logger, store)
		}
		return journalRuntime{handler: handler, ready: store.Ready, close: store.Close}, nil
	default:
		return journalRuntime{}, errors.New("MP_JOURNAL_MODE must be coordinator, replica or standalone")
	}
}
