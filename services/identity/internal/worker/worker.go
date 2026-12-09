package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	adminwire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/config"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/mail"
	"memoryplanet/identity/internal/provisioning"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/servicehttp"
)

func run(ctx context.Context, cfg config.Config, rt runtime, logger *slog.Logger) error {
	store := rt.repository
	clients := map[string]provisioning.Participant{}
	var mediaRPC servicehttp.RPC
	deleters := map[string]deletion.Participant{}
	for owner, variable := range map[string]string{"memories": "MP_MEMORIES_URL", "media": "MP_MEDIA_URL", "archives": "MP_ARCHIVES_URL", "discovery": "MP_DISCOVERY_URL"} {
		endpoint := os.Getenv(variable)
		if _, err := identitytls.ParseEndpoint(endpoint); err != nil {
			return err
		}
		tlsConfig, err := identitytls.Client(cfg.TLS, owner)
		if err != nil {
			return err
		}
		client := servicehttp.Client(tlsConfig)
		defer client.CloseIdleConnections()
		clients[owner] = provisioning.HTTPParticipant{Client: client, Endpoint: endpoint}
		if owner == "media" {
			mediaRPC = servicehttp.RPC{HTTP: client, Endpoint: endpoint}
		}
		deleters[owner] = deletion.HTTPParticipant{Client: client, Endpoint: endpoint}
	}
	coordinator := provisioning.Coordinator{
		Repository: store,
		Memories:   clients["memories"],
		Media:      clients["media"],
	}
	deletions := deletion.Coordinator{Repository: store, Participants: deleters}
	journalURL := os.Getenv("MP_JOURNAL_URL")
	if _, err := identitytls.ParseEndpoint(journalURL); err != nil {
		return err
	}
	journalTLS, err := identitytls.Client(cfg.TLS, "privacy-journal")
	if err != nil {
		return err
	}
	journalClient := servicehttp.Client(journalTLS)
	defer journalClient.CloseIdleConnections()
	sink := privacysink.Client{HTTP: journalClient, Endpoint: journalURL}
	privacyRunner := jobs.Runner{Repo: store, Role: "identity-privacy", Concurrency: 1, Logger: logger, PollInterval: rt.pollInterval, ErrorInterval: rt.errorInterval,
		Handlers: map[string]jobs.Handler{"PRIVACY_JOURNAL": privacyHandler(store, sink)}}
	brokerTLS, err := identitytls.Client(cfg.TLS, "nats")
	if err != nil {
		return err
	}
	connection, stream, err := events.Connect(
		os.Getenv("MP_NATS_URL"),
		nats.Secure(brokerTLS),
		nats.CustomInboxPrefix("_INBOX.identity"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.With(diagnostics.Cause(err)).Error("identity broker operation rejected")
		}),
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	relay := events.Relay{Repository: rt.outbox, Producer: "identity", Epoch: cfg.Epoch, Publisher: events.JetStreamPublisher{Stream: stream}}

	address := os.Getenv("MP_SMTP_ADDR")
	if address == "" {
		return errors.New("identity SMTP address required")
	}
	allowLocal := os.Getenv("MP_SMTP_ALLOW_PLAINTEXT") == "true"
	if allowLocal && os.Getenv("MP_ENVIRONMENT") != "development" {
		return errors.New("plaintext SMTP is limited to development")
	}
	mailConfig := mail.Config{
		Outbox:   cfg.Keys.Mail,
		MailFrom: os.Getenv("MP_MAIL_FROM"),
		SMTPAddr: address,
		SMTPUser: os.Getenv(
			"MP_SMTP_USER",
		),
		SMTPPassword: os.Getenv("MP_SMTP_PASSWORD"),
		RequireTLS:   !allowLocal,
	}
	runner := jobs.Runner{
		Repo:          store,
		Role:          "identity-mail",
		Concurrency:   1,
		PollInterval:  rt.pollInterval,
		ErrorInterval: rt.errorInterval,
		Logger:        logger,
		Handlers:      map[string]jobs.Handler{"MAIL": mail.Handler(mailConfig)},
	}
	administrationJobs := jobs.Runner{
		Repo:          store,
		Role:          "identity-administration",
		Concurrency:   1,
		PollInterval:  rt.pollInterval,
		ErrorInterval: rt.errorInterval,
		Logger:        logger,
		Handlers: map[string]jobs.Handler{
			"OPERATOR_ROLE": func(ctx context.Context, job jobs.Job) error {
				if job.AggregateType != "operator_command" || job.Generation != 1 || job.OwnerID != job.AggregateID {
					return jobs.PermanentError{Code: "state_conflict"}
				}
				return store.ExecuteOperatorRole(ctx, job.AggregateID)
			},
			"ADMIN_ACCOUNT": func(ctx context.Context, job jobs.Job) error {
				if job.AggregateType != "admin_command" || job.Generation != 1 {
					return jobs.PermanentError{Code: "state_conflict"}
				}
				return store.ExecuteAccountAdmin(ctx, job.OwnerID, job.AggregateID)
			},
			"ADMIN_QUOTA": func(ctx context.Context, job jobs.Job) error {
				if job.AggregateType != "admin_command" || job.Generation != 1 {
					return jobs.PermanentError{Code: "state_conflict"}
				}
				admission, err := store.AdminAdmissionFor(ctx, job.OwnerID, job.AggregateID)
				if err != nil {
					return err
				}
				if admission.State != "ACCEPTED" {
					return nil
				}
				var submission adminwire.QuotaSubmission
				err = mediaRPC.Call(
					ctx,
					"POST",
					"/internal/v1/admin/quota-commands",
					"",
					adminwire.CommandReference{
						ActorID:     admission.Command.ActorID,
						ID:          admission.ID,
						BindingHash: admission.BindingHash,
					},
					&submission,
				)
				if err != nil {
					return err
				}
				ref := adminwire.CommandReference{ActorID: admission.Command.ActorID, ID: admission.ID, BindingHash: admission.BindingHash}
				if !submission.ValidFor(ref) {
					return errors.New("invalid quota submission acknowledgement")
				}
				if submission.State == "ACCEPTED" {
					// This job delivers the command. Media has durably accepted
					// independent recovery; the canonical command stays pending.
					return nil
				}
				return store.AdminReceiptFor(ctx, job.OwnerID, *submission.Receipt)
			},
		},
	}
	var group sync.WaitGroup
	if rt.registration != nil {
		group.Go(func() { loop(ctx, "registration", rt.registration, rt.pollInterval, rt.errorInterval, logger) })
	}
	group.Go(func() { loop(ctx, "provisioning", coordinator.Once, rt.pollInterval, rt.errorInterval, logger) })
	group.Go(func() { loop(ctx, "outbox", relay.Once, rt.pollInterval, rt.errorInterval, logger) })
	group.Go(func() { loop(ctx, "deletion", deletions.Once, rt.pollInterval, rt.errorInterval, logger) })
	group.Go(func() { _ = privacyRunner.Run(ctx) })
	group.Go(func() { _ = runner.Run(ctx) })
	group.Go(func() { _ = administrationJobs.Run(ctx) })
	group.Wait()
	return nil
}

func loop(ctx context.Context, name string, once func(context.Context) (bool, error), pollInterval, errorInterval time.Duration, logger *slog.Logger) {
	for ctx.Err() == nil {
		work, err := once(ctx)
		if err != nil && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).
				Warn("identity background operation failed", "component", name)
		}
		if work && err == nil {
			continue
		}
		interval := pollInterval
		if err != nil {
			interval = errorInterval
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
