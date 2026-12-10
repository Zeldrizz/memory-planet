package restorecli

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
)

type Result struct {
	RestoreID         string `json:"restore_id"`
	Owner             string `json:"owner"`
	JournalDigest     string `json:"journal_digest"`
	JournalCount      uint64 `json:"journal_count"`
	ApplicationOpened bool   `json:"application_opened"`
}

// Run verifies all actions before applying effects. Only one decrypted envelope
// is retained at a time. Deletions precede economy replay so a now-deleted asset
// need not have a surviving optimized copy in an older backup.
func Run(
	ctx context.Context,
	path, owner string,
	effect recovery.ReplayEffect,
	finish func(context.Context, pgx.Tx) error,
) (out Result, err error) {
	stage := "configuration"
	defer func() {
		if err != nil {
			err = &Failure{Stage: stage, Err: err}
		}
	}()
	cfg, err := load(path, owner)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	tls, err := identitytls.Client(cfg.TLS, "privacy-journal")
	if err != nil {
		return out, err
	}
	transport := &http.Transport{TLSClientConfig: tls, ResponseHeaderTimeout: 10 * time.Second}
	defer transport.CloseIdleConnections()
	client := privacysink.Client{Endpoint: cfg.JournalURL, HTTP: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("journal redirect denied") },
	}}
	stage = "database_connection"
	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		return out, errors.New("restore database unavailable")
	}
	defer conn.Close(context.Background())
	if _, err = conn.Exec(ctx, "SET ROLE "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize()); err != nil {
		return out, err
	}
	stage = "restore_fence"
	if err = recovery.PrepareRestore(ctx, conn, cfg.Target); err != nil {
		return out, err
	}
	stage = "journal_manifest"
	manifest, err := client.Manifest(ctx)
	if err != nil {
		return out, err
	}
	defer manifest.Close()
	summary := manifest.Summary()
	stage = "journal_verification"
	err = manifest.Walk(ctx, false, func(receipt wire.Receipt) error {
		event, err := client.ReadVerifiedByProducer(ctx, receipt, cfg.Keys)
		if err != nil {
			return err
		}
		if _, err = event.Intent.Restriction(event.SchemaVersion); err != nil {
			return err
		}
		priority := byte(3)
		switch event.Intent.Action {
		case "ACCOUNT_DELETE":
			priority = 0
		case "MEMORY_PURGE":
			priority = 1
		case "MEDIA_PURGE":
			priority = 2
		}
		return manifest.SetPriority(receipt.ID, priority)
	})
	if err != nil {
		return out, err
	}
	stage = "receipt_coverage"
	if err = recovery.StartReplay(ctx, conn, cfg.Target, manifest); err != nil {
		return out, err
	}
	stage = "owner_replay"
	err = manifest.Walk(ctx, true, func(receipt wire.Receipt) error {
		event, err := client.ReadVerifiedByProducer(ctx, receipt, cfg.Keys)
		if err != nil {
			return err
		}
		return recovery.ReplayEvent(ctx, conn, cfg.Target, event, effect)
	})
	if err != nil {
		return out, err
	}
	stage = "owner_finalization"
	if finish != nil {
		if err = recovery.InRestoreTx(
			ctx,
			conn,
			cfg.Target,
			func(tx pgx.Tx) error { return finish(ctx, tx) },
		); err != nil {
			return out, err
		}
	}
	stage = "journal_attestation"
	current, err := client.WalkManifest(ctx, nil)
	if err != nil {
		return out, err
	}
	if current.Digest != summary.Digest || current.Count != summary.Count {
		return out, errors.New("journal changed during replay; retry on the same closed target")
	}
	if err = recovery.FinishReplay(ctx, conn, cfg.Target, manifest); err != nil {
		return out, err
	}
	return Result{
		RestoreID:     cfg.Target.ID,
		Owner:         owner,
		JournalDigest: summary.Digest,
		JournalCount:  summary.Count,
	}, nil
}
