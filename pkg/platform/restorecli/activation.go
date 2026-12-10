package restorecli

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
)

// Activate reattests the independent journal immediately before each owner vote.
// It does not start workers or route user traffic; the external coordinator must
// also check fresh broker topology before it enables the runtime credentials.
func Activate(
	ctx context.Context,
	path, owner string,
	in wire.ActivationCommand,
	verify recovery.ActivationVerifier,
) (wire.ActivationReceipt, error) {
	var out wire.ActivationReceipt
	cfg, err := load(path, owner)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	tls, err := identitytls.Client(cfg.TLS, "privacy-journal")
	if err != nil {
		return out, err
	}
	transport := &http.Transport{TLSClientConfig: tls, ResponseHeaderTimeout: 10 * time.Second}
	defer transport.CloseIdleConnections()
	client := privacysink.Client{
		Endpoint: cfg.JournalURL,
		HTTP: &http.Client{
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("journal redirect denied") },
		},
	}
	journal, err := client.Manifest(ctx)
	if err != nil {
		return out, err
	}
	defer journal.Close()
	if journal.Summary().Digest != in.Plan.Stamp.JournalDigest {
		return out, errors.New("privacy journal changed after reconciliation")
	}
	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		return out, errors.New("restore database unavailable")
	}
	defer conn.Close(context.Background())
	if _, err = conn.Exec(ctx, "SET ROLE "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize()); err != nil {
		return out, err
	}
	return recovery.ActivateRestore(
		ctx,
		conn,
		cfg.Target,
		in,
		func(ctx context.Context, tx pgx.Tx, p wire.ActivationPlan) error {
			if err := events.VerifyRestoreActivation(ctx, tx, owner, p); err != nil {
				return err
			}
			if err := recovery.CheckReceipts(ctx, tx, journal); err != nil {
				return err
			}
			return verify(ctx, tx, p)
		},
	)
}
