package diagnostics

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5/pgconn"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

type noMessageError struct{}

func (noMessageError) Error() string { panic("error text must never be serialized") }

func TestSafeFailureClassification(t *testing.T) {
	const secret = "PRIVATE_PASSWORD_SIGNED_URL_SQL_VALUE"
	for _, tc := range []struct {
		name string
		err  error
		kind string
	}{
		{"deadline", fmt.Errorf("%s: %w", secret, context.DeadlineExceeded), "deadline"},
		{"cancel", context.Canceled, "canceled"},
		{"truncation", io.ErrUnexpectedEOF, "truncated_stream"},
		{
			"database",
			fmt.Errorf("%s: %w", secret, &pgconn.PgError{Code: "53300", Message: secret, Detail: secret}),
			"database",
		},
		{
			"url",
			&url.Error{Op: "GET", URL: "https://user:" + secret + "@private.invalid/?signature=" + secret, Err: syscall.ECONNREFUSED},
			"connection_refused",
		},
		{"disk", fmt.Errorf("%s: %w", secret, syscall.ENOSPC), "disk_full"},
		{"joined", errors.Join(errors.New(secret), context.DeadlineExceeded), "deadline"},
		{"unknown", noMessageError{}, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			slog.New(slog.NewJSONHandler(&out, nil)).
				With(Cause(tc.err)).
				Error("operation failed", "request_id", "test-request")
			if strings.Contains(out.String(), secret) {
				t.Fatalf("sensitive error leaked: %s", out.String())
			}
			var record struct {
				Cause     struct{ Kind, SQLState string }
				RequestID string `json:"request_id"`
			}
			if err := json.Unmarshal(out.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record.Cause.Kind != tc.kind || record.RequestID != "test-request" {
				t.Fatalf("log=%s", out.String())
			}
			if tc.kind == "database" && record.Cause.SQLState != "53300" {
				t.Fatal(out.String())
			}
		})
	}
}
