package database

import (
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestConnectionFailureClassificationPreservesOutcomeUncertainty(t *testing.T) {
	for _, err := range []error{pgconn.ErrConnClosed, io.EOF, io.ErrUnexpectedEOF, &net.OpError{Op: "read", Net: "tcp", Err: io.EOF}, &pgconn.ConnectError{}} {
		if !IsConnectionFailure(err) || !IsConnectionFailure(fmt.Errorf("lost response: %w", err)) {
			t.Fatalf("connection failure missed: %T", err)
		}
	}
	for _, err := range []error{nil, pgx.ErrNoRows, &pgconn.PgError{Code: "23505"}, &pgconn.PgError{Code: "40001"}, errors.New("business rule rejected")} {
		if IsConnectionFailure(err) {
			t.Fatalf("domain or SQL failure reclassified as a connection failure: %T", err)
		}
	}
}
