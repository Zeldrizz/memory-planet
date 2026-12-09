package database

import (
	"errors"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
)

// IsConnectionFailure identifies a failed connection, not permission to replay
// a transaction. COMMIT may already have succeeded before its response was lost.
// Applications keep their own error codes and durable outcome reconciliation.
func IsConnectionFailure(err error) bool {
	var connection *pgconn.ConnectError
	var network net.Error
	return errors.Is(err, pgconn.ErrConnClosed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.As(err, &connection) || errors.As(err, &network)
}
